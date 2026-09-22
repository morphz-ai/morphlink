//! Hot-reload of file-based channel accounts.
//!
//! While `morphlink start` runs, each wanted channel gets a watcher that
//! periodically re-scans its credential directory. A `morphlink login` that
//! drops a new credential file is picked up within a few seconds and the
//! account task is started without restarting the service. A re-login of the
//! same account identity restarts that account's task (never double-runs it),
//! and a removed credential file stops the task.
//!
//! An account's resolved backend selector (`~/.morphlink/backends.json`, see
//! `backend.rs`) is mixed into its fingerprint, so editing that file restarts
//! only the affected account — no service restart needed.

use std::collections::HashMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::task::JoinHandle;

/// How often credential directories are re-scanned.
const SCAN_INTERVAL: Duration = Duration::from_secs(3);

/// Cheap change detector for a credential file, based on content only.
///
/// mtime is deliberately NOT part of the fingerprint: a channel task rewrites
/// its own credential file at startup to refresh bot_id/username, and an
/// mtime-based fingerprint would read that identical-content write as a
/// re-login and restart the account every scan interval.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Fingerprint {
    len: u64,
    hash: u64,
}

/// Fingerprint file content plus an optional extra selector (the account's
/// resolved backend command). A backends.json change for one account then
/// reads as a restart-worthy change for that account only.
fn fingerprint_with(path: &Path, extra: Option<&str>) -> Fingerprint {
    use std::hash::{Hash, Hasher};
    let data = std::fs::read(path).unwrap_or_default();
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    data.hash(&mut hasher);
    extra.hash(&mut hasher);
    Fingerprint {
        len: data.len() as u64,
        hash: hasher.finish(),
    }
}

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Action {
    Start,
    Restart,
    Stop,
}

/// Diff desired account state (`seen`) against `running`, keyed by account
/// identity (user_id / bot_id / app_id / client_id).
fn reconcile(
    running: &HashMap<String, (PathBuf, Fingerprint)>,
    seen: &HashMap<String, (PathBuf, Fingerprint)>,
) -> Vec<(String, Action)> {
    let mut actions = Vec::new();
    for id in running.keys() {
        if !seen.contains_key(id) {
            actions.push((id.clone(), Action::Stop));
        }
    }
    for (id, desired) in seen {
        match running.get(id) {
            None => actions.push((id.clone(), Action::Start)),
            Some(current) if current != desired => actions.push((id.clone(), Action::Restart)),
            Some(_) => {}
        }
    }
    actions.sort();
    actions
}

/// Abort an account generation and wait until its future has actually dropped.
/// Starting the replacement before this point can briefly run two consumers for
/// one account, allowing the stale generation to poll or ack deliveries.
async fn abort_and_wait(handle: JoinHandle<()>) {
    handle.abort();
    let _ = handle.await;
}

/// Watch one channel's credential directory forever, keeping exactly one
/// running task per account identity.
///
/// - `skip_id` excludes the identity already served from environment
///   credentials, which is started separately and cannot hot-reload.
/// - `identity` maps a credential file to its account identity; files whose
///   identity cannot be read yet (e.g. a mid-login staging file) are ignored
///   until a later scan.
pub async fn watch_accounts<L, IdF, IdFut, RF, RFut>(
    channel: &'static str,
    skip_id: Option<String>,
    list: L,
    identity: IdF,
    run: RF,
) where
    L: Fn() -> Vec<PathBuf>,
    IdF: Fn(PathBuf) -> IdFut,
    IdFut: Future<Output = Option<String>> + Send,
    RF: Fn(PathBuf) -> RFut,
    RFut: Future<Output = ()> + Send + 'static,
{
    let mut running: HashMap<String, (PathBuf, Fingerprint, tokio::task::JoinHandle<()>)> =
        HashMap::new();
    let mut ticker = tokio::time::interval(SCAN_INTERVAL);
    loop {
        ticker.tick().await;

        let mut seen: HashMap<String, (PathBuf, Fingerprint)> = HashMap::new();
        for path in list() {
            let Some(id) = identity(path.clone()).await else {
                continue;
            };
            if skip_id.as_deref() == Some(id.as_str()) {
                continue;
            }
            // Include the account's resolved backend selector (command plus
            // permission policy) so a backends.json edit restarts just this
            // account.
            let backend = crate::backend::acp_agent_command_for(channel, &id);
            let selector = backend.map(|cmd| {
                format!(
                    "{cmd}\n{:?}",
                    crate::backend::acp_permission_policy_for(channel, &id)
                )
            });
            let fp = fingerprint_with(&path, selector.as_deref());
            seen.insert(id, (path, fp));
        }

        let current: HashMap<String, (PathBuf, Fingerprint)> = running
            .iter()
            .map(|(id, (p, f, _))| (id.clone(), (p.clone(), *f)))
            .collect();
        for (id, action) in reconcile(&current, &seen) {
            match action {
                Action::Stop => {
                    if let Some((_, _, handle)) = running.remove(&id) {
                        abort_and_wait(handle).await;
                        println!("[{channel}] credentials for {id} removed; stopped");
                    }
                }
                Action::Start | Action::Restart => {
                    if let Some((_, _, handle)) = running.remove(&id) {
                        abort_and_wait(handle).await;
                        println!("[{channel}] account {id} re-login detected; restarting");
                    } else {
                        println!("[{channel}] detected account {id}; starting");
                    }
                    if let Some((path, fp)) = seen.get(&id) {
                        let handle = tokio::spawn(run(path.clone()));
                        running.insert(id, (path.clone(), *fp, handle));
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fp(len: u64) -> Fingerprint {
        Fingerprint { len, hash: 0 }
    }

    #[tokio::test]
    async fn abort_waits_until_the_old_generation_is_dropped() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::Arc;
        use tokio::sync::oneshot;

        struct DropFlag(Arc<AtomicBool>);
        impl Drop for DropFlag {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }

        let dropped = Arc::new(AtomicBool::new(false));
        let dropped_in_task = dropped.clone();
        let (started_tx, started_rx) = oneshot::channel();
        let handle = tokio::spawn(async move {
            let _guard = DropFlag(dropped_in_task);
            let _ = started_tx.send(());
            std::future::pending::<()>().await;
        });
        started_rx.await.unwrap();

        abort_and_wait(handle).await;
        assert!(dropped.load(Ordering::SeqCst));
    }

    #[test]
    fn fingerprint_depends_on_content_not_write_time() {
        let dir = std::env::temp_dir().join(format!(
            "morphlink_hotload_fp_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("credentials_1.json");

        std::fs::write(&path, "{}").unwrap();
        let first = fingerprint_with(&path, None);
        // A startup refresh writes identical content; this must NOT look like a change.
        std::fs::write(&path, "{}").unwrap();
        assert_eq!(first, fingerprint_with(&path, None));

        std::fs::write(&path, "{\"a\":1}").unwrap();
        assert_ne!(first, fingerprint_with(&path, None));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn starts_new_stops_removed_and_keeps_unchanged() {
        let mut running = HashMap::new();
        running.insert("a".to_string(), (PathBuf::from("/tmp/a.json"), fp(1)));
        running.insert("b".to_string(), (PathBuf::from("/tmp/b.json"), fp(2)));
        let mut seen = HashMap::new();
        seen.insert("b".to_string(), (PathBuf::from("/tmp/b.json"), fp(2)));
        seen.insert("c".to_string(), (PathBuf::from("/tmp/c.json"), fp(3)));
        assert_eq!(
            reconcile(&running, &seen),
            vec![
                ("a".to_string(), Action::Stop),
                ("c".to_string(), Action::Start),
            ]
        );
    }

    #[test]
    fn same_identity_new_path_or_content_restarts() {
        let mut running = HashMap::new();
        running.insert("a".to_string(), (PathBuf::from("/tmp/old.json"), fp(1)));
        let mut seen = HashMap::new();
        seen.insert("a".to_string(), (PathBuf::from("/tmp/new.json"), fp(1)));
        assert_eq!(
            reconcile(&running, &seen),
            vec![("a".to_string(), Action::Restart)]
        );
        seen.insert("a".to_string(), (PathBuf::from("/tmp/old.json"), fp(9)));
        assert_eq!(
            reconcile(&running, &seen),
            vec![("a".to_string(), Action::Restart)]
        );
    }

    #[test]
    fn unchanged_accounts_produce_no_actions() {
        let mut running = HashMap::new();
        running.insert("a".to_string(), (PathBuf::from("/tmp/a.json"), fp(1)));
        let seen = running.clone();
        assert!(reconcile(&running, &seen).is_empty());
    }

    #[test]
    fn fingerprint_includes_extra_selector() {
        let dir = std::env::temp_dir().join(format!(
            "morphlink_hotload_extra_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("credentials_1.json");
        std::fs::write(&path, "{}").unwrap();

        let plain = fingerprint_with(&path, None);
        let acp = fingerprint_with(&path, Some("npx -y codex-acp"));
        assert_ne!(plain, acp);
        assert_eq!(acp, fingerprint_with(&path, Some("npx -y codex-acp")));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn backend_selector_change_restarts_only_that_account() {
        // Same credential file content, but account "a" resolved to a
        // different backend command → only "a" restarts.
        let mut running = HashMap::new();
        running.insert("a".to_string(), (PathBuf::from("/tmp/a.json"), fp(1)));
        running.insert("b".to_string(), (PathBuf::from("/tmp/b.json"), fp(2)));
        let mut seen = HashMap::new();
        seen.insert(
            "a".to_string(),
            (
                PathBuf::from("/tmp/a.json"),
                Fingerprint { len: 1, hash: 99 },
            ),
        );
        seen.insert("b".to_string(), (PathBuf::from("/tmp/b.json"), fp(2)));
        assert_eq!(
            reconcile(&running, &seen),
            vec![("a".to_string(), Action::Restart)]
        );
    }
}
