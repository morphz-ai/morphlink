//! Hot-reload of file-based channel accounts.
//!
//! While `morphlink start` runs, each wanted channel gets a watcher that
//! periodically re-scans its credential directory. A `morphlink login` that
//! drops a new credential file is picked up within a few seconds and the
//! account task is started without restarting the service. A re-login of the
//! same account identity restarts that account's task (never double-runs it),
//! and a removed credential file stops the task.

use std::collections::HashMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

/// How often credential directories are re-scanned.
const SCAN_INTERVAL: Duration = Duration::from_secs(3);

/// Cheap change detector for a credential file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Fingerprint {
    modified: Option<SystemTime>,
    len: u64,
}

fn fingerprint(path: &Path) -> Fingerprint {
    let meta = std::fs::metadata(path).ok();
    Fingerprint {
        modified: meta.as_ref().and_then(|m| m.modified().ok()),
        len: meta.map(|m| m.len()).unwrap_or(0),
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
            let fp = fingerprint(&path);
            let Some(id) = identity(path.clone()).await else {
                continue;
            };
            if skip_id.as_deref() == Some(id.as_str()) {
                continue;
            }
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
                        handle.abort();
                        println!("[{channel}] credentials for {id} removed; stopped");
                    }
                }
                Action::Start | Action::Restart => {
                    if let Some((_, _, handle)) = running.remove(&id) {
                        handle.abort();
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
        Fingerprint {
            modified: None,
            len,
        }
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
}
