//! Filesystem layout for MorphLink-owned state.
//!
//! Canonical home is `~/.morphlink/`:
//! - WeChat credentials: `~/.morphlink/wechat/credentials_{user_id}.json`
//!   (QR login first writes a timestamped staging file, then promotes it)
//! - WeCom credentials: `~/.morphlink/wecom/credentials_{bot_id}.json`
//!   (legacy single-slot `credentials.json` is still listed)
//! - Session cursors: `~/.morphlink/sessions/<channel>/<account_id>.json`
//!
//! Legacy WeChat files in `~/.wechatbot/` are copied into the canonical
//! directory once. After that MorphLink does not list or start bots from the
//! old path (originals are not deleted). wecom-cli's store at
//! `~/.config/wecom/` is read-only and never a default login or start source.
//!
//! Scanning the same WeChat account twice must replace the previous credential
//! file. Two live copies of one `user_id` kick each other offline and reprint
//! a QR on start. WeCom uses the same rule per `bot_id`, so ten companies
//! can each keep a file while a second scan of the same bot overwrites.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

pub fn home_dir() -> PathBuf {
    dirs::home_dir().unwrap_or_else(|| PathBuf::from("."))
}

pub fn morphlink_home() -> PathBuf {
    home_dir().join(".morphlink")
}

pub fn wechat_cred_dir() -> PathBuf {
    morphlink_home().join("wechat")
}

pub fn wechat_legacy_cred_dir() -> PathBuf {
    home_dir().join(".wechatbot")
}

pub fn wecom_cred_dir() -> PathBuf {
    morphlink_home().join("wecom")
}

pub fn telegram_cred_dir() -> PathBuf {
    morphlink_home().join("telegram")
}

/// Stable Telegram credential path keyed by bot id.
/// Leftover single-slot `credentials.json` is still listed, not written.
pub fn telegram_cred_path_for(bot_id: &str) -> PathBuf {
    let dir = telegram_cred_dir();
    let _ = std::fs::create_dir_all(&dir);
    telegram_cred_path_in(&dir, bot_id)
}

fn telegram_cred_path_in(dir: &Path, bot_id: &str) -> PathBuf {
    dir.join(format!("credentials_{}.json", sanitize_account_id(bot_id)))
}

pub fn discord_cred_dir() -> PathBuf {
    morphlink_home().join("discord")
}

/// Stable Discord credential path keyed by bot id.
pub fn discord_cred_path_for(bot_id: &str) -> PathBuf {
    let dir = discord_cred_dir();
    let _ = std::fs::create_dir_all(&dir);
    dir.join(format!("credentials_{}.json", sanitize_account_id(bot_id)))
}

/// Stable WeCom credential path keyed by bot id.
/// Leftover single-slot `credentials.json` is still listed, not written.
pub fn wecom_cred_path_for(bot_id: &str) -> PathBuf {
    let dir = wecom_cred_dir();
    let _ = std::fs::create_dir_all(&dir);
    wecom_cred_path_in(&dir, bot_id)
}

fn wecom_cred_path_in(dir: &Path, bot_id: &str) -> PathBuf {
    dir.join(format!("credentials_{}.json", sanitize_account_id(bot_id)))
}

pub fn feishu_cred_dir() -> PathBuf {
    morphlink_home().join("feishu")
}

/// Stable Feishu credential path keyed by app id.
/// Leftover single-slot `credentials.json` is still listed, not written.
pub fn feishu_cred_path_for(app_id: &str) -> PathBuf {
    let dir = feishu_cred_dir();
    let _ = std::fs::create_dir_all(&dir);
    feishu_cred_path_in(&dir, app_id)
}

fn feishu_cred_path_in(dir: &Path, app_id: &str) -> PathBuf {
    dir.join(format!("credentials_{}.json", sanitize_account_id(app_id)))
}

pub fn dingtalk_cred_dir() -> PathBuf {
    morphlink_home().join("dingtalk")
}

/// Stable DingTalk credential path keyed by client id (AppKey).
/// Leftover single-slot `credentials.json` is still listed, not written.
pub fn dingtalk_cred_path_for(client_id: &str) -> PathBuf {
    let dir = dingtalk_cred_dir();
    let _ = std::fs::create_dir_all(&dir);
    dingtalk_cred_path_in(&dir, client_id)
}

fn dingtalk_cred_path_in(dir: &Path, client_id: &str) -> PathBuf {
    dir.join(format!(
        "credentials_{}.json",
        sanitize_account_id(client_id)
    ))
}

fn wechat_cred_path_in(dir: &Path, user_id: &str) -> PathBuf {
    dir.join(format!("credentials_{}.json", sanitize_account_id(user_id)))
}

pub fn wecom_cli_dir() -> PathBuf {
    home_dir().join(".config").join("wecom")
}

pub fn wecom_cli_key_path() -> PathBuf {
    wecom_cli_dir().join(".encryption_key")
}

pub fn wecom_cli_enc_path() -> PathBuf {
    wecom_cli_dir().join("credentials.enc")
}

pub fn sanitize_account_id(account_id: &str) -> String {
    account_id
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' {
                ch
            } else {
                '_'
            }
        })
        .collect()
}

/// Per-account Morphz session cursor file.
///
/// WeChat used to live under `~/.wechatbot/morphlink_sessions_*.json`.
/// New writes go to `~/.morphlink/sessions/<channel>/`. A leftover file is
/// copied forward once; MorphLink never uses the old path as the live cursor.
pub fn account_state_file(channel: &str, account_id: &str) -> PathBuf {
    let safe = sanitize_account_id(account_id);
    let new_path = morphlink_home()
        .join("sessions")
        .join(channel)
        .join(format!("{safe}.json"));

    if channel == "wechat" {
        let legacy = wechat_legacy_cred_dir().join(format!("morphlink_sessions_{safe}.json"));
        if !new_path.exists() && legacy.exists() {
            if let Some(parent) = new_path.parent() {
                let _ = std::fs::create_dir_all(parent);
            }
            let _ = std::fs::copy(&legacy, &new_path);
        }
    }
    new_path
}

/// Per-account mirror of the WeChat `context_token` of every user.
///
/// The SDK caches reply tokens in memory only and fills that cache exclusively
/// from inbound messages, so a restarted process cannot send anything until the
/// user talks again. MorphLink mirrors them next to the session cursor.
pub fn wechat_context_token_file(account_id: &str) -> PathBuf {
    let safe = sanitize_account_id(account_id);
    morphlink_home()
        .join("sessions")
        .join("wechat")
        .join(format!("{safe}.context-tokens.json"))
}

pub fn credential_files_in(dir: &Path) -> Vec<PathBuf> {
    let mut accounts = Vec::new();
    if let Ok(entries) = std::fs::read_dir(dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.extension().map(|e| e == "json").unwrap_or(false) {
                if let Some(name) = path.file_name().and_then(|n| n.to_str()) {
                    if name.starts_with("credentials") {
                        accounts.push(path);
                    }
                }
            }
        }
    }
    accounts.sort();
    accounts
}

/// Read the WeChat account id from a credential file.
///
/// wechatbot writes camelCase `userId`; some older fixtures used `user_id`.
/// Both must be accepted so copy-forward and in-dir dedup can see the same login.
pub fn peek_user_id(path: &Path) -> Option<String> {
    let data = std::fs::read_to_string(path).ok()?;
    let v: serde_json::Value = serde_json::from_str(&data).ok()?;
    v.get("user_id")
        .or_else(|| v.get("userId"))
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string())
}

/// Read the WeCom bot id from a MorphLink credential file.
pub fn peek_bot_id(path: &Path) -> Option<String> {
    let data = std::fs::read_to_string(path).ok()?;
    let v: serde_json::Value = serde_json::from_str(&data).ok()?;
    v.get("bot_id")
        .and_then(|v| {
            if let Some(s) = v.as_str() {
                Some(s.trim().to_string())
            } else if let Some(n) = v.as_i64() {
                Some(n.to_string())
            } else if let Some(n) = v.as_u64() {
                Some(n.to_string())
            } else {
                None
            }
        })
        .filter(|s| !s.is_empty())
}

/// Read Telegram bot id from a credential file.
pub fn peek_telegram_bot_id(path: &Path) -> Option<String> {
    peek_bot_id(path)
}

/// Read Discord bot id from a credential file (stored as string snowflake).
pub fn peek_discord_bot_id(path: &Path) -> Option<String> {
    peek_bot_id(path)
}

/// Read Feishu app id from a credential file.
pub fn peek_feishu_app_id(path: &Path) -> Option<String> {
    let data = std::fs::read_to_string(path).ok()?;
    let v: serde_json::Value = serde_json::from_str(&data).ok()?;
    v.get("app_id")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string())
}

/// Read DingTalk client id (AppKey) from a credential file.
pub fn peek_dingtalk_client_id(path: &Path) -> Option<String> {
    let data = std::fs::read_to_string(path).ok()?;
    let v: serde_json::Value = serde_json::from_str(&data).ok()?;
    v.get("client_id")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string())
}

/// One-shot copy of leftover `~/.wechatbot/credentials*.json` into
/// `~/.morphlink/wechat/`. After this, listing never opens the old directory.
pub fn migrate_legacy_wechat_creds() {
    migrate_legacy_wechat_creds_from(&wechat_legacy_cred_dir(), &wechat_cred_dir());
}

fn migrate_legacy_wechat_creds_from(src: &Path, dest: &Path) {
    if !src.exists() {
        return;
    }
    let _ = std::fs::create_dir_all(dest);
    let dest_ids: Vec<String> = credential_files_in(dest)
        .iter()
        .filter_map(|p| peek_user_id(p))
        .collect();

    for path in credential_files_in(src) {
        let Some(name) = path.file_name() else {
            continue;
        };
        let dest_path = dest.join(name);
        if dest_path.exists() {
            continue;
        }
        if let Some(uid) = peek_user_id(&path) {
            if dest_ids.iter().any(|id| id == &uid) {
                continue;
            }
        }
        let _ = std::fs::copy(&path, &dest_path);
    }
}

pub fn new_wechat_cred_path() -> PathBuf {
    let dir = wechat_cred_dir();
    let _ = std::fs::create_dir_all(&dir);
    let ts = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    dir.join(format!("credentials_{ts}.json"))
}

/// WeChat accounts MorphLink will start. Copy leftover files once, then only
/// list `~/.morphlink/wechat/`. The old directory is not a second source of bots.
/// Duplicate files for the same `user_id` are collapsed to the newest copy.
pub fn list_wechat_accounts() -> Vec<PathBuf> {
    migrate_legacy_wechat_creds();
    list_canonical_wechat_accounts(&wechat_cred_dir())
}

fn cred_recency(path: &Path) -> (u64, String) {
    let mtime = std::fs::metadata(path)
        .and_then(|m| m.modified())
        .ok()
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("")
        .to_string();
    (mtime, name)
}

/// Keep one credential file per WeChat `user_id` in `dir`.
///
/// Same-account re-login used to leave the old file around; starting both
/// copies kicks the session and the surviving bot keeps reprinting a QR.
fn collapse_duplicate_wechat_creds(dir: &Path) -> Vec<PathBuf> {
    let mut best: HashMap<String, PathBuf> = HashMap::new();
    let mut unknown = Vec::new();
    let mut losers: Vec<PathBuf> = Vec::new();

    for path in credential_files_in(dir) {
        let Some(uid) = peek_user_id(&path) else {
            unknown.push(path);
            continue;
        };
        match best.get(&uid) {
            None => {
                best.insert(uid, path);
            }
            Some(current) if cred_recency(&path) > cred_recency(current) => {
                losers.push(current.clone());
                best.insert(uid, path);
            }
            Some(_) => losers.push(path),
        }
    }

    for path in &losers {
        let _ = std::fs::remove_file(path);
    }

    let mut accounts: Vec<PathBuf> = best.into_values().collect();
    accounts.extend(unknown);
    accounts.sort();
    accounts
}

/// Delete other WeChat credential files that belong to `user_id`, keeping `keep`.
///
/// Called after a successful QR login so a second scan of the same WeChat
/// account overwrites the previous copy instead of starting two bots.
pub fn replace_wechat_creds_for_user(keep: &Path, user_id: &str) -> Vec<PathBuf> {
    let Some(dir) = keep.parent() else {
        return Vec::new();
    };
    let mut removed = Vec::new();
    for path in credential_files_in(dir) {
        if path == keep {
            continue;
        }
        if peek_user_id(&path).as_deref() == Some(user_id) && std::fs::remove_file(&path).is_ok() {
            removed.push(path);
        }
    }
    removed
}

/// Move a timestamped staging file to the stable `credentials_{user_id}.json` slot.
pub fn promote_wechat_creds_for_user(staging: &Path, user_id: &str) -> PathBuf {
    let dest = match staging.parent() {
        Some(dir) => wechat_cred_path_in(dir, user_id),
        None => return staging.to_path_buf(),
    };
    if staging == dest.as_path() {
        return dest;
    }
    if dest.exists() {
        let _ = std::fs::remove_file(&dest);
    }
    if std::fs::rename(staging, &dest).is_err() {
        if std::fs::copy(staging, &dest).is_ok() {
            let _ = std::fs::remove_file(staging);
        }
    }
    dest
}

/// Dedup by account id inside the canonical directory only.
fn list_canonical_wechat_accounts(canonical_dir: &Path) -> Vec<PathBuf> {
    collapse_duplicate_wechat_creds(canonical_dir)
}

/// WeCom accounts MorphLink will start. Duplicate files for the same `bot_id`
/// collapse to the newest copy, including leftover single-slot `credentials.json`.
pub fn list_wecom_accounts() -> Vec<PathBuf> {
    collapse_duplicate_wecom_creds(&wecom_cred_dir())
}

/// Telegram accounts MorphLink will start. Duplicate files for the same `bot_id`
/// collapse to the newest copy, including leftover single-slot `credentials.json`.
pub fn list_telegram_accounts() -> Vec<PathBuf> {
    collapse_duplicate_telegram_creds(&telegram_cred_dir())
}

fn collapse_duplicate_telegram_creds(dir: &Path) -> Vec<PathBuf> {
    let mut best: HashMap<String, PathBuf> = HashMap::new();
    let mut unknown = Vec::new();
    let mut losers: Vec<PathBuf> = Vec::new();

    for path in credential_files_in(dir) {
        let Some(bot_id) = peek_telegram_bot_id(&path) else {
            unknown.push(path);
            continue;
        };
        match best.get(&bot_id) {
            None => {
                best.insert(bot_id, path);
            }
            Some(current) if cred_recency(&path) > cred_recency(current) => {
                losers.push(current.clone());
                best.insert(bot_id, path);
            }
            Some(_) => losers.push(path),
        }
    }

    for path in &losers {
        let _ = std::fs::remove_file(path);
    }

    let mut accounts: Vec<PathBuf> = best.into_values().collect();
    accounts.extend(unknown);
    accounts.sort();
    accounts
}

/// Delete other Telegram credential files that belong to `bot_id`, keeping `keep`.
pub fn replace_telegram_creds_for_bot(keep: &Path, bot_id: &str) -> Vec<PathBuf> {
    let Some(dir) = keep.parent() else {
        return Vec::new();
    };
    let mut removed = Vec::new();
    for path in credential_files_in(dir) {
        if path == keep {
            continue;
        }
        if peek_telegram_bot_id(&path).as_deref() == Some(bot_id)
            && std::fs::remove_file(&path).is_ok()
        {
            removed.push(path);
        }
    }
    removed
}

/// Discord accounts MorphLink will start. Duplicate files for the same `bot_id`
/// collapse to the newest copy.
pub fn list_discord_accounts() -> Vec<PathBuf> {
    collapse_duplicate_discord_creds(&discord_cred_dir())
}

fn collapse_duplicate_discord_creds(dir: &Path) -> Vec<PathBuf> {
    let mut best: HashMap<String, PathBuf> = HashMap::new();
    let mut unknown = Vec::new();
    let mut losers: Vec<PathBuf> = Vec::new();

    for path in credential_files_in(dir) {
        let Some(bot_id) = peek_discord_bot_id(&path) else {
            unknown.push(path);
            continue;
        };
        match best.get(&bot_id) {
            None => {
                best.insert(bot_id, path);
            }
            Some(current) if cred_recency(&path) > cred_recency(current) => {
                losers.push(current.clone());
                best.insert(bot_id, path);
            }
            Some(_) => losers.push(path),
        }
    }

    for path in &losers {
        let _ = std::fs::remove_file(path);
    }

    let mut accounts: Vec<PathBuf> = best.into_values().collect();
    accounts.extend(unknown);
    accounts.sort();
    accounts
}

/// Delete other Discord credential files that belong to `bot_id`, keeping `keep`.
pub fn replace_discord_creds_for_bot(keep: &Path, bot_id: &str) -> Vec<PathBuf> {
    let Some(dir) = keep.parent() else {
        return Vec::new();
    };
    let mut removed = Vec::new();
    for path in credential_files_in(dir) {
        if path == keep {
            continue;
        }
        if peek_discord_bot_id(&path).as_deref() == Some(bot_id)
            && std::fs::remove_file(&path).is_ok()
        {
            removed.push(path);
        }
    }
    removed
}

/// Feishu accounts MorphLink will start. Duplicate files for the same `app_id`
/// collapse to the newest copy, including leftover single-slot `credentials.json`.
pub fn list_feishu_accounts() -> Vec<PathBuf> {
    collapse_duplicate_feishu_creds(&feishu_cred_dir())
}

fn collapse_duplicate_feishu_creds(dir: &Path) -> Vec<PathBuf> {
    let mut best: HashMap<String, PathBuf> = HashMap::new();
    let mut unknown = Vec::new();
    let mut losers: Vec<PathBuf> = Vec::new();

    for path in credential_files_in(dir) {
        let Some(app_id) = peek_feishu_app_id(&path) else {
            unknown.push(path);
            continue;
        };
        match best.get(&app_id) {
            None => {
                best.insert(app_id, path);
            }
            Some(current) if cred_recency(&path) > cred_recency(current) => {
                losers.push(current.clone());
                best.insert(app_id, path);
            }
            Some(_) => losers.push(path),
        }
    }

    for path in &losers {
        let _ = std::fs::remove_file(path);
    }

    let mut accounts: Vec<PathBuf> = best.into_values().collect();
    accounts.extend(unknown);
    accounts.sort();
    accounts
}

/// Delete other Feishu credential files that belong to `app_id`, keeping `keep`.
pub fn replace_feishu_creds_for_app(keep: &Path, app_id: &str) -> Vec<PathBuf> {
    let Some(dir) = keep.parent() else {
        return Vec::new();
    };
    let mut removed = Vec::new();
    for path in credential_files_in(dir) {
        if path == keep {
            continue;
        }
        if peek_feishu_app_id(&path).as_deref() == Some(app_id)
            && std::fs::remove_file(&path).is_ok()
        {
            removed.push(path);
        }
    }
    removed
}

/// DingTalk accounts MorphLink will start. Duplicate files for the same
/// `client_id` collapse to the newest copy, including leftover single-slot
/// `credentials.json`.
pub fn list_dingtalk_accounts() -> Vec<PathBuf> {
    collapse_duplicate_dingtalk_creds(&dingtalk_cred_dir())
}

fn collapse_duplicate_dingtalk_creds(dir: &Path) -> Vec<PathBuf> {
    let mut best: HashMap<String, PathBuf> = HashMap::new();
    let mut unknown = Vec::new();
    let mut losers: Vec<PathBuf> = Vec::new();

    for path in credential_files_in(dir) {
        let Some(client_id) = peek_dingtalk_client_id(&path) else {
            unknown.push(path);
            continue;
        };
        match best.get(&client_id) {
            None => {
                best.insert(client_id, path);
            }
            Some(current) if cred_recency(&path) > cred_recency(current) => {
                losers.push(current.clone());
                best.insert(client_id, path);
            }
            Some(_) => losers.push(path),
        }
    }

    for path in &losers {
        let _ = std::fs::remove_file(path);
    }

    let mut accounts: Vec<PathBuf> = best.into_values().collect();
    accounts.extend(unknown);
    accounts.sort();
    accounts
}

/// Delete other DingTalk credential files that belong to `client_id`, keeping `keep`.
pub fn replace_dingtalk_creds_for_app(keep: &Path, client_id: &str) -> Vec<PathBuf> {
    let Some(dir) = keep.parent() else {
        return Vec::new();
    };
    let mut removed = Vec::new();
    for path in credential_files_in(dir) {
        if path == keep {
            continue;
        }
        if peek_dingtalk_client_id(&path).as_deref() == Some(client_id)
            && std::fs::remove_file(&path).is_ok()
        {
            removed.push(path);
        }
    }
    removed
}

fn collapse_duplicate_wecom_creds(dir: &Path) -> Vec<PathBuf> {
    let mut best: HashMap<String, PathBuf> = HashMap::new();
    let mut unknown = Vec::new();
    let mut losers: Vec<PathBuf> = Vec::new();

    for path in credential_files_in(dir) {
        let Some(bot_id) = peek_bot_id(&path) else {
            unknown.push(path);
            continue;
        };
        match best.get(&bot_id) {
            None => {
                best.insert(bot_id, path);
            }
            Some(current) if cred_recency(&path) > cred_recency(current) => {
                losers.push(current.clone());
                best.insert(bot_id, path);
            }
            Some(_) => losers.push(path),
        }
    }

    for path in &losers {
        let _ = std::fs::remove_file(path);
    }

    let mut accounts: Vec<PathBuf> = best.into_values().collect();
    accounts.extend(unknown);
    accounts.sort();
    accounts
}

/// Delete other WeCom credential files that belong to `bot_id`, keeping `keep`.
pub fn replace_wecom_creds_for_bot(keep: &Path, bot_id: &str) -> Vec<PathBuf> {
    let Some(dir) = keep.parent() else {
        return Vec::new();
    };
    let mut removed = Vec::new();
    for path in credential_files_in(dir) {
        if path == keep {
            continue;
        }
        if peek_bot_id(&path).as_deref() == Some(bot_id) && std::fs::remove_file(&path).is_ok() {
            removed.push(path);
        }
    }
    removed
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn credential_files_only_match_credentials_prefix() {
        let dir = std::env::temp_dir().join(format!(
            "morphlink-cred-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("credentials_1.json"), "{}").unwrap();
        std::fs::write(dir.join("other.json"), "{}").unwrap();
        std::fs::write(dir.join("credentials.txt"), "{}").unwrap();
        let files = credential_files_in(&dir);
        assert_eq!(files.len(), 1);
        assert!(files[0].ends_with("credentials_1.json"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn peek_user_id_reads_json_field() {
        let path = std::env::temp_dir().join(format!(
            "morphlink-uid-{}-{}.json",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::write(&path, r#"{"user_id":"abc@im.wechat"}"#).unwrap();
        assert_eq!(peek_user_id(&path).as_deref(), Some("abc@im.wechat"));
        std::fs::write(&path, r#"{"userId":"o9cq80@im.wechat","accountId":"bot"}"#).unwrap();
        assert_eq!(peek_user_id(&path).as_deref(), Some("o9cq80@im.wechat"));
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn listing_is_canonical_only_after_copy_forward() {
        let stamp = format!(
            "{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        let canonical = std::env::temp_dir().join(format!("morphlink-canon-{stamp}"));
        let leftover = std::env::temp_dir().join(format!("morphlink-left-{stamp}"));
        std::fs::create_dir_all(&canonical).unwrap();
        std::fs::create_dir_all(&leftover).unwrap();

        let cred = r#"{"userId":"o9cq80-lk788@im.wechat","accountId":"bot"}"#;
        std::fs::write(canonical.join("credentials.json"), cred).unwrap();
        std::fs::write(leftover.join("credentials.json"), cred).unwrap();
        std::fs::write(
            leftover.join("credentials_other.json"),
            r#"{"userId":"other@im.wechat"}"#,
        )
        .unwrap();

        migrate_legacy_wechat_creds_from(&leftover, &canonical);
        let listed = list_canonical_wechat_accounts(&canonical);
        let ids: Vec<_> = listed.iter().filter_map(|p| peek_user_id(p)).collect();
        assert_eq!(listed.len(), 2, "expected dest copy + original: {listed:?}");
        assert!(ids.contains(&"o9cq80-lk788@im.wechat".to_string()));
        assert!(ids.contains(&"other@im.wechat".to_string()));
        assert!(listed.iter().all(|p| p.starts_with(&canonical)));
        assert!(!listed.iter().any(|p| p.starts_with(&leftover)));

        let _ = std::fs::remove_dir_all(&canonical);
        let _ = std::fs::remove_dir_all(&leftover);
    }

    #[test]
    fn collapse_same_wechat_user_keeps_newest_file() {
        let dir = std::env::temp_dir().join(format!(
            "morphlink-dedup-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let older = dir.join("credentials_1.json");
        let newer = dir.join("credentials_2.json");
        let other = dir.join("credentials_other.json");
        std::fs::write(&older, r#"{"userId":"same@im.wechat"}"#).unwrap();
        std::fs::write(&newer, r#"{"user_id":"same@im.wechat"}"#).unwrap();
        std::fs::write(&other, r#"{"userId":"other@im.wechat"}"#).unwrap();

        let listed = collapse_duplicate_wechat_creds(&dir);
        let ids: Vec<_> = listed.iter().filter_map(|p| peek_user_id(p)).collect();
        assert_eq!(listed.len(), 2, "{listed:?}");
        assert!(ids.contains(&"same@im.wechat".to_string()));
        assert!(ids.contains(&"other@im.wechat".to_string()));
        assert!(listed.contains(&newer));
        assert!(!listed.contains(&older));
        assert!(!older.exists());
        assert!(newer.exists());
        assert!(other.exists());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn replace_same_wechat_user_deletes_previous_files() {
        let dir = std::env::temp_dir().join(format!(
            "morphlink-replace-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let old = dir.join("credentials_old.json");
        let keep = dir.join("credentials_new.json");
        let other = dir.join("credentials_other.json");
        std::fs::write(&old, r#"{"userId":"same@im.wechat"}"#).unwrap();
        std::fs::write(&keep, r#"{"user_id":"same@im.wechat"}"#).unwrap();
        std::fs::write(&other, r#"{"userId":"other@im.wechat"}"#).unwrap();

        let removed = replace_wechat_creds_for_user(&keep, "same@im.wechat");
        assert_eq!(removed, vec![old.clone()]);
        assert!(!old.exists());
        assert!(keep.exists());
        assert!(other.exists());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn wechat_session_uses_morphlink_layout_when_no_legacy() {
        let safe = sanitize_account_id("wxid/account-a");
        let legacy = wechat_legacy_cred_dir().join(format!("morphlink_sessions_{safe}.json"));
        if legacy.exists() {
            return;
        }
        let path = account_state_file("wechat", "wxid/account-a");
        let rendered = path.to_string_lossy().replace('\\', "/");
        assert!(
            rendered.ends_with("sessions/wechat/wxid_account-a.json"),
            "{rendered}"
        );
    }

    #[test]
    fn wecom_session_uses_morphlink_layout() {
        let path = account_state_file("wecom", "bot-a");
        let rendered = path.to_string_lossy().replace('\\', "/");
        assert!(
            rendered.ends_with("sessions/wecom/bot-a.json"),
            "{rendered}"
        );
    }

    #[test]
    fn peek_bot_id_reads_json_field() {
        let path = std::env::temp_dir().join(format!(
            "morphlink-botid-{}-{}.json",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::write(&path, r#"{"bot_id":"aibot-1","secret":"s"}"#).unwrap();
        assert_eq!(peek_bot_id(&path).as_deref(), Some("aibot-1"));
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn wecom_and_wechat_cred_paths_are_keyed_by_id() {
        let wecom = wecom_cred_path_in(Path::new("/tmp/wecom"), "bot/a");
        assert!(wecom.ends_with("credentials_bot_a.json"));
        let wechat = wechat_cred_path_in(Path::new("/tmp/wechat"), "same@im.wechat");
        assert!(wechat.ends_with("credentials_same_im_wechat.json"));
    }

    #[test]
    fn promote_wechat_staging_file_to_uid_name() {
        let dir = std::env::temp_dir().join(format!(
            "morphlink-promote-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let staging = dir.join("credentials_123.json");
        std::fs::write(&staging, r#"{"userId":"same@im.wechat"}"#).unwrap();
        let previous = wechat_cred_path_in(&dir, "same@im.wechat");
        std::fs::write(&previous, r#"{"user_id":"same@im.wechat"}"#).unwrap();

        let dest = promote_wechat_creds_for_user(&staging, "same@im.wechat");
        assert_eq!(dest, previous);
        assert!(dest.exists());
        assert!(!staging.exists());
        assert_eq!(peek_user_id(&dest).as_deref(), Some("same@im.wechat"));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn collapse_same_wecom_bot_keeps_newest_and_distinct_bots() {
        let dir = std::env::temp_dir().join(format!(
            "morphlink-wecom-dedup-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let legacy = dir.join("credentials.json");
        let newer = wecom_cred_path_in(&dir, "bot-a");
        let other = wecom_cred_path_in(&dir, "bot-b");
        std::fs::write(&legacy, r#"{"bot_id":"bot-a","secret":"old"}"#).unwrap();
        std::fs::write(&newer, r#"{"bot_id":"bot-a","secret":"new"}"#).unwrap();
        std::fs::write(&other, r#"{"bot_id":"bot-b","secret":"b"}"#).unwrap();

        let listed = collapse_duplicate_wecom_creds(&dir);
        let ids: Vec<_> = listed.iter().filter_map(|p| peek_bot_id(p)).collect();
        assert_eq!(listed.len(), 2, "{listed:?}");
        assert!(ids.contains(&"bot-a".to_string()));
        assert!(ids.contains(&"bot-b".to_string()));
        assert!(listed.contains(&newer));
        assert!(!listed.contains(&legacy));
        assert!(!legacy.exists());
        assert!(newer.exists());
        assert!(other.exists());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn replace_same_wecom_bot_deletes_previous_files() {
        let dir = std::env::temp_dir().join(format!(
            "morphlink-wecom-replace-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let old = dir.join("credentials.json");
        let keep = wecom_cred_path_in(&dir, "bot-a");
        let other = wecom_cred_path_in(&dir, "bot-b");
        std::fs::write(&old, r#"{"bot_id":"bot-a","secret":"old"}"#).unwrap();
        std::fs::write(&keep, r#"{"bot_id":"bot-a","secret":"new"}"#).unwrap();
        std::fs::write(&other, r#"{"bot_id":"bot-b","secret":"b"}"#).unwrap();

        let removed = replace_wecom_creds_for_bot(&keep, "bot-a");
        assert_eq!(removed, vec![old.clone()]);
        assert!(!old.exists());
        assert!(keep.exists());
        assert!(other.exists());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn collapse_same_telegram_bot_keeps_newest_and_distinct_bots() {
        let dir = std::env::temp_dir().join(format!(
            "morphlink-telegram-dedup-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let legacy = dir.join("credentials.json");
        let newer = telegram_cred_path_in(&dir, "1001");
        let other = telegram_cred_path_in(&dir, "1002");
        std::fs::write(&legacy, r#"{"bot_id":1001,"bot_token":"old"}"#).unwrap();
        std::fs::write(&newer, r#"{"bot_id":1001,"bot_token":"new"}"#).unwrap();
        std::fs::write(&other, r#"{"bot_id":1002,"bot_token":"tok2"}"#).unwrap();

        let listed = collapse_duplicate_telegram_creds(&dir);
        let ids: Vec<_> = listed
            .iter()
            .filter_map(|p| peek_telegram_bot_id(p))
            .collect();
        assert_eq!(listed.len(), 2, "{listed:?}");
        assert!(ids.contains(&"1001".to_string()));
        assert!(ids.contains(&"1002".to_string()));
        assert!(listed.contains(&newer));
        assert!(!listed.contains(&legacy));
        assert!(!legacy.exists());
        assert!(newer.exists());
        assert!(other.exists());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn replace_same_telegram_bot_deletes_previous_files() {
        let dir = std::env::temp_dir().join(format!(
            "morphlink-telegram-replace-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let old = dir.join("credentials.json");
        let keep = telegram_cred_path_in(&dir, "1001");
        let other = telegram_cred_path_in(&dir, "1002");
        std::fs::write(&old, r#"{"bot_id":1001,"bot_token":"old"}"#).unwrap();
        std::fs::write(&keep, r#"{"bot_id":1001,"bot_token":"new"}"#).unwrap();
        std::fs::write(&other, r#"{"bot_id":1002,"bot_token":"tok2"}"#).unwrap();

        let removed = replace_telegram_creds_for_bot(&keep, "1001");
        assert_eq!(removed, vec![old.clone()]);
        assert!(!old.exists());
        assert!(keep.exists());
        assert!(other.exists());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn collapse_same_discord_bot_keeps_newest_and_distinct_bots() {
        let dir = std::env::temp_dir().join(format!(
            "morphlink-discord-dedup-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let older = dir.join("credentials_a.json");
        let newer = dir.join("credentials_b.json");
        let other = dir.join("credentials_c.json");
        std::fs::write(&older, r#"{"bot_id":"111","bot_token":"old"}"#).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(1100));
        std::fs::write(&newer, r#"{"bot_id":"111","bot_token":"new"}"#).unwrap();
        std::fs::write(&other, r#"{"bot_id":"222","bot_token":"tok2"}"#).unwrap();

        let listed = collapse_duplicate_discord_creds(&dir);
        let ids: Vec<_> = listed
            .iter()
            .filter_map(|p| peek_discord_bot_id(p))
            .collect();
        assert_eq!(listed.len(), 2, "{listed:?}");
        assert!(ids.contains(&"111".to_string()));
        assert!(ids.contains(&"222".to_string()));
        assert!(listed.contains(&newer));
        assert!(!listed.contains(&older));
        assert!(!older.exists());
        assert!(newer.exists());
        assert!(other.exists());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn replace_same_discord_bot_deletes_previous_files() {
        let dir = std::env::temp_dir().join(format!(
            "morphlink-discord-replace-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let old = dir.join("credentials_old.json");
        let keep = discord_cred_path_for("111");
        let keep = dir.join(keep.file_name().unwrap());
        let other = dir.join("credentials_222.json");
        std::fs::write(&old, r#"{"bot_id":"111","bot_token":"old"}"#).unwrap();
        std::fs::write(&keep, r#"{"bot_id":"111","bot_token":"new"}"#).unwrap();
        std::fs::write(&other, r#"{"bot_id":"222","bot_token":"tok2"}"#).unwrap();

        let removed = replace_discord_creds_for_bot(&keep, "111");
        assert_eq!(removed, vec![old.clone()]);
        assert!(!old.exists());
        assert!(keep.exists());
        assert!(other.exists());

        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_file(&keep);
    }
}
