//! Telegram channel adapter.
//!
//! Ingress uses Bot API long-polling (`getUpdates`). Send uses `sendMessage`.
//! No extra crate: existing `reqwest` is enough, so this file can land without
//! touching `Cargo.toml` or the WeChat credential-path work happening in
//! parallel.
//!
//! Credentials:
//!   1. `TELEGRAM_BOT_TOKEN`
//!   2. `~/.morphlink/telegram/credentials.json`
//!
//! Principal IDs stay on this channel:
//!   `{user_id}@im.telegram`           (private chat)
//!   `{chat_id}@im.telegram.group`     (group / supergroup)

use anyhow::{anyhow, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::io::{self, Write};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;
use tracing::{error, info, warn};

use crate::backend::Backend;
use crate::morphz_bridge::{BridgeDelivery, MessageAttachment};

const CHANNEL: &str = "telegram";
const PRINCIPAL_SUFFIX: &str = "@im.telegram";
const GROUP_PRINCIPAL_SUFFIX: &str = "@im.telegram.group";
const API_BASE: &str = "https://api.telegram.org";
const LONG_POLL_SECS: u64 = 25;

#[derive(Clone)]
struct BotCreds {
    bot_token: String,
    bot_id: i64,
    username: String,
}

#[derive(Serialize, Deserialize, Clone)]
struct FileCreds {
    bot_token: String,
    #[serde(default)]
    bot_id: i64,
    #[serde(default)]
    username: String,
}

#[derive(Deserialize)]
struct ApiResponse<T> {
    ok: bool,
    result: Option<T>,
    description: Option<String>,
}

#[derive(Deserialize, Clone)]
struct TgUser {
    id: i64,
    username: Option<String>,
    #[allow(dead_code)]
    first_name: Option<String>,
    is_bot: Option<bool>,
}

#[derive(Deserialize, Clone)]
struct TgChat {
    id: i64,
    #[serde(rename = "type")]
    chat_type: String,
}

#[derive(Deserialize, Clone)]
struct TgMessage {
    #[allow(dead_code)]
    message_id: i64,
    from: Option<TgUser>,
    chat: TgChat,
    text: Option<String>,
    caption: Option<String>,
}

#[derive(Deserialize)]
struct TgUpdate {
    update_id: i64,
    message: Option<TgMessage>,
}

struct InboundMessage {
    principal: String,
    chat_id: i64,
    text: String,
}

impl InboundMessage {
    fn from_message(msg: &TgMessage) -> Option<Self> {
        if msg.from.as_ref().and_then(|u| u.is_bot).unwrap_or(false) {
            return None;
        }
        match msg.chat.chat_type.as_str() {
            "private" | "group" | "supergroup" => {}
            _ => return None,
        }
        let text = msg
            .text
            .clone()
            .or_else(|| msg.caption.clone())
            .unwrap_or_default();
        if text.trim().is_empty() {
            return None;
        }
        let (principal, chat_id) = principal_and_chat(msg);
        Some(Self {
            principal,
            chat_id,
            text,
        })
    }
}

fn principal_and_chat(msg: &TgMessage) -> (String, i64) {
    if msg.chat.chat_type == "group" || msg.chat.chat_type == "supergroup" {
        (
            format!("{}{GROUP_PRINCIPAL_SUFFIX}", msg.chat.id),
            msg.chat.id,
        )
    } else {
        let user_id = msg.from.as_ref().map(|u| u.id).unwrap_or(msg.chat.id);
        (format!("{user_id}{PRINCIPAL_SUFFIX}"), msg.chat.id)
    }
}

fn route_from_principal(principal: &str) -> Option<i64> {
    let id = if let Some(id) = principal.strip_suffix(GROUP_PRINCIPAL_SUFFIX) {
        id
    } else if let Some(id) = principal.strip_suffix(PRINCIPAL_SUFFIX) {
        id
    } else {
        principal
    };
    id.parse().ok()
}

fn cred_dir() -> PathBuf {
    crate::paths::telegram_cred_dir()
}

fn cred_path() -> PathBuf {
    cred_dir().join("credentials.json")
}

fn cred_path_for(bot_id: &str) -> PathBuf {
    crate::paths::telegram_cred_path_for(bot_id)
}

fn offset_path_for(bot_id: &str) -> PathBuf {
    cred_dir().join(format!(
        "offset_{}.json",
        crate::paths::sanitize_account_id(bot_id)
    ))
}

fn preview_token(token: &str) -> String {
    let suffix: String = token
        .chars()
        .rev()
        .take(4)
        .collect::<String>()
        .chars()
        .rev()
        .collect();
    format!("…{suffix}")
}

fn write_creds_file(path: &PathBuf, creds: &BotCreds) -> Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).with_context(|| format!("create {}", parent.display()))?;
    }
    let file = FileCreds {
        bot_token: creds.bot_token.clone(),
        bot_id: creds.bot_id,
        username: creds.username.clone(),
    };
    let data = serde_json::to_string_pretty(&file)?;
    std::fs::write(path, data).with_context(|| format!("write {}", path.display()))?;
    Ok(())
}

fn load_file_creds(path: &PathBuf) -> Result<BotCreds> {
    let data = std::fs::read_to_string(path).with_context(|| format!("read {}", path.display()))?;
    let parsed: FileCreds =
        serde_json::from_str(&data).with_context(|| format!("parse {}", path.display()))?;
    if parsed.bot_token.trim().is_empty() {
        return Err(anyhow!("empty bot_token in {}", path.display()));
    }
    Ok(BotCreds {
        bot_token: parsed.bot_token,
        bot_id: parsed.bot_id,
        username: parsed.username,
    })
}

fn env_token() -> Option<String> {
    std::env::var("TELEGRAM_BOT_TOKEN")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn env_creds() -> Option<BotCreds> {
    env_token().map(|token| BotCreds {
        bot_token: token,
        bot_id: 0,
        username: String::new(),
    })
}

fn load_credentials() -> Result<BotCreds> {
    if let Some(creds) = env_creds() {
        return Ok(creds);
    }
    let accounts = list_accounts();
    if let Some(first) = accounts.first() {
        return load_file_creds(first);
    }
    let legacy = cred_path();
    if legacy.exists() {
        return load_file_creds(&legacy);
    }
    Err(anyhow!(
        "no Telegram credentials. Run `morphlink login --channel telegram` or set TELEGRAM_BOT_TOKEN."
    ))
}

fn http_client(timeout: Duration) -> Result<reqwest::Client> {
    reqwest::Client::builder()
        .timeout(timeout)
        .build()
        .context("build telegram http client")
}

async fn api_json<T: for<'de> Deserialize<'de>>(
    client: &reqwest::Client,
    token: &str,
    method: &str,
    body: Option<Value>,
) -> Result<T> {
    let url = format!("{API_BASE}/bot{token}/{method}");
    let req = if let Some(body) = body {
        client.post(url).json(&body)
    } else {
        client.get(url)
    };
    let resp = req
        .send()
        .await
        .with_context(|| format!("telegram {method}"))?;
    let status = resp.status();
    let text = resp.text().await.unwrap_or_default();
    let parsed: ApiResponse<T> = serde_json::from_str(&text).unwrap_or(ApiResponse {
        ok: false,
        result: None,
        description: Some(text.clone()),
    });
    if !parsed.ok || !status.is_success() {
        return Err(anyhow!(
            "telegram {method} failed (HTTP {status}): {}",
            parsed.description.unwrap_or(text)
        ));
    }
    parsed
        .result
        .ok_or_else(|| anyhow!("telegram {method} returned no result"))
}

async fn get_me(client: &reqwest::Client, token: &str) -> Result<TgUser> {
    api_json(client, token, "getMe", None).await
}

async fn delete_webhook(client: &reqwest::Client, token: &str) -> Result<()> {
    let _: Value = api_json(
        client,
        token,
        "deleteWebhook",
        Some(json!({ "drop_pending_updates": false })),
    )
    .await?;
    Ok(())
}

async fn get_updates(client: &reqwest::Client, token: &str, offset: i64) -> Result<Vec<TgUpdate>> {
    let url = format!("{API_BASE}/bot{token}/getUpdates");
    let resp = client
        .get(url)
        .query(&[
            ("offset", offset.to_string()),
            ("timeout", LONG_POLL_SECS.to_string()),
            ("allowed_updates", r#"["message"]"#.to_string()),
        ])
        .send()
        .await
        .context("telegram getUpdates")?;
    let status = resp.status();
    let text = resp.text().await.unwrap_or_default();
    let parsed: ApiResponse<Vec<TgUpdate>> = serde_json::from_str(&text).unwrap_or(ApiResponse {
        ok: false,
        result: None,
        description: Some(text.clone()),
    });
    if !parsed.ok || !status.is_success() {
        return Err(anyhow!(
            "telegram getUpdates failed (HTTP {status}): {}",
            parsed.description.unwrap_or(text)
        ));
    }
    Ok(parsed.result.unwrap_or_default())
}

async fn send_chat_action(client: &reqwest::Client, token: &str, chat_id: i64) {
    let result: Result<Value> = api_json(
        client,
        token,
        "sendChatAction",
        Some(json!({ "chat_id": chat_id, "action": "typing" })),
    )
    .await;
    if let Err(e) = result {
        warn!("telegram sendChatAction failed: {e}");
    }
}

async fn send_text(client: &reqwest::Client, token: &str, chat_id: i64, text: &str) -> Result<()> {
    let _: Value = api_json(
        client,
        token,
        "sendMessage",
        Some(json!({
            "chat_id": chat_id,
            "text": text,
            "disable_web_page_preview": true,
        })),
    )
    .await?;
    Ok(())
}

fn load_offset(account_id: &str) -> i64 {
    let path = offset_path_for(account_id);
    if path.exists() {
        if let Ok(data) = std::fs::read_to_string(&path) {
            if let Ok(n) = serde_json::from_str::<i64>(data.trim()) {
                return n;
            }
        }
    }
    // Fallback to legacy offset.json if present
    let legacy = cred_dir().join("offset.json");
    std::fs::read_to_string(legacy)
        .ok()
        .and_then(|s| serde_json::from_str::<i64>(s.trim()).ok())
        .unwrap_or(0)
}

fn save_offset(account_id: &str, offset: i64) {
    let path = offset_path_for(account_id);
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    let _ = std::fs::write(path, offset.to_string());
}

fn read_token_from_stdin() -> Result<String> {
    print!("Paste Telegram bot token from @BotFather: ");
    io::stdout().flush().ok();
    let mut input = String::new();
    io::stdin().read_line(&mut input)?;
    let token = input.trim().to_string();
    if token.is_empty() {
        return Err(anyhow!("empty token"));
    }
    Ok(token)
}

pub fn has_env_creds() -> bool {
    env_creds().is_some()
}

pub fn env_bot_id() -> Option<String> {
    // If env_token is set, it might not know bot_id until getMe, but we can return None or token preview
    None
}

/// Telegram credential files (one per bot_id).
pub fn list_accounts() -> Vec<PathBuf> {
    crate::paths::list_telegram_accounts()
}

/// Read bot_id from a credential file.
pub fn read_bot_id(path: &PathBuf) -> Option<String> {
    crate::paths::peek_telegram_bot_id(path)
}

/// True when a Telegram bot can be started without prompting.
pub fn is_configured() -> bool {
    has_env_creds() || !list_accounts().is_empty() || cred_path().exists()
}

/// Short status line that never includes the full token.
pub fn status_line() -> String {
    let mut parts = Vec::new();
    if let Some(creds) = env_creds() {
        parts.push(format!("env {}", preview_token(&creds.bot_token)));
    }
    for path in list_accounts() {
        match load_file_creds(&path) {
            Ok(creds) => {
                let who = if !creds.username.is_empty() {
                    format!("@{}", creds.username)
                } else if creds.bot_id != 0 {
                    format!("id {}", creds.bot_id)
                } else {
                    preview_token(&creds.bot_token)
                };
                parts.push(who);
            }
            Err(_) => {
                parts.push(
                    path.file_name()
                        .unwrap_or_default()
                        .to_string_lossy()
                        .into_owned(),
                );
            }
        }
    }
    if parts.is_empty() {
        "telegram: not configured (run `morphlink login --channel telegram`)".to_string()
    } else {
        format!(
            "telegram: {} account(s) ({})",
            parts.len(),
            parts.join(", ")
        )
    }
}

/// Save a BotFather token under `~/.morphlink/telegram/credentials_{bot_id}.json`.
pub async fn login() -> Result<()> {
    let token = match env_token() {
        Some(t) => t,
        None => read_token_from_stdin()?,
    };

    let client = http_client(Duration::from_secs(20))?;
    let me = get_me(&client, &token)
        .await
        .context("token rejected by Telegram getMe")?;
    let creds = BotCreds {
        bot_token: token,
        bot_id: me.id,
        username: me.username.clone().unwrap_or_default(),
    };
    let path = cred_path_for(&creds.bot_id.to_string());
    write_creds_file(&path, &creds)?;
    let _ = crate::paths::replace_telegram_creds_for_bot(&path, &creds.bot_id.to_string());
    let who = creds
        .username
        .as_str()
        .is_empty()
        .then(|| format!("id {}", creds.bot_id))
        .unwrap_or_else(|| format!("@{}", creds.username));
    println!(
        "✅ Telegram logged in as {who}.\n   Credentials: {}",
        path.display()
    );
    Ok(())
}

pub async fn run_account(
    cred_path: PathBuf,
    url: String,
    token: String,
    timeout: u64,
) -> Result<()> {
    let creds = load_file_creds(&cred_path)?;
    run_with_creds(creds, url, token, timeout, Some(cred_path)).await
}

/// Connect the Telegram bot and bridge it to Morphz until cancelled.
pub async fn run(url: String, token: String, timeout: u64) -> Result<()> {
    let creds = load_credentials()?;
    run_with_creds(creds, url, token, timeout, None).await
}

async fn run_with_creds(
    mut creds: BotCreds,
    url: String,
    token: String,
    timeout: u64,
    cred_file_path: Option<PathBuf>,
) -> Result<()> {
    let client = http_client(Duration::from_secs(LONG_POLL_SECS + 15))?;

    let me = get_me(&client, &creds.bot_token)
        .await
        .context("telegram getMe failed")?;
    creds.bot_id = me.id;
    if creds.username.is_empty() {
        creds.username = me.username.clone().unwrap_or_default();
    }
    if env_token().is_none() {
        let save_target =
            cred_file_path.unwrap_or_else(|| cred_path_for(&creds.bot_id.to_string()));
        let _ = write_creds_file(&save_target, &creds);
    }

    match delete_webhook(&client, &creds.bot_token).await {
        Ok(()) => info!("telegram webhook cleared for long-poll"),
        Err(e) => warn!("telegram deleteWebhook: {e}"),
    }

    let account_id = if creds.bot_id == 0 {
        "telegram-bot".to_string()
    } else {
        creds.bot_id.to_string()
    };
    let who = if creds.username.is_empty() {
        format!("id {account_id}")
    } else {
        format!("@{}", creds.username)
    };
    println!("✅ [telegram] connected as {who}!");

    let bridge = Backend::for_account(&url, &token, timeout, &account_id, CHANNEL)?;
    let routes: Arc<Mutex<HashMap<String, i64>>> = Arc::new(Mutex::new(HashMap::new()));
    let bot_token = creds.bot_token.clone();

    let client_for_delivery = client.clone();
    let bridge_for_delivery = bridge.clone();
    let routes_for_delivery = routes.clone();
    let token_for_delivery = bot_token.clone();
    let account_for_delivery = account_id.clone();
    tokio::spawn(async move {
        loop {
            match bridge_for_delivery.poll_deliveries().await {
                Ok(deliveries) => {
                    for delivery in deliveries {
                        let (user_id, session_id, sequence) = delivery.ack_target();
                        if deliver_to_telegram(
                            &client_for_delivery,
                            &token_for_delivery,
                            &account_for_delivery,
                            &routes_for_delivery,
                            delivery,
                        )
                        .await
                        {
                            if let Err(e) = bridge_for_delivery
                                .ack_delivered(&user_id, &session_id, sequence)
                                .await
                            {
                                warn!("failed to persist delivery ack for seq {sequence}: {e}");
                            }
                        } else {
                            if let Err(e) = bridge_for_delivery
                                .retry_delivery(&user_id, &session_id, sequence)
                                .await
                            {
                                warn!("failed to persist delivery retry for seq {sequence}: {e}");
                            }
                        }
                    }
                }
                Err(e) => warn!("morphz event poll error: {e}"),
            }
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    });

    let mut offset = load_offset(&account_id);
    loop {
        match get_updates(&client, &bot_token, offset).await {
            Ok(updates) => {
                for update in updates {
                    offset = update.update_id + 1;
                    save_offset(&account_id, offset);
                    let Some(message) = update.message else {
                        continue;
                    };
                    let Some(msg) = InboundMessage::from_message(&message) else {
                        continue;
                    };
                    println!("\n[telegram] {}: {}", msg.principal, msg.text);
                    {
                        let mut map = routes.lock().await;
                        map.insert(msg.principal.clone(), msg.chat_id);
                    }
                    send_chat_action(&client, &bot_token, msg.chat_id).await;

                    match bridge
                        .submit_message(&msg.principal, &msg.text, Vec::<MessageAttachment>::new())
                        .await
                    {
                        Ok(receipt) => info!(
                            "submitted {} for {} (event={:?})",
                            receipt.client_message_id, msg.principal, receipt.event_id
                        ),
                        Err(e) => {
                            error!("morphz submit error for {}: {e}", msg.principal);
                            let _ = send_text(
                                &client,
                                &bot_token,
                                msg.chat_id,
                                &format!("消息提交失败：{e}"),
                            )
                            .await;
                        }
                    }
                }
            }
            Err(e) => {
                warn!("telegram getUpdates error: {e}");
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
        }
    }
}

async fn deliver_to_telegram(
    client: &reqwest::Client,
    bot_token: &str,
    account_id: &str,
    routes: &Arc<Mutex<HashMap<String, i64>>>,
    delivery: BridgeDelivery,
) -> bool {
    let user_id = match &delivery {
        BridgeDelivery::Reply { user_id, .. }
        | BridgeDelivery::NoReply { user_id, .. }
        | BridgeDelivery::RuntimeError { user_id, .. }
        | BridgeDelivery::Progress { user_id, .. } => user_id.clone(),
    };

    let chat_id = {
        let map = routes.lock().await;
        map.get(&user_id)
            .copied()
            .or_else(|| route_from_principal(&user_id))
    };
    let Some(chat_id) = chat_id else {
        warn!("telegram no chat_id for {user_id}; dropping delivery");
        return false;
    };

    match delivery {
        BridgeDelivery::Reply {
            user_id,
            text,
            attachments,
            ..
        } => {
            let outbound = format_telegram_outbound(text, &attachments);
            if outbound.is_empty() {
                return true;
            }
            let mut ok = true;
            for chunk in safe_split_text(&outbound, 3500) {
                match send_text(client, bot_token, chat_id, &chunk).await {
                    Ok(()) => println!(
                        "[telegram-delivered] account={account_id} user={user_id} text={chunk}"
                    ),
                    Err(e) => {
                        error!("telegram send error for account {account_id} user {user_id}: {e}");
                        ok = false;
                    }
                }
            }
            ok
        }
        BridgeDelivery::NoReply { user_id, .. } => {
            info!("Morphz intentionally produced no reply for {user_id}");
            true
        }
        BridgeDelivery::RuntimeError { user_id, error, .. } => {
            error!("Morphz runtime error for {user_id}: {error}");
            send_text(
                client,
                bot_token,
                chat_id,
                &format!("Runtime 处理消息时发生错误：{error}"),
            )
            .await
            .is_ok()
        }
        BridgeDelivery::Progress { user_id, text, .. } => {
            let mut ok = true;
            for chunk in safe_split_text(&text, 3500) {
                match send_text(client, bot_token, chat_id, &chunk).await {
                    Ok(()) => println!(
                        "[telegram-delivered] account={account_id} user={user_id} progress={chunk}"
                    ),
                    Err(e) => {
                        error!(
                            "telegram progress send error for account {account_id} user {user_id}: {e}"
                        );
                        ok = false;
                    }
                }
            }
            ok
        }
    }
}

fn format_telegram_outbound(mut text: String, attachments: &[String]) -> String {
    if attachments.is_empty() {
        return text;
    }
    let names: Vec<String> = attachments
        .iter()
        .map(|p| {
            std::path::Path::new(p)
                .file_name()
                .unwrap_or_default()
                .to_string_lossy()
                .to_string()
        })
        .collect();
    if !text.is_empty() {
        text.push_str("\n\n");
    }
    text.push_str(&format!(
        "（附件已生成，当前 Telegram 通道仅投递文本：{}）",
        names.join(", ")
    ));
    text
}

fn safe_split_text(text: &str, max_bytes: usize) -> Vec<String> {
    let mut chunks = Vec::new();
    let mut current = String::new();
    for ch in text.chars() {
        if current.len() + ch.len_utf8() > max_bytes && !current.is_empty() {
            chunks.push(std::mem::take(&mut current));
        }
        current.push(ch);
    }
    if !current.is_empty() {
        chunks.push(current);
    }
    chunks
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_private() -> TgMessage {
        TgMessage {
            message_id: 1,
            from: Some(TgUser {
                id: 42,
                username: Some("alice".into()),
                first_name: Some("Alice".into()),
                is_bot: Some(false),
            }),
            chat: TgChat {
                id: 42,
                chat_type: "private".into(),
            },
            text: Some("hi".into()),
            caption: None,
        }
    }

    fn sample_group() -> TgMessage {
        TgMessage {
            message_id: 2,
            from: Some(TgUser {
                id: 42,
                username: Some("alice".into()),
                first_name: Some("Alice".into()),
                is_bot: Some(false),
            }),
            chat: TgChat {
                id: -100123,
                chat_type: "supergroup".into(),
            },
            text: Some("hi group".into()),
            caption: None,
        }
    }

    #[test]
    fn principal_private_and_group() {
        let private = InboundMessage::from_message(&sample_private()).unwrap();
        assert_eq!(private.principal, "42@im.telegram");
        assert_eq!(private.chat_id, 42);
        assert_eq!(private.text, "hi");

        let group = InboundMessage::from_message(&sample_group()).unwrap();
        assert_eq!(group.principal, "-100123@im.telegram.group");
        assert_eq!(group.chat_id, -100123);
        assert_eq!(group.text, "hi group");
    }

    #[test]
    fn skips_bots_channels_and_empty() {
        let mut bot_msg = sample_private();
        bot_msg.from.as_mut().unwrap().is_bot = Some(true);
        assert!(InboundMessage::from_message(&bot_msg).is_none());

        let mut channel = sample_private();
        channel.chat.chat_type = "channel".into();
        assert!(InboundMessage::from_message(&channel).is_none());

        let mut empty = sample_private();
        empty.text = Some("  ".into());
        assert!(InboundMessage::from_message(&empty).is_none());
    }

    #[test]
    fn caption_counts_as_text() {
        let mut photo = sample_private();
        photo.text = None;
        photo.caption = Some("see this".into());
        let msg = InboundMessage::from_message(&photo).unwrap();
        assert_eq!(msg.text, "see this");
    }

    #[test]
    fn route_from_principal_roundtrip() {
        assert_eq!(route_from_principal("42@im.telegram"), Some(42));
        assert_eq!(
            route_from_principal("-100123@im.telegram.group"),
            Some(-100123)
        );
        assert_eq!(route_from_principal("not-a-number@im.telegram"), None);
    }

    #[test]
    fn splits_on_utf8_boundaries() {
        let text = "你好".repeat(2000);
        let chunks = safe_split_text(&text, 3500);
        assert!(chunks.len() > 1);
        assert!(chunks.iter().all(|c| c.len() <= 3500));
        assert_eq!(chunks.concat(), text);
    }

    #[test]
    fn writes_and_reloads_morphlink_telegram_creds() {
        let dir = std::env::temp_dir().join(format!(
            "morphlink-telegram-cred-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("credentials.json");
        let creds = BotCreds {
            bot_token: "123:abc".into(),
            bot_id: 99,
            username: "morphz_bot".into(),
        };
        write_creds_file(&path, &creds).unwrap();
        let loaded = load_file_creds(&path).unwrap();
        assert_eq!(loaded.bot_token, "123:abc");
        assert_eq!(loaded.bot_id, 99);
        assert_eq!(loaded.username, "morphz_bot");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
