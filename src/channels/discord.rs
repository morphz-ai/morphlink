//! Discord channel adapter.
//!
//! Ingress uses the Gateway WebSocket (`MESSAGE_CREATE`). Send uses the REST
//! API (`POST /channels/{id}/messages`); typing uses `POST /channels/{id}/typing`.
//!
//! Credentials:
//!   1. `DISCORD_BOT_TOKEN`
//!   2. `~/.morphlink/discord/credentials_{bot_id}.json`
//!
//! Principal IDs stay on this channel:
//!   `{user_id}@im.discord`           (DM)
//!   `{channel_id}@im.discord.guild`  (guild channel)

use anyhow::{anyhow, Context, Result};
use futures_util::{SinkExt, StreamExt};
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

const CHANNEL: &str = "discord";
const PRINCIPAL_SUFFIX: &str = "@im.discord";
const GUILD_PRINCIPAL_SUFFIX: &str = "@im.discord.guild";
const API_BASE: &str = "https://discord.com/api/v10";
const GATEWAY_URL: &str = "wss://gateway.discord.gg/?v=10&encoding=json";
/// GUILDS | GUILD_MESSAGES | DIRECT_MESSAGES | MESSAGE_CONTENT
const INTENTS: u64 = 1 | 512 | 4096 | 32768;
/// Discord message content limit is 2000 chars; split with headroom.
const MAX_MESSAGE_CHARS: usize = 1900;

const OP_DISPATCH: u64 = 0;
const OP_HEARTBEAT: u64 = 1;
const OP_IDENTIFY: u64 = 2;
const OP_RECONNECT: u64 = 7;
const OP_INVALID_SESSION: u64 = 9;
const OP_HELLO: u64 = 10;

#[derive(Clone)]
struct BotCreds {
    bot_token: String,
    bot_id: String,
    username: String,
}

#[derive(Serialize, Deserialize, Clone)]
struct FileCreds {
    bot_token: String,
    #[serde(default)]
    bot_id: String,
    #[serde(default)]
    username: String,
}

#[derive(Deserialize, Clone)]
struct DiscordUser {
    id: String,
    username: Option<String>,
    bot: Option<bool>,
}

struct InboundMessage {
    principal: String,
    channel_id: String,
    text: String,
}

impl InboundMessage {
    fn from_dispatch(d: &Value) -> Option<Self> {
        let author = d.get("author")?;
        let user: DiscordUser = serde_json::from_value(author.clone()).ok()?;
        if user.bot.unwrap_or(false) {
            return None;
        }
        let text = d
            .get("content")
            .and_then(|c| c.as_str())
            .unwrap_or_default()
            .to_string();
        if text.trim().is_empty() {
            return None;
        }
        let channel_id = d.get("channel_id")?.as_str()?.to_string();
        let principal = if d.get("guild_id").is_some() {
            format!("{channel_id}{GUILD_PRINCIPAL_SUFFIX}")
        } else {
            format!("{}{PRINCIPAL_SUFFIX}", user.id)
        };
        Some(Self {
            principal,
            channel_id,
            text,
        })
    }
}

fn route_from_principal(principal: &str) -> Option<String> {
    let id = if let Some(id) = principal.strip_suffix(GUILD_PRINCIPAL_SUFFIX) {
        id
    } else {
        // DM principal is a user id, not a channel id; only the routes map
        // learned from inbound traffic can resolve it.
        return None;
    };
    if id.chars().all(|c| c.is_ascii_digit()) && !id.is_empty() {
        Some(id.to_string())
    } else {
        None
    }
}

fn env_token() -> Option<String> {
    std::env::var("DISCORD_BOT_TOKEN")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn env_creds() -> Option<BotCreds> {
    env_token().map(|token| BotCreds {
        bot_token: token,
        bot_id: String::new(),
        username: String::new(),
    })
}

fn write_creds_file(path: &PathBuf, creds: &BotCreds) -> Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).with_context(|| format!("create {}", parent.display()))?;
    }
    let file = FileCreds {
        bot_token: creds.bot_token.clone(),
        bot_id: creds.bot_id.clone(),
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

fn load_credentials() -> Result<BotCreds> {
    if let Some(creds) = env_creds() {
        return Ok(creds);
    }
    let accounts = list_accounts();
    if let Some(first) = accounts.first() {
        return load_file_creds(first);
    }
    Err(anyhow!(
        "no Discord credentials. Run `morphlink login --channel discord` or set DISCORD_BOT_TOKEN."
    ))
}

fn http_client(timeout: Duration) -> Result<reqwest::Client> {
    reqwest::Client::builder()
        .timeout(timeout)
        .build()
        .context("build discord http client")
}

async fn api_send(
    client: &reqwest::Client,
    token: &str,
    channel_id: &str,
    text: &str,
) -> Result<()> {
    let url = format!("{API_BASE}/channels/{channel_id}/messages");
    let resp = client
        .post(url)
        .header("Authorization", format!("Bot {token}"))
        .json(&json!({ "content": text }))
        .send()
        .await
        .context("discord sendMessage")?;
    let status = resp.status();
    if !status.is_success() {
        let body = resp.text().await.unwrap_or_default();
        return Err(anyhow!(
            "discord sendMessage failed (HTTP {status}): {body}"
        ));
    }
    Ok(())
}

async fn send_typing(client: &reqwest::Client, token: &str, channel_id: &str) {
    let url = format!("{API_BASE}/channels/{channel_id}/typing");
    let result = client
        .post(url)
        .header("Authorization", format!("Bot {token}"))
        .send()
        .await;
    if let Err(e) = result {
        warn!("discord typing failed: {e}");
    }
}

async fn get_me(client: &reqwest::Client, token: &str) -> Result<DiscordUser> {
    let url = format!("{API_BASE}/users/@me");
    let resp = client
        .get(url)
        .header("Authorization", format!("Bot {token}"))
        .send()
        .await
        .context("discord getMe")?;
    let status = resp.status();
    let text = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        return Err(anyhow!("discord getMe failed (HTTP {status}): {text}"));
    }
    serde_json::from_str(&text).context("parse discord getMe")
}

fn read_token_from_stdin() -> Result<String> {
    print!("Paste Discord bot token from the Developer Portal: ");
    io::stdout().flush().ok();
    let mut input = String::new();
    io::stdin().read_line(&mut input)?;
    let token = input.trim().to_string();
    if token.is_empty() {
        return Err(anyhow!("empty token"));
    }
    Ok(token)
}

/// True when a Discord bot can be started without prompting.
pub fn is_configured() -> bool {
    has_env_creds() || !list_accounts().is_empty()
}

pub fn has_env_creds() -> bool {
    env_creds().is_some()
}

/// Bot id from `DISCORD_BOT_TOKEN` is unknown without a network call.
pub fn env_bot_id() -> Option<String> {
    None
}

/// MorphLink Discord credential files (one per bot_id).
pub fn list_accounts() -> Vec<PathBuf> {
    crate::paths::list_discord_accounts()
}

/// Read bot_id from a credential file (best-effort).
pub fn read_bot_id(path: &PathBuf) -> Option<String> {
    crate::paths::peek_discord_bot_id(path)
}

fn preview_id(id: &str) -> String {
    if id.len() <= 6 {
        return id.to_string();
    }
    format!("{}…{}", &id[..3], &id[id.len() - 3..])
}

/// Short status line that never includes the full token.
pub fn status_line() -> String {
    let mut parts = Vec::new();
    if has_env_creds() {
        parts.push("env".to_string());
    }
    for path in list_accounts() {
        match read_bot_id(&path) {
            Some(id) => parts.push(preview_id(&id)),
            None => parts.push(
                path.file_name()
                    .unwrap_or_default()
                    .to_string_lossy()
                    .into_owned(),
            ),
        }
    }
    if parts.is_empty() {
        "discord: not configured (run `morphlink login --channel discord`)".to_string()
    } else {
        format!("discord: {} account(s) ({})", parts.len(), parts.join(", "))
    }
}

/// Save a Discord bot token under `~/.morphlink/discord/credentials_{bot_id}.json`.
///
/// A second login of the same bot overwrites that slot; a different bot adds
/// another file so many bots can stay connected.
pub async fn login() -> Result<()> {
    let token = match env_token() {
        Some(t) => t,
        None => read_token_from_stdin()?,
    };

    let client = http_client(Duration::from_secs(20))?;
    let me = get_me(&client, &token)
        .await
        .context("token rejected by Discord /users/@me")?;
    let creds = BotCreds {
        bot_token: token,
        bot_id: me.id.clone(),
        username: me.username.clone().unwrap_or_default(),
    };
    let path = crate::paths::discord_cred_path_for(&creds.bot_id);
    write_creds_file(&path, &creds)?;
    crate::paths::replace_discord_creds_for_bot(&path, &creds.bot_id);
    let who = if creds.username.is_empty() {
        format!("id {}", creds.bot_id)
    } else {
        format!("@{}", creds.username)
    };
    println!(
        "✅ Discord logged in as {who}.\n   Credentials: {}",
        path.display()
    );
    Ok(())
}

/// Connect one Discord credential file to Morphz until cancelled.
pub async fn run_account(
    cred_path: PathBuf,
    url: String,
    token: String,
    timeout: u64,
) -> Result<()> {
    let creds = load_file_creds(&cred_path)?;
    run_with_creds(creds, url, token, timeout, Some(cred_path)).await
}

/// Connect the Discord bot and bridge it to Morphz until cancelled.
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
    let client = http_client(Duration::from_secs(30))?;

    let me = get_me(&client, &creds.bot_token)
        .await
        .context("discord getMe failed")?;
    creds.bot_id = me.id.clone();
    if creds.username.is_empty() {
        creds.username = me.username.clone().unwrap_or_default();
    }
    if env_token().is_none() {
        let save_target =
            cred_file_path.unwrap_or_else(|| crate::paths::discord_cred_path_for(&creds.bot_id));
        let _ = write_creds_file(&save_target, &creds);
    }

    let account_id = if creds.bot_id.is_empty() {
        "discord-bot".to_string()
    } else {
        creds.bot_id.clone()
    };
    let who = if creds.username.is_empty() {
        format!("id {account_id}")
    } else {
        format!("@{}", creds.username)
    };
    println!("✅ [discord] connected as {who}!");

    let bridge = Backend::for_account(&url, &token, timeout, &account_id, CHANNEL)?;
    let routes: Arc<Mutex<HashMap<String, String>>> = Arc::new(Mutex::new(HashMap::new()));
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
                        if deliver_to_discord(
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

    loop {
        match gateway_session(&client, &bot_token, &bridge, &routes).await {
            Ok(()) => {
                info!("discord gateway session ended; reconnecting");
            }
            Err(e) => {
                warn!("discord gateway error: {e}; reconnecting in 3s");
                tokio::time::sleep(Duration::from_secs(3)).await;
            }
        }
    }
}

type SharedSeq = Arc<Mutex<Option<u64>>>;
type WsWrite = Arc<
    Mutex<
        futures_util::stream::SplitSink<
            tokio_tungstenite::WebSocketStream<
                tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
            >,
            tokio_tungstenite::tungstenite::Message,
        >,
    >,
>;

async fn gateway_session(
    client: &reqwest::Client,
    bot_token: &str,
    bridge: &Backend,
    routes: &Arc<Mutex<HashMap<String, String>>>,
) -> Result<()> {
    let (ws, _) = tokio_tungstenite::connect_async(GATEWAY_URL)
        .await
        .context("discord gateway connect")?;
    let (write, mut read) = ws.split();
    let write: WsWrite = Arc::new(Mutex::new(write));
    let seq: SharedSeq = Arc::new(Mutex::new(None));

    // Expect Hello (op 10) with the heartbeat interval.
    let heartbeat_ms = loop {
        let msg = read
            .next()
            .await
            .ok_or_else(|| anyhow!("discord gateway closed before Hello"))??;
        let Ok(text) = msg.into_text() else {
            continue;
        };
        let v: Value = serde_json::from_str(&text).context("parse gateway Hello")?;
        if v.get("op").and_then(|o| o.as_u64()) == Some(OP_HELLO) {
            let ms = v
                .pointer("/d/heartbeat_interval")
                .and_then(|h| h.as_u64())
                .ok_or_else(|| anyhow!("gateway Hello missing heartbeat_interval"))?;
            break ms;
        }
    };

    // Identify.
    let identify = json!({
        "op": OP_IDENTIFY,
        "d": {
            "token": bot_token,
            "intents": INTENTS,
            "properties": { "os": "macos", "browser": "morphlink", "device": "morphlink" },
        }
    });
    write
        .lock()
        .await
        .send(tokio_tungstenite::tungstenite::Message::Text(
            identify.to_string().into(),
        ))
        .await
        .context("discord gateway identify")?;

    // Heartbeat loop.
    {
        let write = write.clone();
        let seq = seq.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_millis(heartbeat_ms));
            loop {
                ticker.tick().await;
                let d = seq.lock().await;
                let payload = json!({ "op": OP_HEARTBEAT, "d": *d });
                drop(d);
                if write
                    .lock()
                    .await
                    .send(tokio_tungstenite::tungstenite::Message::Text(
                        payload.to_string().into(),
                    ))
                    .await
                    .is_err()
                {
                    return;
                }
            }
        });
    }

    // Dispatch loop.
    while let Some(msg) = read.next().await {
        let msg = msg.context("discord gateway read")?;
        let Ok(text) = msg.into_text() else {
            continue;
        };
        let Ok(v) = serde_json::from_str::<Value>(&text) else {
            continue;
        };
        if let Some(s) = v.get("s").and_then(|s| s.as_u64()) {
            *seq.lock().await = Some(s);
        }
        match v.get("op").and_then(|o| o.as_u64()) {
            Some(OP_DISPATCH) => {
                if v.get("t").and_then(|t| t.as_str()) == Some("MESSAGE_CREATE") {
                    if let Some(d) = v.get("d") {
                        if let Some(msg) = InboundMessage::from_dispatch(d) {
                            println!("\n[discord] {}: {}", msg.principal, msg.text);
                            {
                                let mut map = routes.lock().await;
                                map.insert(msg.principal.clone(), msg.channel_id.clone());
                            }
                            send_typing(client, bot_token, &msg.channel_id).await;
                            match bridge
                                .submit_message(
                                    &msg.principal,
                                    &msg.text,
                                    Vec::<MessageAttachment>::new(),
                                )
                                .await
                            {
                                Ok(receipt) => info!(
                                    "submitted {} for {} (event={:?})",
                                    receipt.client_message_id, msg.principal, receipt.event_id
                                ),
                                Err(e) => {
                                    error!("morphz submit error for {}: {e}", msg.principal);
                                    let _ = api_send(
                                        client,
                                        bot_token,
                                        &msg.channel_id,
                                        &format!("消息提交失败：{e}"),
                                    )
                                    .await;
                                }
                            }
                        }
                    }
                }
            }
            Some(OP_RECONNECT) | Some(OP_INVALID_SESSION) => {
                return Err(anyhow!("discord gateway requested reconnect"));
            }
            _ => {}
        }
    }
    Err(anyhow!("discord gateway stream closed"))
}

async fn deliver_to_discord(
    client: &reqwest::Client,
    bot_token: &str,
    account_id: &str,
    routes: &Arc<Mutex<HashMap<String, String>>>,
    delivery: BridgeDelivery,
) -> bool {
    let user_id = match &delivery {
        BridgeDelivery::Reply { user_id, .. }
        | BridgeDelivery::NoReply { user_id, .. }
        | BridgeDelivery::RuntimeError { user_id, .. }
        | BridgeDelivery::Progress { user_id, .. } => user_id.clone(),
    };

    let channel_id = {
        let map = routes.lock().await;
        map.get(&user_id)
            .cloned()
            .or_else(|| route_from_principal(&user_id))
    };
    let Some(channel_id) = channel_id else {
        warn!("discord no channel_id for {user_id}; dropping delivery");
        return false;
    };

    match delivery {
        BridgeDelivery::Reply {
            user_id,
            text,
            attachments,
            ..
        } => {
            let outbound = format_discord_outbound(text, &attachments);
            if outbound.is_empty() {
                return true;
            }
            let mut ok = true;
            for chunk in safe_split_text(&outbound, MAX_MESSAGE_CHARS) {
                match api_send(client, bot_token, &channel_id, &chunk).await {
                    Ok(()) => println!(
                        "[discord-delivered] account={account_id} user={user_id} text={chunk}"
                    ),
                    Err(e) => {
                        error!("discord send error for account {account_id} user {user_id}: {e}");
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
            api_send(
                client,
                bot_token,
                &channel_id,
                &format!("Runtime 处理消息时发生错误：{error}"),
            )
            .await
            .is_ok()
        }
        BridgeDelivery::Progress { user_id, text, .. } => {
            let mut ok = true;
            for chunk in safe_split_text(&text, MAX_MESSAGE_CHARS) {
                match api_send(client, bot_token, &channel_id, &chunk).await {
                    Ok(()) => println!(
                        "[discord-delivered] account={account_id} user={user_id} progress={chunk}"
                    ),
                    Err(e) => {
                        error!(
                            "discord progress send error for account {account_id} user {user_id}: {e}"
                        );
                        ok = false;
                    }
                }
            }
            ok
        }
    }
}

fn format_discord_outbound(mut text: String, attachments: &[String]) -> String {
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
        "（附件已生成，当前 Discord 通道仅投递文本：{}）",
        names.join(", ")
    ));
    text
}

fn safe_split_text(text: &str, max_chars: usize) -> Vec<String> {
    let mut chunks = Vec::new();
    let mut current = String::new();
    for ch in text.chars() {
        if current.chars().count() + 1 > max_chars && !current.is_empty() {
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

    fn dm_dispatch() -> Value {
        json!({
            "id": "1",
            "channel_id": "9001",
            "content": "hi",
            "author": { "id": "42", "username": "alice", "bot": false }
        })
    }

    fn guild_dispatch() -> Value {
        json!({
            "id": "2",
            "channel_id": "9002",
            "guild_id": "7001",
            "content": "hi guild",
            "author": { "id": "42", "username": "alice", "bot": false }
        })
    }

    #[test]
    fn principal_dm_and_guild() {
        let dm = InboundMessage::from_dispatch(&dm_dispatch()).unwrap();
        assert_eq!(dm.principal, "42@im.discord");
        assert_eq!(dm.channel_id, "9001");
        assert_eq!(dm.text, "hi");

        let guild = InboundMessage::from_dispatch(&guild_dispatch()).unwrap();
        assert_eq!(guild.principal, "9002@im.discord.guild");
        assert_eq!(guild.channel_id, "9002");
        assert_eq!(guild.text, "hi guild");
    }

    #[test]
    fn skips_bots_and_empty() {
        let mut bot = dm_dispatch();
        bot["author"]["bot"] = json!(true);
        assert!(InboundMessage::from_dispatch(&bot).is_none());

        let mut empty = dm_dispatch();
        empty["content"] = json!("  ");
        assert!(InboundMessage::from_dispatch(&empty).is_none());
    }

    #[test]
    fn route_from_principal_only_resolves_guild() {
        assert_eq!(
            route_from_principal("9002@im.discord.guild"),
            Some("9002".to_string())
        );
        assert_eq!(route_from_principal("42@im.discord"), None);
        assert_eq!(route_from_principal("abc@im.discord.guild"), None);
    }

    #[test]
    fn splits_on_char_boundaries() {
        let text = "你好".repeat(2000);
        let chunks = safe_split_text(&text, MAX_MESSAGE_CHARS);
        assert!(chunks.len() > 1);
        assert!(chunks
            .iter()
            .all(|c| c.chars().count() <= MAX_MESSAGE_CHARS));
        assert_eq!(chunks.concat(), text);
    }

    #[test]
    fn writes_and_reloads_morphlink_discord_creds() {
        let dir = std::env::temp_dir().join(format!(
            "morphlink-discord-cred-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("credentials_99.json");
        let creds = BotCreds {
            bot_token: "token".into(),
            bot_id: "99".into(),
            username: "morphz_bot".into(),
        };
        write_creds_file(&path, &creds).unwrap();
        let loaded = load_file_creds(&path).unwrap();
        assert_eq!(loaded.bot_token, "token");
        assert_eq!(loaded.bot_id, "99");
        assert_eq!(loaded.username, "morphz_bot");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
