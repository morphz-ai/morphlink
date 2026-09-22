//! WeCom (企业微信智能机器人) channel adapter.
//!
//! Ingress and send go through `wecom-aibot-rust-sdk` (WebSocket long-connect).
//! Credentials are resolved in order:
//!   1. `WECOM_BOT_ID` / `WECOM_BOT_SECRET` (or `WECHAT_BOT_ID` / `WECHAT_BOT_SECRET`)
//!   2. `~/.morphlink/wecom/credentials_{bot_id}.json` (written by
//!      `morphlink login --channel wecom`; leftover `credentials.json` is still listed)
//!   3. `~/.config/wecom/credentials.enc` decrypted with `~/.config/wecom/.encryption_key`
//!      (optional wecom-cli store; MorphLink never writes or deletes it, and
//!      never uses it as a default login or start source).
//!
//! `login` talks to `work.weixin.qq.com/ai/qc/*` itself — the same public QR
//! protocol wecom-cli uses — and prints a terminal QR the same way WeChat login
//! does. After a successful scan, bot_id/secret are written to a per-bot file.
//! A second scan of the same bot overwrites that slot; a different company/bot
//! adds another file. If a wecom-cli store is present and MorphLink has no
//! WeCom file yet, login mentions it and imports only after an explicit yes.
//!
//! WeCom aibot has no typing indicator. Inbound callbacks use stream replies
//! (`aibot_respond_msg` + `msgtype=stream`) as the thinking analog: the first
//! `stream.id` creates a bubble, later updates reuse that id, `finish=true`
//! freezes it. Deliveries without a live callback frame fall back to proactive
//! `send_message` (markdown). Aibot can only reach recently-active chats.

use aes_gcm::aead::{Aead, KeyInit};
use aes_gcm::{Aes256Gcm, Nonce};
use anyhow::{anyhow, Context, Result};
use base64::Engine as _;
use qrcode::{render::unicode, QrCode};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tokio::sync::{mpsc, Mutex};
use tracing::{error, info, warn};
use wecom_aibot_rust_sdk::{generate_req_id, WSClient, WSClientOptions, WsFrame};

use crate::backend::Backend;
use crate::morphz_bridge::{BridgeDelivery, MessageAttachment};

const CHANNEL: &str = "wecom";
const PRINCIPAL_SUFFIX: &str = "@im.wecom";
const GROUP_PRINCIPAL_SUFFIX: &str = "@im.wecom.group";
/// Official aibot has no typing command. Stream bubbles stay updatable for 24h.
const STREAM_TTL: Duration = Duration::from_secs(24 * 60 * 60);
const THINKING_PLACEHOLDER: &str = "正在处理…";
/// Public WeCom QR bootstrap endpoints (same protocol as wecom-cli).
const QR_SOURCE: &str = "wecom_cli_external";
const QR_GENERATE_URL: &str = "https://work.weixin.qq.com/ai/qc/generate";
const QR_QUERY_URL: &str = "https://work.weixin.qq.com/ai/qc/query_result";
const QR_CODE_PAGE: &str = "https://work.weixin.qq.com/ai/qc/gen";
const QR_POLL_INTERVAL: Duration = Duration::from_secs(3);
const QR_POLL_TIMEOUT: Duration = Duration::from_secs(300);

#[derive(Clone)]
struct BotCreds {
    bot_id: String,
    secret: String,
}

#[derive(Clone)]
struct Route {
    chatid: String,
    chat_type: u32,
}

/// Live inbound callback that `reply_stream` must reuse (same req_id + stream.id).
#[derive(Clone)]
struct StreamTurn {
    frame: WsFrame,
    stream_id: String,
    created_at: SystemTime,
}

impl StreamTurn {
    fn is_live(&self, now: SystemTime) -> bool {
        now.duration_since(self.created_at)
            .map(|age| age < STREAM_TTL)
            .unwrap_or(false)
    }
}

fn put_stream(
    map: &mut HashMap<String, StreamTurn>,
    principal: String,
    turn: StreamTurn,
    now: SystemTime,
) -> Option<StreamTurn> {
    map.insert(principal, turn).filter(|prev| prev.is_live(now))
}

fn take_live_stream(
    map: &mut HashMap<String, StreamTurn>,
    principal: &str,
    now: SystemTime,
) -> Option<StreamTurn> {
    match map.remove(principal) {
        Some(turn) if turn.is_live(now) => Some(turn),
        _ => None,
    }
}

/// How a Morphz delivery should reach WeCom. Stream only if we still hold the
/// inbound callback frame inside the 24h window.
#[derive(Debug, Clone, PartialEq, Eq)]
enum DeliveryMode {
    Stream { stream_id: String },
    SendMessage,
}

fn delivery_mode(turn: Option<&StreamTurn>, now: SystemTime) -> DeliveryMode {
    match turn {
        Some(t) if t.is_live(now) => DeliveryMode::Stream {
            stream_id: t.stream_id.clone(),
        },
        _ => DeliveryMode::SendMessage,
    }
}

struct MediaRef {
    url: String,
    aeskey: Option<String>,
    name: String,
    mime: String,
}

struct InboundMessage {
    principal: String,
    route: Route,
    text: String,
    media: Vec<MediaRef>,
    /// Original callback frame; required for `aibot_respond_msg` stream replies.
    callback: Option<WsFrame>,
}

impl InboundMessage {
    fn has_content(&self) -> bool {
        !self.text.trim().is_empty() || !self.media.is_empty()
    }

    fn from_frame(frame: &WsFrame) -> Option<Self> {
        let body = frame.body.as_ref()?.as_object()?;
        let mut msg = Self::from_body(body)?;
        msg.callback = Some(frame.clone());
        Some(msg)
    }

    fn from_body(body: &serde_json::Map<String, Value>) -> Option<Self> {
        let msgtype = body.get("msgtype").and_then(|v| v.as_str()).unwrap_or("");
        if msgtype == "event" || msgtype.is_empty() {
            return None;
        }

        let userid = sender_userid(body);
        if userid.is_empty() || userid == "unknown" {
            return None;
        }

        let chattype = body
            .get("chattype")
            .and_then(|v| v.as_str())
            .unwrap_or("single");
        let chatid = body
            .get("chatid")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();

        let (principal, route) = if chattype == "group" && !chatid.is_empty() {
            (
                format!("{chatid}{GROUP_PRINCIPAL_SUFFIX}"),
                Route {
                    chatid,
                    chat_type: 2,
                },
            )
        } else {
            (
                format!("{userid}{PRINCIPAL_SUFFIX}"),
                Route {
                    chatid: userid,
                    chat_type: 1,
                },
            )
        };

        let mut text = String::new();
        let mut media = Vec::new();

        match msgtype {
            "text" => {
                text = object_str(body.get("text"), "content").unwrap_or_default();
            }
            "voice" => {
                text = object_str(body.get("voice"), "content").unwrap_or_default();
            }
            "image" => push_media(&mut media, body.get("image"), "image.jpg", "image/jpeg"),
            "file" => {
                let name = object_str(body.get("file"), "filename")
                    .filter(|s| !s.is_empty())
                    .unwrap_or_else(|| "file.bin".to_string());
                push_media(
                    &mut media,
                    body.get("file"),
                    &name,
                    "application/octet-stream",
                );
            }
            "video" => push_media(&mut media, body.get("video"), "video.mp4", "video/mp4"),
            "mixed" => {
                if let Some(items) = body
                    .get("mixed")
                    .and_then(|v| v.get("msg_item"))
                    .and_then(|v| v.as_array())
                {
                    for (i, item) in items.iter().enumerate() {
                        let item_type = item.get("msgtype").and_then(|v| v.as_str()).unwrap_or("");
                        match item_type {
                            "text" => {
                                if let Some(part) = object_str(item.get("text"), "content") {
                                    if !text.is_empty() {
                                        text.push('\n');
                                    }
                                    text.push_str(&part);
                                }
                            }
                            "image" => push_media(
                                &mut media,
                                item.get("image"),
                                &format!("image_{}.jpg", i + 1),
                                "image/jpeg",
                            ),
                            "file" => {
                                let name = object_str(item.get("file"), "filename")
                                    .filter(|s| !s.is_empty())
                                    .unwrap_or_else(|| format!("file_{}.bin", i + 1));
                                push_media(
                                    &mut media,
                                    item.get("file"),
                                    &name,
                                    "application/octet-stream",
                                );
                            }
                            "voice" => {
                                if let Some(part) = object_str(item.get("voice"), "content") {
                                    if !text.is_empty() {
                                        text.push('\n');
                                    }
                                    text.push_str(&part);
                                }
                            }
                            _ => {}
                        }
                    }
                }
            }
            _ => return None,
        }

        Some(Self {
            principal,
            route,
            text,
            media,
            callback: None,
        })
    }
}

fn sender_userid(body: &serde_json::Map<String, Value>) -> String {
    body.get("from")
        .and_then(|v| v.get("userid"))
        .and_then(|v| v.as_str())
        .or_else(|| {
            body.get("sender")
                .and_then(|v| v.get("userid"))
                .and_then(|v| v.as_str())
        })
        .unwrap_or("")
        .to_string()
}

fn object_str(value: Option<&Value>, key: &str) -> Option<String> {
    value
        .and_then(|v| v.get(key))
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
}

fn push_media(media: &mut Vec<MediaRef>, obj: Option<&Value>, default_name: &str, mime: &str) {
    let Some(obj) = obj else { return };
    let Some(url) = obj
        .get("url")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
    else {
        return;
    };
    let aeskey = obj
        .get("aeskey")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string());
    let name = obj
        .get("filename")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .unwrap_or(default_name)
        .to_string();
    media.push(MediaRef {
        url: url.to_string(),
        aeskey,
        name,
        mime: mime.to_string(),
    });
}

fn wecom_cli_key_path() -> PathBuf {
    crate::paths::wecom_cli_key_path()
}

fn wecom_cli_enc_path() -> PathBuf {
    crate::paths::wecom_cli_enc_path()
}

fn write_creds_file(path: &PathBuf, creds: &BotCreds) -> Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let json = serde_json::to_string_pretty(&json!({
        "bot_id": creds.bot_id,
        "secret": creds.secret,
    }))?;
    std::fs::write(path, json)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mut perms = std::fs::metadata(path)?.permissions();
        perms.set_mode(0o600);
        std::fs::set_permissions(path, perms)?;
    }
    Ok(())
}

fn save_morphlink_creds(creds: &BotCreds) -> Result<PathBuf> {
    let path = crate::paths::wecom_cred_path_for(&creds.bot_id);
    write_creds_file(&path, creds)?;
    let _ = crate::paths::replace_wecom_creds_for_bot(&path, &creds.bot_id);
    Ok(path)
}

#[derive(Debug, Deserialize)]
struct QrGenerateResponse {
    data: Option<QrGenerateData>,
}

#[derive(Debug, Deserialize)]
struct QrGenerateData {
    scode: Option<String>,
    auth_url: Option<String>,
}

#[derive(Debug, Deserialize)]
struct QrQueryResponse {
    data: Option<QrQueryData>,
}

#[derive(Debug, Deserialize)]
struct QrQueryData {
    status: Option<String>,
    bot_info: Option<QrBotInfo>,
}

#[derive(Debug, Deserialize)]
struct QrBotInfo {
    botid: Option<String>,
    secret: Option<String>,
}

struct QrSession {
    scode: String,
    auth_url: String,
    page_url: String,
}

fn qr_plat_code() -> u8 {
    if cfg!(target_os = "macos") {
        1
    } else if cfg!(target_os = "windows") {
        2
    } else if cfg!(target_os = "linux") {
        3
    } else {
        0
    }
}

/// Same inverted Unicode half-block QR as WeChat login.
fn print_terminal_qr(auth_url: &str) {
    match QrCode::new(auth_url) {
        Ok(code) => {
            let image = code
                .render::<unicode::Dense1x2>()
                .dark_color(unicode::Dense1x2::Light)
                .light_color(unicode::Dense1x2::Dark)
                .build();
            eprintln!("\n{image}\n");
            eprintln!("Scan the QR code above with WeCom.\n");
        }
        Err(_) => {
            eprintln!("[wecom] Scan: {auth_url}");
        }
    }
}

async fn create_qr_session(client: &reqwest::Client) -> Result<QrSession> {
    let plat = qr_plat_code().to_string();
    let response = client
        .get(QR_GENERATE_URL)
        .query(&[("source", QR_SOURCE), ("plat", plat.as_str())])
        .send()
        .await
        .context("request WeCom QR session")?;
    let status = response.status();
    if !status.is_success() {
        let body = response.text().await.unwrap_or_default();
        return Err(anyhow!("WeCom QR generate failed ({status}): {body}"));
    }
    let parsed: QrGenerateResponse = response
        .json()
        .await
        .context("parse WeCom QR generate response")?;
    let data = parsed
        .data
        .ok_or_else(|| anyhow!("WeCom QR generate response missing data"))?;
    let scode = data
        .scode
        .filter(|s| !s.is_empty())
        .ok_or_else(|| anyhow!("WeCom QR generate response missing scode"))?;
    let auth_url = data
        .auth_url
        .filter(|s| !s.is_empty())
        .ok_or_else(|| anyhow!("WeCom QR generate response missing auth_url"))?;
    let page_url = format!("{QR_CODE_PAGE}?source={QR_SOURCE}&scode={scode}");
    Ok(QrSession {
        scode,
        auth_url,
        page_url,
    })
}

async fn poll_qr_session(client: &reqwest::Client, scode: &str) -> Result<BotCreds> {
    let start = std::time::Instant::now();
    loop {
        if start.elapsed() >= QR_POLL_TIMEOUT {
            return Err(anyhow!(
                "WeCom QR login timed out after 5 minutes. Re-run `morphlink login --channel wecom`."
            ));
        }
        let response = client
            .get(QR_QUERY_URL)
            .query(&[("scode", scode)])
            .send()
            .await
            .context("poll WeCom QR scan")?;
        let status = response.status();
        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            return Err(anyhow!("WeCom QR poll failed ({status}): {body}"));
        }
        let parsed: QrQueryResponse = response
            .json()
            .await
            .context("parse WeCom QR poll response")?;
        if let Some(data) = parsed.data {
            if data.status.as_deref() == Some("success") {
                let bot = data
                    .bot_info
                    .ok_or_else(|| anyhow!("WeCom QR scan succeeded but bot info was missing"))?;
                let bot_id = bot
                    .botid
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| anyhow!("WeCom QR scan succeeded but botid was empty"))?;
                let secret = bot
                    .secret
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| anyhow!("WeCom QR scan succeeded but secret was empty"))?;
                return Ok(BotCreds { bot_id, secret });
            }
        }
        tokio::time::sleep(QR_POLL_INTERVAL).await;
    }
}

async fn run_wecom_qr_auth() -> Result<BotCreds> {
    println!("Opening WeCom QR login...");
    println!("Scan the QR with the WeCom app that owns this AI bot.\n");
    let client = reqwest::Client::new();
    let session = create_qr_session(&client).await?;
    print_terminal_qr(&session.auth_url);
    println!("Or open:\n{}\n", session.page_url);
    println!("Waiting for scan...");
    let creds = poll_qr_session(&client, &session.scode).await?;
    println!("✔ Scan succeeded. Bot credentials captured.");
    Ok(creds)
}

fn preview_id(id: &str) -> String {
    let take = id.chars().take(8).collect::<String>();
    format!("{take}***")
}

fn route_from_principal(principal: &str) -> Route {
    if let Some(id) = principal.strip_suffix(GROUP_PRINCIPAL_SUFFIX) {
        Route {
            chatid: id.to_string(),
            chat_type: 2,
        }
    } else if let Some(id) = principal.strip_suffix(PRINCIPAL_SUFFIX) {
        Route {
            chatid: id.to_string(),
            chat_type: 1,
        }
    } else {
        Route {
            chatid: principal.to_string(),
            chat_type: 1,
        }
    }
}

fn env_creds() -> Option<BotCreds> {
    let bot_id = std::env::var("WECOM_BOT_ID")
        .ok()
        .filter(|s| !s.is_empty())
        .or_else(|| {
            std::env::var("WECHAT_BOT_ID")
                .ok()
                .filter(|s| !s.is_empty())
        })?;
    let secret = std::env::var("WECOM_BOT_SECRET")
        .ok()
        .filter(|s| !s.is_empty())
        .or_else(|| {
            std::env::var("WECHAT_BOT_SECRET")
                .ok()
                .filter(|s| !s.is_empty())
        })?;
    Some(BotCreds { bot_id, secret })
}

#[derive(Deserialize)]
struct FileCreds {
    bot_id: String,
    secret: String,
}

#[derive(Deserialize)]
struct WecomCliFile {
    bot: WecomCliBot,
}

#[derive(Deserialize)]
struct WecomCliBot {
    id: String,
    secret: String,
}

fn load_file_creds(path: &PathBuf) -> Result<BotCreds> {
    let data = std::fs::read_to_string(path).with_context(|| format!("read {}", path.display()))?;
    let parsed: FileCreds =
        serde_json::from_str(&data).with_context(|| format!("parse {}", path.display()))?;
    if parsed.bot_id.is_empty() || parsed.secret.is_empty() {
        return Err(anyhow!("empty bot_id/secret in {}", path.display()));
    }
    Ok(BotCreds {
        bot_id: parsed.bot_id,
        secret: parsed.secret,
    })
}

fn decrypt_wecom_cli_blob(key: &[u8], blob: &[u8]) -> Result<BotCreds> {
    if key.len() != 32 {
        return Err(anyhow!(
            "wecom-cli encryption key must decode to 32 bytes, got {}",
            key.len()
        ));
    }
    if blob.len() < 12 + 16 {
        return Err(anyhow!("credentials.enc is too short"));
    }
    let nonce = Nonce::from_slice(&blob[..12]);
    let cipher = Aes256Gcm::new_from_slice(key).map_err(|e| anyhow!("{e}"))?;
    let plaintext = cipher
        .decrypt(nonce, &blob[12..])
        .map_err(|_| anyhow!("failed to decrypt wecom-cli credentials.enc"))?;
    let parsed: WecomCliFile =
        serde_json::from_slice(&plaintext).context("parse decrypted wecom-cli credentials")?;
    if parsed.bot.id.is_empty() || parsed.bot.secret.is_empty() {
        return Err(anyhow!(
            "decrypted wecom-cli credentials missing bot.id/secret"
        ));
    }
    Ok(BotCreds {
        bot_id: parsed.bot.id,
        secret: parsed.bot.secret,
    })
}

fn load_wecom_cli_creds() -> Result<BotCreds> {
    let key_b64 = std::fs::read_to_string(wecom_cli_key_path())
        .context("read ~/.config/wecom/.encryption_key")?
        .trim()
        .to_string();
    let key = base64::engine::general_purpose::STANDARD
        .decode(key_b64.as_bytes())
        .context("decode wecom-cli encryption key")?;
    let blob =
        std::fs::read(wecom_cli_enc_path()).context("read ~/.config/wecom/credentials.enc")?;
    decrypt_wecom_cli_blob(&key, &blob)
}

fn load_credentials() -> Result<BotCreds> {
    if let Some(creds) = env_creds() {
        info!(
            "wecom credentials from environment ({})",
            preview_id(&creds.bot_id)
        );
        return Ok(creds);
    }

    if let Some(file_path) = crate::paths::list_wecom_accounts().into_iter().next() {
        let creds = load_file_creds(&file_path)?;
        info!(
            "wecom credentials from {} ({})",
            file_path.display(),
            preview_id(&creds.bot_id)
        );
        return Ok(creds);
    }

    Err(anyhow!(
        "no WeCom credentials. Run `morphlink login --channel wecom` to scan a QR."
    ))
}

/// True when at least one WeCom bot can be started without prompting.
/// wecom-cli's store is not a start source.
pub fn is_configured() -> bool {
    has_env_creds() || !list_accounts().is_empty()
}

/// True when `~/.config/wecom` can be decrypted. Detection only — not a default.
pub fn has_wecom_cli_store() -> bool {
    load_wecom_cli_creds().is_ok()
}

pub fn has_env_creds() -> bool {
    env_creds().is_some()
}

/// Bot id from `WECOM_BOT_ID` / `WECHAT_BOT_ID`, if set.
pub fn env_bot_id() -> Option<String> {
    env_creds().map(|c| c.bot_id)
}

/// MorphLink WeCom credential files (one per bot_id).
pub fn list_accounts() -> Vec<PathBuf> {
    crate::paths::list_wecom_accounts()
}

/// Read bot_id from a credential file (best-effort).
pub fn read_bot_id(path: &PathBuf) -> Option<String> {
    crate::paths::peek_bot_id(path)
}

/// Short status line that never includes secrets.
pub fn status_line() -> String {
    let mut parts = Vec::new();
    if let Some(creds) = env_creds() {
        parts.push(format!("env {}", preview_id(&creds.bot_id)));
    }
    for path in list_accounts() {
        match read_bot_id(&path) {
            Some(id) => parts.push(preview_id(&id)),
            None => {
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
        if has_wecom_cli_store() {
            "wecom: not configured (wecom-cli store detected, unused unless imported during login)"
                .to_string()
        } else {
            "wecom: not configured (run `morphlink login --channel wecom`)".to_string()
        }
    } else {
        format!("wecom: {} account(s) ({})", parts.len(), parts.join(", "))
    }
}

fn parse_confirm_yes(input: &str) -> bool {
    matches!(input.trim().to_ascii_lowercase().as_str(), "y" | "yes")
}

fn confirm_wecom_cli_import(bot_id: &str) -> bool {
    print!(
        "Detected a wecom-cli account ({}).\nMorphLink does not import it by default.\nImport into MorphLink? [y/N] ",
        preview_id(bot_id)
    );
    use std::io::Write;
    let _ = std::io::stdout().flush();
    let mut input = String::new();
    match std::io::stdin().read_line(&mut input) {
        Ok(_) => parse_confirm_yes(&input),
        Err(_) => false,
    }
}

/// QR-login a WeCom AI bot and save bot_id/secret under `~/.morphlink/wecom/`.
///
/// A second scan of the same `bot_id` overwrites that slot. Scanning a different
/// company's bot adds another file, so many enterprises can stay connected.
/// A local wecom-cli store is mentioned only when MorphLink has no file yet,
/// and is imported only after an explicit yes. Default is always a QR scan.
pub async fn login() -> Result<()> {
    if list_accounts().is_empty() {
        if let Ok(creds) = load_wecom_cli_creds() {
            if confirm_wecom_cli_import(&creds.bot_id) {
                let path = save_morphlink_creds(&creds)?;
                println!(
                    "Imported wecom-cli credentials ({}) to {}.\nwecom-cli store was left untouched.\nRun `morphlink login --channel wecom` again to add another company.",
                    preview_id(&creds.bot_id),
                    path.display()
                );
                return Ok(());
            }
            println!("Skipping wecom-cli import. Scanning a QR instead.\n");
        }
    }

    println!("Login WeCom AI bot (scan QR in terminal)...");
    println!("Scan with the WeCom app that owns this bot. Repeat to add another company.\n");
    let creds = run_wecom_qr_auth().await?;
    let path = save_morphlink_creds(&creds)?;
    println!(
        "✅ WeCom logged in as {}.\n   Credentials: {}",
        preview_id(&creds.bot_id),
        path.display()
    );
    Ok(())
}

/// Connect one WeCom credential file to Morphz until cancelled.
pub async fn run_account(
    cred_path: PathBuf,
    url: String,
    token: String,
    timeout: u64,
) -> Result<()> {
    let creds = load_file_creds(&cred_path)?;
    run_with_creds(creds, url, token, timeout).await
}

/// Connect the WeCom aibot and bridge it to Morphz until cancelled.
pub async fn run(url: String, token: String, timeout: u64) -> Result<()> {
    let creds = load_credentials()?;
    run_with_creds(creds, url, token, timeout).await
}

async fn run_with_creds(creds: BotCreds, url: String, token: String, timeout: u64) -> Result<()> {
    let account_id = creds.bot_id.clone();
    println!("✅ [wecom] connecting as {}...", preview_id(&account_id));

    let mut ws_options = WSClientOptions::new(&creds.bot_id, &creds.secret);
    // Keep the aibot long-connect alive; crates.io 1.0.2 advertised this but did not reconnect.
    ws_options.max_reconnect_attempts = -1;
    let client = WSClient::new(ws_options);
    drop(creds);

    client
        .on_connected(|| {
            info!("wecom websocket connected");
        })
        .await;
    client
        .on_authenticated(|| {
            info!("wecom websocket authenticated");
        })
        .await;
    client
        .on_disconnected(|reason| {
            warn!("wecom websocket disconnected: {reason}");
        })
        .await;
    client
        .on_reconnecting(|attempt| {
            info!("wecom websocket reconnecting (attempt {attempt})");
        })
        .await;
    client
        .on_error(|error| {
            error!("wecom sdk error: {error}");
        })
        .await;

    let (tx, mut rx) = mpsc::channel::<InboundMessage>(100);
    client
        .on_message(move |frame| match InboundMessage::from_frame(frame) {
            Some(msg) if msg.has_content() => {
                println!("\n[wecom] {}: {}", msg.principal, msg.text);
                if tx.try_send(msg).is_err() {
                    warn!("wecom inbound queue full; dropping message");
                }
            }
            _ => {}
        })
        .await;

    client
        .connect()
        .await
        .map_err(|e| anyhow!("wecom connect failed: {e}"))?;
    println!("✅ [wecom] connected as {}!", preview_id(&account_id));

    let bridge = Backend::for_account(&url, &token, timeout, &account_id, CHANNEL)?;
    let routes: Arc<Mutex<HashMap<String, Route>>> = Arc::new(Mutex::new(HashMap::new()));
    let streams: Arc<Mutex<HashMap<String, StreamTurn>>> = Arc::new(Mutex::new(HashMap::new()));

    let client_for_delivery = client.clone();
    let bridge_for_delivery = bridge.clone();
    let routes_for_delivery = routes.clone();
    let streams_for_delivery = streams.clone();
    let account_for_delivery = account_id.clone();
    tokio::spawn(async move {
        loop {
            match bridge_for_delivery.poll_deliveries().await {
                Ok(deliveries) => {
                    for delivery in deliveries {
                        let (user_id, session_id, sequence) = delivery.ack_target();
                        if deliver_to_wecom(
                            &client_for_delivery,
                            &account_for_delivery,
                            &routes_for_delivery,
                            &streams_for_delivery,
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
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        }
    });

    let client_for_submit = client.clone();
    let routes_for_submit = routes.clone();
    let streams_for_submit = streams.clone();
    tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            {
                let mut map = routes_for_submit.lock().await;
                map.insert(msg.principal.clone(), msg.route.clone());
            }

            start_thinking(&client_for_submit, &streams_for_submit, &msg).await;

            let mut attachments: Vec<MessageAttachment> = Vec::new();
            for media in msg.media {
                if attachments.len() >= 8 {
                    warn!("skipping attachment {} (max 8 per message)", media.name);
                    continue;
                }
                match client_for_submit
                    .download_file(media.url.as_str(), media.aeskey.as_deref())
                    .await
                {
                    Ok((data, filename)) => {
                        if data.len() > 20 * 1024 * 1024 {
                            warn!(
                                "skipping oversized attachment {} ({} bytes)",
                                media.name,
                                data.len()
                            );
                            continue;
                        }
                        let name = filename.filter(|s| !s.is_empty()).unwrap_or(media.name);
                        attachments.push(MessageAttachment {
                            name,
                            media_type: media.mime,
                            data_base64: base64::engine::general_purpose::STANDARD.encode(&data),
                        });
                    }
                    Err(e) => warn!("failed to download {}: {e}", media.name),
                }
            }

            match bridge
                .submit_message(&msg.principal, &msg.text, attachments)
                .await
            {
                Ok(receipt) => info!(
                    "submitted {} for {} (event={:?})",
                    receipt.client_message_id, msg.principal, receipt.event_id
                ),
                Err(e) => {
                    error!("morphz submit error for {}: {e}", msg.principal);
                    let turn = {
                        let mut map = streams_for_submit.lock().await;
                        take_live_stream(&mut map, &msg.principal, SystemTime::now())
                    };
                    deliver_text(
                        &client_for_submit,
                        &account_id,
                        &msg.principal,
                        &msg.route,
                        turn,
                        &format!("消息提交失败：{e}"),
                    )
                    .await;
                }
            }
        }
    });

    // SDK owns reconnect. Block until the process is stopped.
    std::future::pending::<()>().await;
    #[allow(unreachable_code)]
    Ok(())
}

async fn start_thinking(
    client: &WSClient,
    streams: &Arc<Mutex<HashMap<String, StreamTurn>>>,
    msg: &InboundMessage,
) {
    let Some(frame) = msg.callback.clone() else {
        return;
    };
    let now = SystemTime::now();
    let turn = StreamTurn {
        frame,
        stream_id: generate_req_id("stream"),
        created_at: now,
    };
    match send_stream(client, &turn, THINKING_PLACEHOLDER, false).await {
        Ok(()) => {
            let prev = {
                let mut map = streams.lock().await;
                put_stream(&mut map, msg.principal.clone(), turn, now)
            };
            if let Some(prev) = prev {
                // A new inbound supersedes the previous bubble; freeze it so it
                // does not keep spinning for 24h.
                if let Err(e) = send_stream(client, &prev, "", true).await {
                    warn!(
                        "wecom failed to finish superseded stream {}: {e}",
                        prev.stream_id
                    );
                }
            }
        }
        Err(e) => warn!("wecom thinking stream failed: {e}"),
    }
}

async fn deliver_to_wecom(
    client: &WSClient,
    account_id: &str,
    routes: &Arc<Mutex<HashMap<String, Route>>>,
    streams: &Arc<Mutex<HashMap<String, StreamTurn>>>,
    delivery: BridgeDelivery,
) -> bool {
    let user_id = match &delivery {
        BridgeDelivery::Reply { user_id, .. }
        | BridgeDelivery::NoReply { user_id, .. }
        | BridgeDelivery::RuntimeError { user_id, .. }
        | BridgeDelivery::Progress { user_id, .. } => user_id.clone(),
    };

    let route = {
        let map = routes.lock().await;
        map.get(&user_id)
            .cloned()
            .unwrap_or_else(|| route_from_principal(&user_id))
    };
    let turn = {
        let mut map = streams.lock().await;
        take_live_stream(&mut map, &user_id, SystemTime::now())
    };

    match delivery {
        BridgeDelivery::Reply {
            user_id,
            text,
            attachments,
            ..
        } => {
            let outbound = format_wecom_outbound(text, &attachments);
            if outbound.is_empty() {
                if let Some(turn) = turn {
                    return deliver_text(client, account_id, &user_id, &route, Some(turn), "")
                        .await;
                }
                return true;
            }
            deliver_text(client, account_id, &user_id, &route, turn, &outbound).await
        }
        BridgeDelivery::NoReply { user_id, .. } => {
            info!("Morphz intentionally produced no reply for {user_id}");
            if let Some(turn) = turn {
                return deliver_text(client, account_id, &user_id, &route, Some(turn), "").await;
            }
            true
        }
        BridgeDelivery::RuntimeError { user_id, error, .. } => {
            error!("Morphz runtime error for {user_id}: {error}");
            deliver_text(
                client,
                account_id,
                &user_id,
                &route,
                turn,
                &format!("Runtime 处理消息时发生错误：{error}"),
            )
            .await
        }
        BridgeDelivery::Progress { user_id, text, .. } => {
            // A stream reply requires a live inbound callback frame; progress is
            // delivered as proactive markdown instead (the Runtime already batches).
            let mut ok = true;
            for chunk in safe_split_text(&text, 3500) {
                match send_markdown(client, &route, &chunk).await {
                    Ok(()) => println!(
                        "[wecom-delivered] account={} user={} progress={}",
                        preview_id(account_id),
                        user_id,
                        chunk
                    ),
                    Err(e) => {
                        error!(
                            "wecom progress send error for account {} user {}: {e}",
                            preview_id(account_id),
                            user_id
                        );
                        ok = false;
                    }
                }
            }
            ok
        }
    }
}

fn format_wecom_outbound(mut text: String, attachments: &[String]) -> String {
    if attachments.is_empty() {
        return text;
    }
    // aibot send_message / stream only supports markdown / template_card.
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
        "（附件已生成，当前企业微信通道仅投递文本：{}）",
        names.join(", ")
    ));
    warn!(
        "wecom cannot send native files via aibot; mentioned {} attachment(s)",
        attachments.len()
    );
    text
}

async fn send_stream(
    client: &WSClient,
    turn: &StreamTurn,
    content: &str,
    finish: bool,
) -> Result<()> {
    match client
        .reply_stream(&turn.frame, &turn.stream_id, content, finish, None, None)
        .await
    {
        Ok(frame) => {
            if let Some(code) = frame.errcode {
                if code != 0 {
                    return Err(anyhow!(
                        "wecom reply_stream errcode={code} errmsg={:?}",
                        frame.errmsg
                    ));
                }
            }
            Ok(())
        }
        Err(e) => Err(anyhow!("{e}")),
    }
}

async fn deliver_text(
    client: &WSClient,
    account_id: &str,
    user_id: &str,
    route: &Route,
    turn: Option<StreamTurn>,
    text: &str,
) -> bool {
    if let DeliveryMode::Stream { stream_id } = delivery_mode(turn.as_ref(), SystemTime::now()) {
        if let Some(turn) = turn {
            let chunks = if text.is_empty() {
                vec![String::new()]
            } else {
                safe_split_text(text, 3500)
            };
            let first = chunks.first().map(String::as_str).unwrap_or("");
            match send_stream(client, &turn, first, true).await {
                Ok(()) => {
                    println!(
                        "[wecom-delivered] account={} user={} stream={} text={}",
                        preview_id(account_id),
                        user_id,
                        stream_id,
                        first
                    );
                    let mut ok = true;
                    for chunk in chunks.iter().skip(1) {
                        match send_markdown(client, route, chunk).await {
                            Ok(()) => println!(
                                "[wecom-delivered] account={} user={} text={}",
                                preview_id(account_id),
                                user_id,
                                chunk
                            ),
                            Err(e) => {
                                error!(
                                    "wecom send error for account {} user {}: {e}",
                                    preview_id(account_id),
                                    user_id
                                );
                                ok = false;
                            }
                        }
                    }
                    return ok;
                }
                Err(e) => {
                    warn!("wecom stream delivery failed, falling back to send_message: {e}")
                }
            }
        }
    }

    if text.is_empty() {
        return true;
    }
    let mut ok = true;
    for chunk in safe_split_text(text, 3500) {
        match send_markdown(client, route, &chunk).await {
            Ok(()) => println!(
                "[wecom-delivered] account={} user={} text={}",
                preview_id(account_id),
                user_id,
                chunk
            ),
            Err(e) => {
                error!(
                    "wecom send error for account {} user {}: {e}",
                    preview_id(account_id),
                    user_id
                );
                ok = false;
            }
        }
    }
    ok
}

async fn send_markdown(client: &WSClient, route: &Route, text: &str) -> Result<()> {
    let body = json!({
        "msgtype": "markdown",
        "markdown": { "content": text },
        "chat_type": route.chat_type,
    });
    let mut last_err = None;
    for attempt in 0..3 {
        match client.send_message(&route.chatid, body.clone()).await {
            Ok(frame) => {
                if let Some(code) = frame.errcode {
                    if code != 0 {
                        last_err = Some(anyhow!(
                            "wecom send_message errcode={code} errmsg={:?}",
                            frame.errmsg
                        ));
                        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                        continue;
                    }
                }
                return Ok(());
            }
            Err(e) => {
                last_err = Some(anyhow!("{e}"));
                warn!("wecom send_message error (attempt {}/3): {e}", attempt + 1);
                tokio::time::sleep(std::time::Duration::from_millis(500)).await;
            }
        }
    }
    Err(last_err.unwrap_or_else(|| anyhow!("wecom send_message failed")))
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
    use serde_json::json;

    #[test]
    fn principal_single_and_group() {
        let single = InboundMessage::from_body(
            json!({
                "msgtype": "text",
                "chattype": "single",
                "from": { "userid": "woUSER" },
                "text": { "content": "hi" }
            })
            .as_object()
            .unwrap(),
        )
        .unwrap();
        assert_eq!(single.principal, "woUSER@im.wecom");
        assert_eq!(single.route.chat_type, 1);
        assert_eq!(single.route.chatid, "woUSER");
        assert_eq!(single.text, "hi");

        let group = InboundMessage::from_body(
            json!({
                "msgtype": "text",
                "chattype": "group",
                "chatid": "wrCHAT",
                "from": { "userid": "woUSER" },
                "text": { "content": "hi group" }
            })
            .as_object()
            .unwrap(),
        )
        .unwrap();
        assert_eq!(group.principal, "wrCHAT@im.wecom.group");
        assert_eq!(group.route.chat_type, 2);
        assert_eq!(group.route.chatid, "wrCHAT");
    }

    #[test]
    fn parse_image_and_voice() {
        let image = InboundMessage::from_body(
            json!({
                "msgtype": "image",
                "from": { "userid": "woUSER" },
                "image": { "url": "https://example/img", "aeskey": "abc" }
            })
            .as_object()
            .unwrap(),
        )
        .unwrap();
        assert!(image.text.is_empty());
        assert_eq!(image.media.len(), 1);
        assert_eq!(image.media[0].url, "https://example/img");

        let voice = InboundMessage::from_body(
            json!({
                "msgtype": "voice",
                "from": { "userid": "woUSER" },
                "voice": { "content": "转写文本" }
            })
            .as_object()
            .unwrap(),
        )
        .unwrap();
        assert_eq!(voice.text, "转写文本");
        assert!(voice.media.is_empty());
    }

    #[test]
    fn skips_events_and_empty_senders() {
        assert!(InboundMessage::from_body(
            json!({
                "msgtype": "event",
                "from": { "userid": "woUSER" },
                "event": { "eventtype": "enter_chat" }
            })
            .as_object()
            .unwrap()
        )
        .is_none());
        assert!(InboundMessage::from_body(
            json!({
                "msgtype": "text",
                "text": { "content": "x" }
            })
            .as_object()
            .unwrap()
        )
        .is_none());
    }

    #[test]
    fn route_from_principal_roundtrip() {
        let single = route_from_principal("woUSER@im.wecom");
        assert_eq!(single.chatid, "woUSER");
        assert_eq!(single.chat_type, 1);
        let group = route_from_principal("wrCHAT@im.wecom.group");
        assert_eq!(group.chatid, "wrCHAT");
        assert_eq!(group.chat_type, 2);
    }

    #[test]
    fn decrypts_aes256_gcm_nonce_prefix() {
        let key = [7u8; 32];
        let cipher = Aes256Gcm::new_from_slice(&key).unwrap();
        let nonce_bytes = [3u8; 12];
        let nonce = Nonce::from_slice(&nonce_bytes);
        let plaintext = br#"{"bot":{"id":"bot-x","secret":"sec-y","create_time":1},"token":"t"}"#;
        let ct = cipher.encrypt(nonce, plaintext.as_ref()).unwrap();
        let mut blob = nonce_bytes.to_vec();
        blob.extend_from_slice(&ct);
        let creds = decrypt_wecom_cli_blob(&key, &blob).unwrap();
        assert_eq!(creds.bot_id, "bot-x");
        assert_eq!(creds.secret, "sec-y");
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
    fn writes_and_reloads_morphlink_wecom_creds() {
        let dir = std::env::temp_dir().join(format!(
            "morphlink-wecom-cred-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("credentials.json");
        let creds = BotCreds {
            bot_id: "bot-id-1".into(),
            secret: "bot-secret-1".into(),
        };
        write_creds_file(&path, &creds).unwrap();
        let loaded = load_file_creds(&path).unwrap();
        assert_eq!(loaded.bot_id, "bot-id-1");
        assert_eq!(loaded.secret, "bot-secret-1");
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn sample_frame(req_id: &str) -> WsFrame {
        WsFrame {
            cmd: Some("aibot_msg_callback".into()),
            headers: wecom_aibot_rust_sdk::WsFrameHeaders {
                req_id: req_id.into(),
            },
            body: Some(json!({
                "msgtype": "text",
                "from": { "userid": "woUSER" },
                "text": { "content": "hi" }
            })),
            errcode: None,
            errmsg: None,
        }
    }

    fn sample_turn(stream_id: &str, created_at: SystemTime) -> StreamTurn {
        StreamTurn {
            frame: sample_frame("req-1"),
            stream_id: stream_id.into(),
            created_at,
        }
    }

    #[test]
    fn from_frame_keeps_callback_for_stream_reply() {
        let frame = sample_frame("req-keep");
        let msg = InboundMessage::from_frame(&frame).unwrap();
        assert_eq!(msg.callback.unwrap().headers.req_id, "req-keep");
        let parsed = InboundMessage::from_body(
            json!({
                "msgtype": "text",
                "from": { "userid": "woUSER" },
                "text": { "content": "hi" }
            })
            .as_object()
            .unwrap(),
        )
        .unwrap();
        assert!(parsed.callback.is_none());
    }

    #[test]
    fn delivery_uses_stream_when_live_frame_present() {
        let now = SystemTime::now();
        let turn = sample_turn("stream-abc", now);
        match delivery_mode(Some(&turn), now) {
            DeliveryMode::Stream { stream_id } => assert_eq!(stream_id, "stream-abc"),
            other => panic!("expected stream, got {other:?}"),
        }
    }

    #[test]
    fn delivery_falls_back_to_send_message_when_frame_absent_or_expired() {
        let now = SystemTime::now();
        assert_eq!(delivery_mode(None, now), DeliveryMode::SendMessage);

        let expired_at = now
            .checked_sub(STREAM_TTL + Duration::from_secs(1))
            .unwrap();
        let expired = sample_turn("old", expired_at);
        assert_eq!(
            delivery_mode(Some(&expired), now),
            DeliveryMode::SendMessage
        );
    }

    #[test]
    fn parses_qr_generate_response() {
        let parsed: QrGenerateResponse = serde_json::from_str(
            r#"{"data":{"scode":"abc","auth_url":"https://work.weixin.qq.com/ai/qc/x"}}"#,
        )
        .unwrap();
        let data = parsed.data.unwrap();
        assert_eq!(data.scode.as_deref(), Some("abc"));
        assert_eq!(
            data.auth_url.as_deref(),
            Some("https://work.weixin.qq.com/ai/qc/x")
        );
    }

    #[test]
    fn parses_qr_query_success() {
        let parsed: QrQueryResponse = serde_json::from_str(
            r#"{"data":{"status":"success","bot_info":{"botid":"bot-1","secret":"sec-1"}}}"#,
        )
        .unwrap();
        let data = parsed.data.unwrap();
        assert_eq!(data.status.as_deref(), Some("success"));
        let bot = data.bot_info.unwrap();
        assert_eq!(bot.botid.as_deref(), Some("bot-1"));
        assert_eq!(bot.secret.as_deref(), Some("sec-1"));
    }

    #[test]
    fn parses_qr_query_pending_without_bot() {
        let parsed: QrQueryResponse =
            serde_json::from_str(r#"{"data":{"status":"pending"}}"#).unwrap();
        let data = parsed.data.unwrap();
        assert_ne!(data.status.as_deref(), Some("success"));
        assert!(data.bot_info.is_none());
    }

    #[test]
    fn qr_plat_code_is_known() {
        let plat = qr_plat_code();
        assert!(plat <= 3, "unexpected plat code {plat}");
        #[cfg(target_os = "macos")]
        assert_eq!(plat, 1);
        #[cfg(target_os = "windows")]
        assert_eq!(plat, 2);
        #[cfg(target_os = "linux")]
        assert_eq!(plat, 3);
    }

    #[test]
    fn parse_confirm_yes_only_accepts_y() {
        assert!(parse_confirm_yes("y"));
        assert!(parse_confirm_yes("Y"));
        assert!(parse_confirm_yes(" yes "));
        assert!(!parse_confirm_yes(""));
        assert!(!parse_confirm_yes("n"));
        assert!(!parse_confirm_yes("import"));
    }

    #[test]
    fn renders_wechat_style_terminal_qr() {
        let code = QrCode::new("https://work.weixin.qq.com/ai/qc/x").unwrap();
        let image = code
            .render::<unicode::Dense1x2>()
            .dark_color(unicode::Dense1x2::Light)
            .light_color(unicode::Dense1x2::Dark)
            .build();
        assert!(image.lines().count() > 5);
        assert!(image.len() > 20);
    }

    #[test]
    fn stream_id_reused_until_finish_take() {
        let now = SystemTime::now();
        let mut map = HashMap::new();
        let first = sample_turn("stream-1", now);
        assert!(put_stream(&mut map, "woUSER@im.wecom".into(), first, now).is_none());

        let second = sample_turn("stream-2", now);
        let displaced = put_stream(&mut map, "woUSER@im.wecom".into(), second, now).unwrap();
        assert_eq!(displaced.stream_id, "stream-1");

        let taken = take_live_stream(&mut map, "woUSER@im.wecom", now).unwrap();
        assert_eq!(taken.stream_id, "stream-2");
        assert!(take_live_stream(&mut map, "woUSER@im.wecom", now).is_none());
    }
}
