//! Feishu (Lark) channel adapter.
//!
//! Ingress uses the long-connection mode (`POST /open-apis/event/ws/create` to
//! obtain a WebSocket endpoint, then listen for `im.message.receive_v1`).
//! Send uses CardKit streaming cards (`POST /open-apis/cardkit/v1/cards` plus
//! `msg_type=interactive`), falling back to `POST /open-apis/im/v1/messages`.
//! Feishu has no typing indicator API; instead an inbound message immediately
//! posts a placeholder card that the reply later streams into.
//!
//! Credentials:
//!   1. `FEISHU_APP_ID` + `FEISHU_APP_SECRET`
//!   2. `~/.morphlink/feishu/credentials_{app_id}.json`
//!
//! Principal IDs stay on this channel:
//!   `{open_id}@im.feishu`        (private chat)
//!   `{chat_id}@im.feishu.group`  (group chat)

use anyhow::{anyhow, Context, Result};
use futures_util::{SinkExt, StreamExt};
use qrcode::{render::unicode, QrCode};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use tracing::{error, info, warn};

use crate::backend::Backend;
use crate::morphz_bridge::{BridgeDelivery, MessageAttachment};

const CHANNEL: &str = "feishu";
const PRINCIPAL_SUFFIX: &str = "@im.feishu";
const GROUP_PRINCIPAL_SUFFIX: &str = "@im.feishu.group";
const API_BASE: &str = "https://open.feishu.cn";
/// Refresh the tenant access token 5 minutes before its declared expiry.
const TOKEN_REFRESH_MARGIN_SECS: i64 = 300;
/// Recreate the long connection at least this often.
const WS_MAX_AGE_SECS: u64 = 3600;
/// QR onboarding endpoint (Feishu app registration; same protocol the
/// `@larksuite/openclaw-lark-tools` installer uses).
const REGISTRATION_URL: &str = "https://accounts.feishu.cn/oauth/v1/app/registration";
const REGISTRATION_URL_LARK: &str = "https://accounts.larksuite.com/oauth/v1/app/registration";
const QR_POLL_MAX_SECS: u64 = 600;

/// Same inverted Unicode half-block QR as WeChat/WeCom login.
fn print_terminal_qr(auth_url: &str) {
    match QrCode::new(auth_url) {
        Ok(code) => {
            let image = code
                .render::<unicode::Dense1x2>()
                .dark_color(unicode::Dense1x2::Light)
                .light_color(unicode::Dense1x2::Dark)
                .build();
            eprintln!("\n{image}\n");
            eprintln!("Scan the QR code above with Feishu.\n");
        }
        Err(_) => {
            eprintln!("[feishu] Scan: {auth_url}");
        }
    }
}

fn registration_form(fields: &[(&str, &str)]) -> String {
    fields
        .iter()
        .map(|(k, v)| format!("{k}={}", urlencoded(v)))
        .collect::<Vec<_>>()
        .join("&")
}

fn urlencoded(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

async fn registration_post(
    client: &reqwest::Client,
    url: &str,
    fields: &[(&str, &str)],
) -> Result<Value> {
    let resp = client
        .post(url)
        .header("Content-Type", "application/x-www-form-urlencoded")
        .body(registration_form(fields))
        .send()
        .await
        .context("feishu app registration")?;
    let text = resp.text().await.unwrap_or_default();
    serde_json::from_str(&text).with_context(|| format!("parse feishu registration: {text}"))
}

/// Create a Feishu bot by QR scan: Feishu provisions the app for you and
/// returns app_id/app_secret. No developer-console step needed.
async fn qr_login() -> Result<AppCreds> {
    let client = http_client(Duration::from_secs(15))?;
    let init = registration_post(&client, REGISTRATION_URL, &[("action", "init")]).await?;
    let supported = init
        .get("supported_auth_methods")
        .and_then(|m| m.as_array())
        .map(|a| a.iter().filter_map(|m| m.as_str()).collect::<Vec<_>>())
        .unwrap_or_default();
    if !supported.contains(&"client_secret") {
        return Err(anyhow!(
            "this Feishu environment does not support QR bot provisioning (client_secret missing)"
        ));
    }
    let begin = registration_post(
        &client,
        REGISTRATION_URL,
        &[
            ("action", "begin"),
            ("archetype", "PersonalAgent"),
            ("auth_method", "client_secret"),
            ("request_user_info", "open_id"),
        ],
    )
    .await?;
    let device_code = begin
        .get("device_code")
        .and_then(|d| d.as_str())
        .ok_or_else(|| anyhow!("feishu registration begin returned no device_code"))?
        .to_string();
    let qr_url = begin
        .get("verification_uri_complete")
        .or_else(|| begin.get("verification_uri"))
        .and_then(|u| u.as_str())
        .ok_or_else(|| anyhow!("feishu registration begin returned no verification uri"))?;
    println!("Scan with Feishu to create your bot (请使用飞书扫码，自动创建机器人):");
    println!("{qr_url}\n");
    print_terminal_qr(qr_url);

    let mut poll_url = REGISTRATION_URL;
    let deadline = std::time::Instant::now() + Duration::from_secs(QR_POLL_MAX_SECS);
    loop {
        if std::time::Instant::now() >= deadline {
            return Err(anyhow!("feishu QR login timed out; run login again"));
        }
        tokio::time::sleep(Duration::from_secs(3)).await;
        let poll = registration_post(
            &client,
            poll_url,
            &[("action", "poll"), ("device_code", &device_code)],
        )
        .await?;
        // A lark-brand tenant must poll the larksuite domain instead.
        if poll_url == REGISTRATION_URL
            && poll
                .pointer("/user_info/tenant_brand")
                .and_then(|b| b.as_str())
                == Some("lark")
        {
            poll_url = REGISTRATION_URL_LARK;
            continue;
        }
        let app_id = poll.get("client_id").and_then(|v| v.as_str()).unwrap_or("");
        let app_secret = poll
            .get("client_secret")
            .and_then(|v| v.as_str())
            .unwrap_or("");
        if !app_id.is_empty() && !app_secret.is_empty() {
            println!("Feishu bot created (app_id …{}).", tail(app_id, 4));
            return Ok(AppCreds {
                app_id: app_id.to_string(),
                app_secret: app_secret.to_string(),
            });
        }
        match poll.get("error").and_then(|e| e.as_str()) {
            Some("authorization_pending") | None => {}
            Some("slow_down") => tokio::time::sleep(Duration::from_secs(5)).await,
            Some("access_denied") => return Err(anyhow!("feishu QR authorization denied")),
            Some("expired_token") => {
                return Err(anyhow!("feishu QR session expired; run login again"))
            }
            Some(other) => warn!("feishu QR poll returned {other}"),
        }
    }
}

#[derive(Clone)]
struct AppCreds {
    app_id: String,
    app_secret: String,
}

#[derive(Serialize, Deserialize, Clone)]
struct FileCreds {
    app_id: String,
    app_secret: String,
}

struct TokenCache {
    token: String,
    expires_at: Instant,
}

impl TokenCache {
    fn fresh(&self) -> Option<&str> {
        if Instant::now() < self.expires_at {
            Some(self.token.as_str())
        } else {
            None
        }
    }
}

struct InboundMessage {
    principal: String,
    receive_id: String,
    receive_id_type: String,
    text: String,
}

impl InboundMessage {
    fn from_event(v: &Value) -> Option<Self> {
        let event_type = v
            .pointer("/header/event_type")
            .and_then(|t| t.as_str())
            .unwrap_or_default();
        if event_type != "im.message.receive_v1" {
            return None;
        }
        let event = v.get("event")?;
        let sender = event.get("sender")?;
        // Bots (including ourselves) report sender_type "app".
        if sender.get("sender_type").and_then(|s| s.as_str()) == Some("app") {
            return None;
        }
        let message = event.get("message")?;
        if message.get("message_type").and_then(|t| t.as_str()) != Some("text") {
            return None;
        }
        let content = message.get("content")?.as_str()?;
        let text = serde_json::from_str::<Value>(content)
            .ok()
            .and_then(|c| c.get("text").and_then(|t| t.as_str()).map(String::from))
            .unwrap_or_default();
        if text.trim().is_empty() {
            return None;
        }
        let chat_id = message.get("chat_id")?.as_str()?.to_string();
        let chat_type = message
            .get("chat_type")
            .and_then(|t| t.as_str())
            .unwrap_or("p2p");
        let (principal, receive_id, receive_id_type) = if chat_type == "group" {
            (
                format!("{chat_id}{GROUP_PRINCIPAL_SUFFIX}"),
                chat_id,
                "chat_id".to_string(),
            )
        } else {
            let open_id = sender
                .pointer("/sender_id/open_id")
                .and_then(|o| o.as_str())?
                .to_string();
            (
                format!("{open_id}{PRINCIPAL_SUFFIX}"),
                open_id,
                "open_id".to_string(),
            )
        };
        Some(Self {
            principal,
            receive_id,
            receive_id_type,
            text,
        })
    }
}

fn route_from_principal(principal: &str) -> Option<(String, String)> {
    if let Some(id) = principal.strip_suffix(GROUP_PRINCIPAL_SUFFIX) {
        Some((id.to_string(), "chat_id".to_string()))
    } else if let Some(id) = principal.strip_suffix(PRINCIPAL_SUFFIX) {
        Some((id.to_string(), "open_id".to_string()))
    } else {
        None
    }
}

fn env_creds() -> Option<AppCreds> {
    let app_id = std::env::var("FEISHU_APP_ID")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())?;
    let app_secret = std::env::var("FEISHU_APP_SECRET")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())?;
    Some(AppCreds { app_id, app_secret })
}

/// True when a Feishu app can be started without prompting.
pub fn is_configured() -> bool {
    has_env_creds() || !list_accounts().is_empty()
}

pub fn has_env_creds() -> bool {
    env_creds().is_some()
}

pub fn env_app_id() -> Option<String> {
    env_creds().map(|c| c.app_id)
}

/// MorphLink Feishu credential files (one per app_id).
pub fn list_accounts() -> Vec<PathBuf> {
    crate::paths::list_feishu_accounts()
}

/// Read app_id from a credential file (best-effort).
pub fn read_app_id(path: &PathBuf) -> Option<String> {
    crate::paths::peek_feishu_app_id(path)
}

/// Short status line that never includes the app secret.
pub fn status_line() -> String {
    if has_env_creds() {
        "feishu: using FEISHU_APP_ID/FEISHU_APP_SECRET from environment".to_string()
    } else {
        "feishu: no accounts. Run `morphlink login --channel feishu` to add one.".to_string()
    }
}

fn write_creds_file(path: &PathBuf, creds: &AppCreds) -> Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).with_context(|| format!("create {}", parent.display()))?;
    }
    let file = FileCreds {
        app_id: creds.app_id.clone(),
        app_secret: creds.app_secret.clone(),
    };
    let data = serde_json::to_string_pretty(&file)?;
    std::fs::write(path, data).with_context(|| format!("write {}", path.display()))?;
    Ok(())
}

fn load_file_creds(path: &PathBuf) -> Result<AppCreds> {
    let data = std::fs::read_to_string(path).with_context(|| format!("read {}", path.display()))?;
    let parsed: FileCreds =
        serde_json::from_str(&data).with_context(|| format!("parse {}", path.display()))?;
    if parsed.app_id.trim().is_empty() || parsed.app_secret.trim().is_empty() {
        return Err(anyhow!("empty app_id/app_secret in {}", path.display()));
    }
    Ok(AppCreds {
        app_id: parsed.app_id,
        app_secret: parsed.app_secret,
    })
}

fn load_credentials() -> Result<AppCreds> {
    if let Some(creds) = env_creds() {
        return Ok(creds);
    }
    let accounts = list_accounts();
    if let Some(first) = accounts.first() {
        return load_file_creds(first);
    }
    Err(anyhow!(
        "no Feishu credentials. Run `morphlink login --channel feishu` or set FEISHU_APP_ID/FEISHU_APP_SECRET."
    ))
}

fn http_client(timeout: Duration) -> Result<reqwest::Client> {
    reqwest::Client::builder()
        .timeout(timeout)
        .build()
        .context("build feishu http client")
}

async fn fetch_tenant_token(client: &reqwest::Client, creds: &AppCreds) -> Result<(String, i64)> {
    let url = format!("{API_BASE}/open-apis/auth/v3/tenant_access_token/internal");
    let resp = client
        .post(url)
        .json(&json!({ "app_id": creds.app_id, "app_secret": creds.app_secret }))
        .send()
        .await
        .context("feishu tenant_access_token")?;
    let text = resp.text().await.unwrap_or_default();
    let v: Value = serde_json::from_str(&text).context("parse feishu tenant_access_token")?;
    let code = v.get("code").and_then(|c| c.as_i64()).unwrap_or(-1);
    if code != 0 {
        let msg = v.get("msg").and_then(|m| m.as_str()).unwrap_or("");
        return Err(anyhow!(
            "feishu tenant_access_token failed (code {code}): {msg}"
        ));
    }
    let token = v
        .get("tenant_access_token")
        .and_then(|t| t.as_str())
        .ok_or_else(|| anyhow!("feishu tenant_access_token returned no token"))?
        .to_string();
    let expire = v.get("expire").and_then(|e| e.as_i64()).unwrap_or(7200);
    Ok((token, expire))
}

async fn tenant_token(
    client: &reqwest::Client,
    creds: &AppCreds,
    cache: &Arc<Mutex<Option<TokenCache>>>,
) -> Result<String> {
    {
        let guard = cache.lock().await;
        if let Some(c) = guard.as_ref().and_then(|c| c.fresh()) {
            return Ok(c.to_string());
        }
    }
    let (token, expire) = fetch_tenant_token(client, creds).await?;
    let lifetime = Duration::from_secs(expire.max(TOKEN_REFRESH_MARGIN_SECS + 60) as u64)
        - Duration::from_secs(TOKEN_REFRESH_MARGIN_SECS as u64);
    *cache.lock().await = Some(TokenCache {
        token: token.clone(),
        expires_at: Instant::now() + lifetime,
    });
    Ok(token)
}

async fn api_send(
    client: &reqwest::Client,
    creds: &AppCreds,
    cache: &Arc<Mutex<Option<TokenCache>>>,
    receive_id: &str,
    receive_id_type: &str,
    text: &str,
) -> Result<()> {
    let token = tenant_token(client, creds, cache).await?;
    let url = format!("{API_BASE}/open-apis/im/v1/messages?receive_id_type={receive_id_type}");
    let content = serde_json::to_string(&json!({ "text": text }))?;
    let resp = client
        .post(url)
        .bearer_auth(token)
        .json(&json!({
            "receive_id": receive_id,
            "msg_type": "text",
            "content": content,
        }))
        .send()
        .await
        .context("feishu sendMessage")?;
    let body = resp.text().await.unwrap_or_default();
    let v: Value =
        serde_json::from_str(&body).unwrap_or(json!({ "code": -1, "msg": body.clone() }));
    let code = v.get("code").and_then(|c| c.as_i64()).unwrap_or(-1);
    if code != 0 {
        let msg = v.get("msg").and_then(|m| m.as_str()).unwrap_or("");
        return Err(anyhow!("feishu sendMessage failed (code {code}): {msg}"));
    }
    Ok(())
}

/// Fixed element id of the markdown body inside the streaming card.
const CARD_ELEMENT_ID: &str = "morphz_md";
/// Minimum characters revealed per streaming refresh.
const STREAM_CHUNK_CHARS: usize = 120;
/// Interval between two content refreshes; CardKit allows 50/s per app.
const STREAM_REFRESH_MS: u64 = 300;
/// Shown on the card posted the moment an inbound message is accepted.
const CARD_PLACEHOLDER: &str = "正在处理…";
/// Replaces the placeholder when Morphz intentionally stays silent.
const CARD_NO_REPLY: &str = "（本轮无需回复）";
/// A placeholder card older than this is abandoned rather than reused, so a
/// reply never streams into a stale bubble far up the chat.
const CARD_PENDING_TTL: Duration = Duration::from_secs(600);

/// Placeholder card already posted for one principal, awaiting its reply.
struct PendingCard {
    card_id: String,
    created_at: Instant,
}

type PendingCards = Arc<Mutex<HashMap<String, PendingCard>>>;

/// In-place progress card per background Thread: (card_id, next refresh sequence).
type ProgressCards = Arc<Mutex<HashMap<String, (String, i64)>>>;

/// Cumulative prefixes of `text`, each at least STREAM_CHUNK_CHARS longer than
/// the previous one and cut on a line boundary when one is nearby. CardKit
/// expects the accumulated full text on every refresh, not a delta, so the last
/// element always equals `text`.
fn streaming_chunks(text: &str) -> Vec<String> {
    let chars: Vec<char> = text.chars().collect();
    if chars.len() <= STREAM_CHUNK_CHARS {
        return vec![text.to_string()];
    }
    let mut out = Vec::new();
    let mut cut = 0usize;
    while cut < chars.len() {
        let mut next = (cut + STREAM_CHUNK_CHARS).min(chars.len());
        if next < chars.len() {
            if let Some(pos) = chars[cut..next].iter().rposition(|c| *c == '\n') {
                if pos + 1 > STREAM_CHUNK_CHARS / 3 {
                    next = cut + pos + 1;
                }
            }
        }
        cut = next;
        out.push(chars[..cut].iter().collect());
    }
    out
}

fn card_payload(text: &str) -> Value {
    json!({
        "schema": "2.0",
        "config": {
            "streaming_mode": true,
            "update_multi": true,
        },
        "body": {
            "elements": [{
                "tag": "markdown",
                "element_id": CARD_ELEMENT_ID,
                "content": text,
            }]
        }
    })
}

fn card_create_body(text: &str) -> Result<Value> {
    Ok(json!({
        "type": "card_json",
        "data": serde_json::to_string(&card_payload(text))?,
    }))
}

fn card_message_content(card_id: &str) -> Result<String> {
    Ok(serde_json::to_string(
        &json!({ "type": "card", "data": { "card_id": card_id } }),
    )?)
}

fn element_content_body(content: &str, sequence: i64) -> Value {
    json!({ "content": content, "sequence": sequence })
}

fn card_settings_body(sequence: i64) -> Result<Value> {
    Ok(json!({
        "settings": serde_json::to_string(&json!({ "config": { "streaming_mode": false } }))?,
        "sequence": sequence,
    }))
}

async fn open_api_call(
    client: &reqwest::Client,
    token: &str,
    method: reqwest::Method,
    path: &str,
    body: &Value,
    what: &str,
) -> Result<Value> {
    let resp = client
        .request(method, format!("{API_BASE}{path}"))
        .bearer_auth(token)
        .json(body)
        .send()
        .await
        .with_context(|| format!("feishu {what}"))?;
    let text = resp.text().await.unwrap_or_default();
    let v: Value =
        serde_json::from_str(&text).unwrap_or(json!({ "code": -1, "msg": text.clone() }));
    let code = v.get("code").and_then(|c| c.as_i64()).unwrap_or(-1);
    if code != 0 {
        let msg = v.get("msg").and_then(|m| m.as_str()).unwrap_or("");
        return Err(anyhow!("feishu {what} failed (code {code}): {msg}"));
    }
    Ok(v)
}

/// Refresh steps for one card: cumulative content plus its strictly increasing
/// `sequence`. Sequence 1 belongs to the card creation, so refreshes start at 2.
/// A freshly created card already shows the first chunk; a reused placeholder
/// card must be refreshed from the first chunk on.
fn streaming_plan(text: &str, reused: bool) -> Vec<(String, i64)> {
    streaming_chunks(text)
        .into_iter()
        .skip(if reused { 0 } else { 1 })
        .enumerate()
        .map(|(i, chunk)| (chunk, i as i64 + 2))
        .collect()
}

/// Create a card entity carrying `text` and post it as an `interactive`
/// message, returning the card id for later refreshes.
async fn create_card(
    client: &reqwest::Client,
    token: &str,
    receive_id: &str,
    receive_id_type: &str,
    text: &str,
) -> Result<String> {
    let created = open_api_call(
        client,
        token,
        reqwest::Method::POST,
        "/open-apis/cardkit/v1/cards",
        &card_create_body(text)?,
        "cardkit create",
    )
    .await?;
    let card_id = created
        .pointer("/data/card_id")
        .and_then(|v| v.as_str())
        .ok_or_else(|| anyhow!("feishu cardkit create returned no card_id"))?
        .to_string();

    open_api_call(
        client,
        token,
        reqwest::Method::POST,
        &format!("/open-apis/im/v1/messages?receive_id_type={receive_id_type}"),
        &json!({
            "receive_id": receive_id,
            "msg_type": "interactive",
            "content": card_message_content(&card_id)?,
        }),
        "sendCardMessage",
    )
    .await?;
    Ok(card_id)
}

/// Deliver one reply as a CardKit streaming card. When `pending_card` carries
/// the placeholder posted at inbound time, the reply streams into that same
/// bubble; otherwise a new card is created with the first chunk. Any failure
/// before the full text is on the card returns Err so the caller can fall back
/// to the plain-text endpoint; a failed close only warns because the card
/// already carries the complete reply.
async fn deliver_streaming_card(
    client: &reqwest::Client,
    creds: &AppCreds,
    cache: &Arc<Mutex<Option<TokenCache>>>,
    receive_id: &str,
    receive_id_type: &str,
    text: &str,
    pending_card: Option<String>,
) -> Result<()> {
    let token = tenant_token(client, creds, cache).await?;
    let reused = pending_card.is_some();
    let card_id = match pending_card {
        Some(id) => id,
        None => {
            let chunks = streaming_chunks(text);
            let first = chunks.first().map(|s| s.as_str()).unwrap_or(text);
            create_card(client, &token, receive_id, receive_id_type, first).await?
        }
    };

    let content_path =
        format!("/open-apis/cardkit/v1/cards/{card_id}/elements/{CARD_ELEMENT_ID}/content");
    let mut sequence = 1i64;
    for (chunk, seq) in streaming_plan(text, reused) {
        tokio::time::sleep(Duration::from_millis(STREAM_REFRESH_MS)).await;
        open_api_call(
            client,
            &token,
            reqwest::Method::PUT,
            &content_path,
            &element_content_body(&chunk, seq),
            "cardkit content update",
        )
        .await?;
        sequence = seq;
    }

    sequence += 1;
    if let Err(e) = open_api_call(
        client,
        &token,
        reqwest::Method::PATCH,
        &format!("/open-apis/cardkit/v1/cards/{card_id}/settings"),
        &card_settings_body(sequence)?,
        "cardkit close stream",
    )
    .await
    {
        warn!("feishu card {card_id} delivered but closing streaming mode failed: {e}");
    }
    Ok(())
}

/// Create or refresh one CardKit card per background Thread. The card stays in
/// streaming mode so every progress event rewrites the same bubble; the terminal
/// update closes streaming. Sequence numbers must strictly increase per card, so
/// the map tracks the next one (creation consumed sequence 1).
async fn update_progress_card(
    client: &reqwest::Client,
    creds: &AppCreds,
    cache: &Arc<Mutex<Option<TokenCache>>>,
    receive_id: &str,
    receive_id_type: &str,
    text: &str,
    terminal: bool,
    cards: &ProgressCards,
    key: &str,
) -> Result<()> {
    let existing = cards.lock().await.get(key).cloned();
    let token = tenant_token(client, creds, cache).await?;
    let (card_id, sequence) = match existing {
        Some((id, seq)) => (id, seq),
        None => (
            create_card(client, &token, receive_id, receive_id_type, text).await?,
            2,
        ),
    };
    if sequence > 2 {
        open_api_call(
            client,
            &token,
            reqwest::Method::PUT,
            &format!("/open-apis/cardkit/v1/cards/{card_id}/elements/{CARD_ELEMENT_ID}/content"),
            &element_content_body(text, sequence),
            "cardkit progress update",
        )
        .await?;
    }
    if terminal {
        if let Err(e) = open_api_call(
            client,
            &token,
            reqwest::Method::PATCH,
            &format!("/open-apis/cardkit/v1/cards/{card_id}/settings"),
            &card_settings_body(sequence + 1)?,
            "cardkit close progress stream",
        )
        .await
        {
            warn!("feishu progress card {card_id} close failed: {e}");
        }
        cards.lock().await.remove(key);
    } else {
        cards
            .lock()
            .await
            .insert(key.to_string(), (card_id, sequence + 1));
    }
    Ok(())
}

/// Post the placeholder card the moment an inbound message is accepted, so the
/// user sees the agent is working long before the reply text exists. A live
/// placeholder for the same principal is reused instead of stacking bubbles.
/// Failure is non-fatal: delivery then creates its own card as before.
async fn start_thinking_card(
    client: &reqwest::Client,
    creds: &AppCreds,
    cache: &Arc<Mutex<Option<TokenCache>>>,
    pending_cards: &PendingCards,
    msg: &InboundMessage,
) {
    if let Some(card) = pending_cards.lock().await.get(&msg.principal) {
        if card.created_at.elapsed() < CARD_PENDING_TTL {
            return;
        }
    }
    let token = match tenant_token(client, creds, cache).await {
        Ok(t) => t,
        Err(e) => {
            warn!("feishu thinking card token failed: {e}");
            return;
        }
    };
    match create_card(
        client,
        &token,
        &msg.receive_id,
        &msg.receive_id_type,
        CARD_PLACEHOLDER,
    )
    .await
    {
        Ok(card_id) => {
            pending_cards.lock().await.insert(
                msg.principal.clone(),
                PendingCard {
                    card_id,
                    created_at: Instant::now(),
                },
            );
        }
        Err(e) => warn!("feishu thinking card failed for {}: {e}", msg.principal),
    }
}

struct WsEndpointConfig {
    url: String,
    service_id: i32,
    ping_interval_ms: u64,
}

/// Endpoint discovery per lark official SDK:
/// `POST {domain}/callback/ws/endpoint` with JSON body `{AppID, AppSecret}`
/// (capitalized), no bearer token. Response `data.URL` carries the wss://
/// connect URL with device_id/service_id query params; `data.ClientConfig`
/// carries PingInterval/ReconnectCount/ReconnectInterval/ReconnectNonce (secs).
async fn create_ws_endpoint(
    client: &reqwest::Client,
    creds: &AppCreds,
) -> Result<WsEndpointConfig> {
    let url = format!("{API_BASE}/callback/ws/endpoint");
    let resp = client
        .post(url)
        .header("locale", "zh")
        .json(&json!({ "AppID": creds.app_id, "AppSecret": creds.app_secret }))
        .timeout(Duration::from_secs(15))
        .send()
        .await
        .context("feishu callback ws endpoint")?;
    let text = resp.text().await.unwrap_or_default();
    let v: Value = serde_json::from_str(&text).context("parse feishu callback ws endpoint")?;
    let code = v.get("code").and_then(|c| c.as_i64()).unwrap_or(-1);
    if code != 0 {
        let msg = v.get("msg").and_then(|m| m.as_str()).unwrap_or("");
        return Err(anyhow!(
            "feishu callback ws endpoint failed (code {code}): {msg}"
        ));
    }
    let data = v
        .get("data")
        .ok_or_else(|| anyhow!("feishu ws endpoint: no data"))?;
    let ws_url = data
        .get("URL")
        .and_then(|u| u.as_str())
        .ok_or_else(|| anyhow!("feishu ws endpoint returned no URL"))?
        .to_string();
    let service_id = reqwest::Url::parse(&ws_url)
        .ok()
        .and_then(|u| {
            u.query_pairs()
                .find(|(k, _)| k == "service_id")
                .and_then(|(_, v)| v.parse::<i32>().ok())
        })
        .unwrap_or(0);
    let cc = data.get("ClientConfig").cloned().unwrap_or(json!({}));
    let secs =
        |k: &str, default: u64| -> u64 { cc.get(k).and_then(|v| v.as_u64()).unwrap_or(default) };
    Ok(WsEndpointConfig {
        url: ws_url,
        service_id,
        ping_interval_ms: secs("PingInterval", 30) * 1000,
    })
}

// pbbp2 protobuf frame (matches lark official SDK).
#[derive(Clone, PartialEq, prost::Message)]
pub struct Header {
    #[prost(string, tag = "1")]
    pub key: String,
    #[prost(string, tag = "2")]
    pub value: String,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct Frame {
    #[prost(uint64, tag = "1")]
    pub seq_id: u64,
    #[prost(uint64, tag = "2")]
    pub log_id: u64,
    #[prost(int32, tag = "3")]
    pub service: i32,
    #[prost(int32, tag = "4")]
    pub method: i32,
    #[prost(message, repeated, tag = "5")]
    pub headers: Vec<Header>,
    #[prost(string, tag = "6")]
    pub payload_encoding: String,
    #[prost(string, tag = "7")]
    pub payload_type: String,
    #[prost(bytes, tag = "8")]
    pub payload: Vec<u8>,
    #[prost(string, tag = "9")]
    pub log_id_new: String,
}

const FRAME_TYPE_CONTROL: i32 = 0;
const FRAME_TYPE_DATA: i32 = 1;
const HEADER_TYPE: &str = "type";
const HEADER_MESSAGE_ID: &str = "message_id";
const HEADER_SUM: &str = "sum";
const HEADER_SEQ: &str = "seq";
const HEADER_BIZ_RT: &str = "biz_rt";
const MSG_TYPE_EVENT: &str = "event";
const MSG_TYPE_PING: &str = "ping";
const MSG_TYPE_PONG: &str = "pong";

/// Interactive login: QR scan (Feishu provisions the bot app and returns
/// app_id/app_secret). Creds are validated against the tenant_access_token
/// endpoint before being persisted keyed by app_id. A second login of the same
/// app overwrites that slot; a different app adds another file.
pub async fn login() -> Result<()> {
    let creds = match env_creds() {
        Some(c) => c,
        None => qr_login().await?,
    };
    let client = http_client(Duration::from_secs(15))?;
    let (token, _) = fetch_tenant_token(&client, &creds).await?;
    println!(
        "Feishu credentials verified (tenant token …{}).",
        tail(&token, 4)
    );

    let path = crate::paths::feishu_cred_path_for(&creds.app_id);
    write_creds_file(&path, &creds)?;
    let removed = crate::paths::replace_feishu_creds_for_app(&path, &creds.app_id);
    for p in &removed {
        info!("replaced stale Feishu credential file {}", p.display());
    }
    println!("Saved Feishu credentials to {}", path.display());
    Ok(())
}

fn tail(s: &str, n: usize) -> String {
    s.chars()
        .rev()
        .take(n)
        .collect::<String>()
        .chars()
        .rev()
        .collect()
}

/// Connect one Feishu credential file to Morphz until cancelled.
pub async fn run_account(
    cred_path: PathBuf,
    url: String,
    token: String,
    timeout: u64,
) -> Result<()> {
    let creds = load_file_creds(&cred_path)?;
    run_with_creds(creds, url, token, timeout).await
}

/// Connect the Feishu app and bridge it to Morphz until cancelled.
pub async fn run(url: String, token: String, timeout: u64) -> Result<()> {
    let creds = load_credentials()?;
    run_with_creds(creds, url, token, timeout).await
}

async fn run_with_creds(creds: AppCreds, url: String, token: String, timeout: u64) -> Result<()> {
    let account_id = creds.app_id.clone();
    let bridge = Backend::for_account(&url, &token, timeout, &account_id, CHANNEL)?;
    let routes: Arc<Mutex<HashMap<String, (String, String)>>> =
        Arc::new(Mutex::new(HashMap::new()));
    let client = http_client(Duration::from_secs(60))?;
    let token_cache: Arc<Mutex<Option<TokenCache>>> = Arc::new(Mutex::new(None));
    let pending_cards: PendingCards = Arc::new(Mutex::new(HashMap::new()));
    let progress_cards: ProgressCards = Arc::new(Mutex::new(HashMap::new()));

    let deliver_bridge = bridge.clone();
    let deliver_routes = Arc::clone(&routes);
    let deliver_client = client.clone();
    let deliver_creds = creds.clone();
    let deliver_cache = Arc::clone(&token_cache);
    let deliver_account = account_id.clone();
    let deliver_pending = Arc::clone(&pending_cards);
    let deliver_progress = Arc::clone(&progress_cards);
    tokio::spawn(async move {
        loop {
            match deliver_bridge.poll_deliveries().await {
                Ok(deliveries) => {
                    for delivery in deliveries {
                        let (user_id, session_id, sequence) = delivery.ack_target();
                        if deliver_to_feishu(
                            &deliver_client,
                            &deliver_creds,
                            &deliver_cache,
                            &deliver_account,
                            &deliver_routes,
                            &deliver_pending,
                            &deliver_progress,
                            delivery,
                        )
                        .await
                        {
                            if let Err(e) = deliver_bridge
                                .ack_delivered(&user_id, &session_id, sequence)
                                .await
                            {
                                warn!("failed to persist delivery ack for seq {sequence}: {e}");
                            }
                        } else {
                            if let Err(e) = deliver_bridge
                                .retry_delivery(&user_id, &session_id, sequence)
                                .await
                            {
                                warn!("failed to persist delivery retry for seq {sequence}: {e}");
                            }
                        }
                    }
                }
                Err(e) => warn!("feishu poll_deliveries error: {e}"),
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    });

    loop {
        match ws_once(
            &client,
            &creds,
            &token_cache,
            &bridge,
            &routes,
            &pending_cards,
        )
        .await
        {
            Ok(()) => info!("feishu long connection ended; recreating"),
            Err(e) => {
                error!("feishu long connection error: {e}");
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
        }
    }
}

/// One long-connection session per lark official WS SDK:
/// - Connect to `data.URL` from endpoint discovery.
/// - Wire format is binary protobuf `pbbp2.Frame` (prost), not JSON text.
/// - Client pings every PingInterval: control frame with header type=ping and
///   service=service_id from the connect URL.
/// - Server control pong payload (JSON) may refresh the client config.
/// - Data frames carry headers message_id/sum/seq for chunk reassembly;
///   payload is the JSON event envelope. Each consumed event is acked by
///   echoing the frame with a `{"code":200}` payload.
async fn ws_once(
    client: &reqwest::Client,
    creds: &AppCreds,
    token_cache: &Arc<Mutex<Option<TokenCache>>>,
    bridge: &Backend,
    routes: &Arc<Mutex<HashMap<String, (String, String)>>>,
    pending_cards: &PendingCards,
) -> Result<()> {
    use prost::Message as _;
    use tokio_tungstenite::tungstenite::Message;

    let cfg = create_ws_endpoint(client, creds).await?;
    info!("feishu long connection endpoint acquired");
    let (mut ws, _) = tokio_tungstenite::connect_async(&cfg.url)
        .await
        .context("feishu ws connect")?;
    let max_age = tokio::time::sleep(Duration::from_secs(WS_MAX_AGE_SECS));
    tokio::pin!(max_age);
    let mut ping_interval_ms = cfg.ping_interval_ms.max(1000);
    let mut ping_tick = tokio::time::interval(Duration::from_millis(ping_interval_ms));
    // message_id -> per-chunk payloads awaiting reassembly
    let mut pending: HashMap<String, Vec<Option<Vec<u8>>>> = HashMap::new();

    loop {
        tokio::select! {
            _ = &mut max_age => {
                info!("feishu long connection renewal due; recreating");
                return Ok(());
            }
            _ = ping_tick.tick() => {
                let ping = Frame {
                    service: cfg.service_id,
                    method: FRAME_TYPE_CONTROL,
                    headers: vec![Header {
                        key: HEADER_TYPE.to_string(),
                        value: MSG_TYPE_PING.to_string(),
                    }],
                    ..Default::default()
                };
                if ws.send(Message::Binary(ping.encode_to_vec())).await.is_err() {
                    return Err(anyhow!("feishu ws ping send failed"));
                }
            }
            frame = ws.next() => {
                let Some(frame) = frame else {
                    return Err(anyhow!("feishu ws stream closed"));
                };
                let frame = frame.context("feishu ws frame")?;
                if frame.is_ping() {
                    ws.send(Message::Pong(frame.into_data())).await.ok();
                    continue;
                }
                let Message::Binary(data) = frame else {
                    continue;
                };
                let frame = match Frame::decode(&data[..]) {
                    Ok(f) => f,
                    Err(e) => {
                        warn!("feishu ws frame decode failed: {e}");
                        continue;
                    }
                };
                let header = |k: &str| {
                    frame
                        .headers
                        .iter()
                        .find(|h| h.key == k)
                        .map(|h| h.value.clone())
                };
                match frame.method {
                    FRAME_TYPE_CONTROL => {
                        // Server pong refreshes the client config.
                        if header(HEADER_TYPE).as_deref() == Some(MSG_TYPE_PONG)
                            && !frame.payload.is_empty()
                        {
                            if let Ok(v) = serde_json::from_slice::<Value>(&frame.payload) {
                                if let Some(secs) = v.get("PingInterval").and_then(|p| p.as_u64()) {
                                    let ms = (secs * 1000).max(1000);
                                    if ms != ping_interval_ms {
                                        ping_interval_ms = ms;
                                        ping_tick = tokio::time::interval(Duration::from_millis(ms));
                                    }
                                }
                            }
                        }
                    }
                    FRAME_TYPE_DATA => {
                        if header(HEADER_TYPE).as_deref() != Some(MSG_TYPE_EVENT) {
                            continue;
                        }
                        let Some(message_id) = header(HEADER_MESSAGE_ID) else {
                            continue;
                        };
                        let sum = header(HEADER_SUM)
                            .and_then(|s| s.parse::<usize>().ok())
                            .unwrap_or(1);
                        let seq = header(HEADER_SEQ)
                            .and_then(|s| s.parse::<usize>().ok())
                            .unwrap_or(0);
                        let complete = if sum <= 1 {
                            Some(frame.payload.clone())
                        } else {
                            let chunks = pending
                                .entry(message_id.clone())
                                .or_insert_with(|| vec![None; sum]);
                            if seq < chunks.len() {
                                chunks[seq] = Some(frame.payload.clone());
                            }
                            if chunks.iter().all(|c| c.is_some()) {
                                let chunks = pending.remove(&message_id).unwrap_or_default();
                                let mut merged = Vec::new();
                                for c in chunks.into_iter().flatten() {
                                    merged.extend_from_slice(&c);
                                }
                                Some(merged)
                            } else {
                                None
                            }
                        };
                        let Some(payload) = complete else { continue };
                        let event: Value = match serde_json::from_slice(&payload) {
                            Ok(v) => v,
                            Err(e) => {
                                warn!("feishu ws event payload parse failed: {e}");
                                continue;
                            }
                        };
                        // Ack the frame before doing any work.
                        let mut ack_headers = frame.headers.clone();
                        ack_headers.push(Header {
                            key: HEADER_BIZ_RT.to_string(),
                            value: "0".to_string(),
                        });
                        let ack = Frame {
                            headers: ack_headers,
                            payload: br#"{"code":200}"#.to_vec(),
                            ..frame
                        };
                        ws.send(Message::Binary(ack.encode_to_vec())).await.ok();

                        let Some(msg) = InboundMessage::from_event(&event) else {
                            continue;
                        };
                        println!("\n[feishu] {}: {}", msg.principal, msg.text);
                        {
                            let mut map = routes.lock().await;
                            map.insert(
                                msg.principal.clone(),
                                (msg.receive_id.clone(), msg.receive_id_type.clone()),
                            );
                        }
                        start_thinking_card(client, creds, token_cache, pending_cards, &msg).await;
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
                                let _ = api_send(
                                    client,
                                    creds,
                                    token_cache,
                                    &msg.receive_id,
                                    &msg.receive_id_type,
                                    &format!("消息提交失败：{e}"),
                                )
                                .await;
                            }
                        }
                    }
                    _ => {}
                }
            }
        }
    }
}

async fn deliver_to_feishu(
    client: &reqwest::Client,
    creds: &AppCreds,
    token_cache: &Arc<Mutex<Option<TokenCache>>>,
    account_id: &str,
    routes: &Arc<Mutex<HashMap<String, (String, String)>>>,
    pending_cards: &PendingCards,
    progress_cards: &ProgressCards,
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
            .or_else(|| route_from_principal(&user_id))
    };
    let Some((receive_id, receive_id_type)) = route else {
        warn!("feishu no receive_id for {user_id}; dropping delivery");
        return false;
    };

    let pending_card = pending_cards
        .lock()
        .await
        .remove(&user_id)
        .filter(|c| c.created_at.elapsed() < CARD_PENDING_TTL)
        .map(|c| c.card_id);

    match delivery {
        BridgeDelivery::Reply {
            user_id,
            text,
            attachments,
            ..
        } => {
            let outbound = format_feishu_outbound(text, &attachments);
            if outbound.is_empty() {
                return true;
            }
            if let Err(e) = deliver_streaming_card(
                client,
                creds,
                token_cache,
                &receive_id,
                &receive_id_type,
                &outbound,
                pending_card,
            )
            .await
            {
                warn!(
                    "feishu card delivery failed for account {account_id} user {user_id}: {e}; falling back to plain text"
                );
            } else {
                println!(
                    "[feishu-delivered] account={account_id} user={user_id} mode=card text={outbound}"
                );
                return true;
            }
            match api_send(
                client,
                creds,
                token_cache,
                &receive_id,
                &receive_id_type,
                &outbound,
            )
            .await
            {
                Ok(()) => {
                    println!(
                        "[feishu-delivered] account={account_id} user={user_id} mode=text text={outbound}"
                    );
                    true
                }
                Err(e) => {
                    error!("feishu send error for account {account_id} user {user_id}: {e}");
                    false
                }
            }
        }
        BridgeDelivery::NoReply { user_id, .. } => {
            info!("Morphz intentionally produced no reply for {user_id}");
            if let Some(card_id) = pending_card {
                if let Err(e) = deliver_streaming_card(
                    client,
                    creds,
                    token_cache,
                    &receive_id,
                    &receive_id_type,
                    CARD_NO_REPLY,
                    Some(card_id),
                )
                .await
                {
                    warn!("feishu no-reply card close failed for {user_id}: {e}");
                }
            }
            true
        }
        BridgeDelivery::RuntimeError { user_id, error, .. } => {
            error!("Morphz runtime error for {user_id}: {error}");
            let text = format!("Runtime 处理消息时发生错误：{error}");
            if let Some(card_id) = pending_card {
                if deliver_streaming_card(
                    client,
                    creds,
                    token_cache,
                    &receive_id,
                    &receive_id_type,
                    &text,
                    Some(card_id),
                )
                .await
                .is_ok()
                {
                    return true;
                }
            }
            api_send(
                client,
                creds,
                token_cache,
                &receive_id,
                &receive_id_type,
                &text,
            )
            .await
            .is_ok()
        }
        BridgeDelivery::Progress {
            user_id,
            text,
            thread_id,
            session_id,
            terminal,
            ..
        } => {
            let key = thread_id.unwrap_or(session_id);
            match update_progress_card(
                client,
                creds,
                token_cache,
                &receive_id,
                &receive_id_type,
                &text,
                terminal,
                progress_cards,
                &key,
            )
            .await
            {
                Ok(()) => true,
                Err(e) => {
                    warn!(
                        "feishu progress card failed for account {account_id} user {user_id}: {e}; falling back to plain text"
                    );
                    api_send(
                        client,
                        creds,
                        token_cache,
                        &receive_id,
                        &receive_id_type,
                        &text,
                    )
                    .await
                    .is_ok()
                }
            }
        }
    }
}

fn format_feishu_outbound(mut text: String, attachments: &[String]) -> String {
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
        "（附件已生成，当前飞书通道仅投递文本：{}）",
        names.join(", ")
    ));
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    fn p2p_event() -> Value {
        json!({
            "v": "1.0",
            "header": { "event_type": "im.message.receive_v1" },
            "event": {
                "sender": {
                    "sender_type": "user",
                    "sender_id": { "open_id": "ou_123", "user_id": "u1" }
                },
                "message": {
                    "message_id": "om_1",
                    "chat_id": "oc_1",
                    "chat_type": "p2p",
                    "message_type": "text",
                    "content": "{\"text\":\"hi\"}"
                }
            }
        })
    }

    fn group_event() -> Value {
        json!({
            "header": { "event_type": "im.message.receive_v1" },
            "event": {
                "sender": {
                    "sender_type": "user",
                    "sender_id": { "open_id": "ou_123" }
                },
                "message": {
                    "message_id": "om_2",
                    "chat_id": "oc_900",
                    "chat_type": "group",
                    "message_type": "text",
                    "content": "{\"text\":\"hi group\"}"
                }
            }
        })
    }

    #[test]
    fn principal_p2p_and_group() {
        let p2p = InboundMessage::from_event(&p2p_event()).unwrap();
        assert_eq!(p2p.principal, "ou_123@im.feishu");
        assert_eq!(p2p.receive_id, "ou_123");
        assert_eq!(p2p.receive_id_type, "open_id");
        assert_eq!(p2p.text, "hi");

        let group = InboundMessage::from_event(&group_event()).unwrap();
        assert_eq!(group.principal, "oc_900@im.feishu.group");
        assert_eq!(group.receive_id, "oc_900");
        assert_eq!(group.receive_id_type, "chat_id");
        assert_eq!(group.text, "hi group");
    }

    #[test]
    fn skips_bot_self_and_non_text() {
        let mut bot = p2p_event();
        bot["event"]["sender"]["sender_type"] = json!("app");
        assert!(InboundMessage::from_event(&bot).is_none());

        let mut image = p2p_event();
        image["event"]["message"]["message_type"] = json!("image");
        assert!(InboundMessage::from_event(&image).is_none());

        let mut other = p2p_event();
        other["header"]["event_type"] = json!("im.chat.updated_v1");
        assert!(InboundMessage::from_event(&other).is_none());
    }

    #[test]
    fn skips_empty_text() {
        let mut empty = p2p_event();
        empty["event"]["message"]["content"] = json!("{\"text\":\"  \"}");
        assert!(InboundMessage::from_event(&empty).is_none());
    }

    #[test]
    fn route_from_principal_roundtrip() {
        assert_eq!(
            route_from_principal("ou_123@im.feishu"),
            Some(("ou_123".to_string(), "open_id".to_string()))
        );
        assert_eq!(
            route_from_principal("oc_900@im.feishu.group"),
            Some(("oc_900".to_string(), "chat_id".to_string()))
        );
        assert_eq!(route_from_principal("plain"), None);
    }

    #[test]
    fn writes_and_reloads_morphlink_feishu_creds() {
        let dir = std::env::temp_dir().join(format!(
            "morphlink-feishu-cred-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("credentials_cli_1.json");
        let creds = AppCreds {
            app_id: "cli_1".into(),
            app_secret: "secret".into(),
        };
        write_creds_file(&path, &creds).unwrap();
        let loaded = load_file_creds(&path).unwrap();
        assert_eq!(loaded.app_id, "cli_1");
        assert_eq!(loaded.app_secret, "secret");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn rejects_empty_file_creds() {
        let dir = std::env::temp_dir().join(format!(
            "morphlink-feishu-empty-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("credentials.json");
        std::fs::write(&path, r#"{"app_id":"","app_secret":""}"#).unwrap();
        assert!(load_file_creds(&path).is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn long_markdown() -> String {
        (0..40)
            .map(|i| format!("- 第 {i} 行，这是一段足够长的 **markdown** 正文内容"))
            .collect::<Vec<_>>()
            .join("\n")
    }

    #[test]
    fn short_text_is_a_single_chunk() {
        assert_eq!(
            streaming_chunks("hello **world**"),
            vec!["hello **world**".to_string()]
        );
    }

    #[test]
    fn streaming_chunks_are_cumulative_and_complete() {
        let text = long_markdown();
        let chunks = streaming_chunks(&text);
        assert!(chunks.len() > 1);
        assert_eq!(chunks.last().unwrap(), &text);
        for pair in chunks.windows(2) {
            assert!(pair[1].starts_with(pair[0].as_str()));
            assert!(pair[1].chars().count() > pair[0].chars().count());
        }
    }

    #[test]
    fn card_payload_enables_streaming_markdown() {
        let card = card_payload("# title");
        assert_eq!(card["config"]["streaming_mode"], json!(true));
        assert_eq!(card["config"]["update_multi"], json!(true));
        let el = &card["body"]["elements"][0];
        assert_eq!(el["tag"], json!("markdown"));
        assert_eq!(el["element_id"], json!(CARD_ELEMENT_ID));
        assert_eq!(el["content"], json!("# title"));

        let create = card_create_body("# title").unwrap();
        assert_eq!(create["type"], json!("card_json"));
        let embedded: Value = serde_json::from_str(create["data"].as_str().unwrap()).unwrap();
        assert_eq!(embedded, card);
    }

    #[test]
    fn placeholder_card_carries_thinking_text() {
        let card = card_payload(CARD_PLACEHOLDER);
        assert_eq!(
            card["body"]["elements"][0]["content"],
            json!(CARD_PLACEHOLDER)
        );
        assert_eq!(card["config"]["streaming_mode"], json!(true));
    }

    #[test]
    fn reused_card_streams_from_the_first_chunk() {
        let text = long_markdown();
        let fresh = streaming_plan(&text, false);
        let reused = streaming_plan(&text, true);
        assert_eq!(reused.len(), fresh.len() + 1);
        assert_eq!(fresh[0].1, 2);
        assert_eq!(reused[0].1, 2);
        assert_eq!(reused.last().unwrap().0, text);
        assert_eq!(fresh.last().unwrap().0, text);
        assert!(reused.windows(2).all(|w| w[1].1 > w[0].1));
    }

    #[test]
    fn short_reply_still_replaces_the_placeholder() {
        assert_eq!(streaming_plan("hi", true), vec![("hi".to_string(), 2)]);
        assert!(streaming_plan("hi", false).is_empty());
    }

    #[test]
    fn card_message_content_carries_card_id() {
        let content: Value =
            serde_json::from_str(&card_message_content("ctp_x1").unwrap()).unwrap();
        assert_eq!(content["type"], json!("card"));
        assert_eq!(content["data"]["card_id"], json!("ctp_x1"));
    }

    #[test]
    fn element_updates_use_strictly_increasing_sequence() {
        let text = long_markdown();
        let chunks = streaming_chunks(&text);
        let mut sequence = 1i64;
        let mut seen = Vec::new();
        for chunk in chunks.iter().skip(1) {
            sequence += 1;
            let body = element_content_body(chunk, sequence);
            assert_eq!(body["content"], json!(chunk));
            seen.push(body["sequence"].as_i64().unwrap());
        }
        assert!(!seen.is_empty());
        assert_eq!(seen.first().copied(), Some(2));

        sequence += 1;
        let settings = card_settings_body(sequence).unwrap();
        seen.push(settings["sequence"].as_i64().unwrap());
        assert!(seen.windows(2).all(|w| w[1] > w[0]));
        let embedded: Value = serde_json::from_str(settings["settings"].as_str().unwrap()).unwrap();
        assert_eq!(embedded["config"]["streaming_mode"], json!(false));
    }
}
