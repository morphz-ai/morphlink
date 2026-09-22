//! DingTalk channel adapter.
//!
//! Ingress uses the Stream mode long connection (`POST
//! /v1.0/gateway/connections/open` to obtain `{endpoint, ticket}`, then a
//! WebSocket to `{endpoint}?ticket={ticket}`). Frames are JSON text and are
//! dispatched by `headers.topic`; bot messages arrive on
//! `/v1.0/im/bot/messages/get`.
//!
//! Send prefers the `sessionWebhook` carried by the inbound callback and falls
//! back to the robot REST API (`/v1.0/robot/oToMessages/batchSend` for private
//! chats, `/v1.0/robot/groupMessages/send` for group chats) with an access
//! token from `/v1.0/oauth2/accessToken`. DingTalk has no native typing API.
//! An inbound message posts an AI Card in INPUTING with empty content so
//! DingTalk can show its native bouncing typing indicator; the reply later
//! streams into that same card before FINISHED. Do not write placeholder
//! text into the card. Card API failure is non-fatal and delivery falls
//! back to markdown.
//!
//! Credentials:
//!   1. `DINGTALK_CLIENT_ID` + `DINGTALK_CLIENT_SECRET` (AppKey/AppSecret)
//!   2. `~/.morphlink/dingtalk/credentials_{client_id}.json`
//!
//! `login` scans a QR code by default: the `/app/registration/{init,begin,poll}`
//! device flow makes DingTalk provision the app and hand back AppKey/AppSecret.
//! Pasting them manually is only the fallback.
//!
//! Principal IDs stay on this channel:
//!   `{senderStaffId}@im.dingtalk`             (private chat)
//!   `{openConversationId}@im.dingtalk.group`  (group chat)

use anyhow::{anyhow, Context, Result};
use futures_util::{SinkExt, StreamExt};
use qrcode::{render::unicode, QrCode};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::io::{self, Write};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};
use tokio::sync::Mutex;
use tracing::{error, info, warn};

use crate::backend::Backend;
use crate::morphz_bridge::{BridgeDelivery, MessageAttachment};

const CHANNEL: &str = "dingtalk";
const PRINCIPAL_SUFFIX: &str = "@im.dingtalk";
const GROUP_PRINCIPAL_SUFFIX: &str = "@im.dingtalk.group";
const API_BASE: &str = "https://api.dingtalk.com";
const OPEN_CONNECTION_URL: &str = "https://api.dingtalk.com/v1.0/gateway/connections/open";
/// Callback topic carrying messages the robot received.
const BOT_MESSAGE_TOPIC: &str = "/v1.0/im/bot/messages/get";
const TOPIC_PING: &str = "ping";
const TOPIC_DISCONNECT: &str = "disconnect";
/// Refresh the access token 5 minutes before its declared expiry.
const TOKEN_REFRESH_MARGIN_SECS: i64 = 300;
/// Route kinds; also the discriminator restored from a principal.
const ROUTE_USER: &str = "userId";
const ROUTE_CONVERSATION: &str = "openConversationId";
const RECONNECT_MAX_BACKOFF_SECS: u64 = 60;
/// QR onboarding endpoints (DingTalk app registration; same protocol the
/// `@dingtalk-real-ai/dingtalk-connector` installer uses).
const REGISTRATION_BASE_URL: &str = "https://oapi.dingtalk.com";
const REGISTRATION_SOURCE: &str = "DING_DWS_CLAW";
const QR_DEFAULT_EXPIRES_SECS: u64 = 7200;
const QR_DEFAULT_INTERVAL_SECS: u64 = 3;
/// Transient poll failures are tolerated for this long before giving up.
const QR_POLL_RETRY_WINDOW_SECS: u64 = 120;
/// Official OpenClaw / `@dingtalk-real-ai/dingtalk-connector` AI Card template.
const AI_CARD_TEMPLATE_ID: &str = "02fcf2f4-5e02-4a85-b672-46d1f715543e.schema";
/// Written only when Morphz intentionally stays silent; INPUTING cards stay
/// empty so DingTalk can render its native bouncing typing indicator.
const CARD_NO_REPLY: &str = "（本轮无需回复）";
/// A placeholder card older than this is abandoned rather than reused.
const CARD_PENDING_TTL: Duration = Duration::from_secs(600);
const CARD_STATUS_INPUTING: &str = "2";
const CARD_STATUS_FINISHED: &str = "3";

#[derive(Clone)]
struct AppCreds {
    client_id: String,
    client_secret: String,
}

#[derive(Serialize, Deserialize, Clone)]
struct FileCreds {
    client_id: String,
    client_secret: String,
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

/// Where a reply goes. `webhook` is the short-lived `sessionWebhook` from the
/// inbound callback; when it is absent or expired the robot REST API is used.
#[derive(Clone)]
struct Route {
    target: String,
    kind: String,
    webhook: Option<String>,
}

/// Placeholder AI Card already posted for one principal, awaiting its reply.
struct PendingCard {
    card_instance_id: String,
    created_at: Instant,
}

type PendingCards = Arc<Mutex<HashMap<String, PendingCard>>>;

struct InboundMessage {
    principal: String,
    route: Route,
    text: String,
}

impl InboundMessage {
    /// Parse the `data` payload of a `/v1.0/im/bot/messages/get` callback.
    fn from_callback(data: &Value) -> Option<Self> {
        if data.get("msgtype").and_then(|m| m.as_str()) != Some("text") {
            return None;
        }
        let sender = data
            .get("senderStaffId")
            .and_then(|s| s.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| {
                data.get("senderId")
                    .and_then(|s| s.as_str())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            })?
            .to_string();
        // The robot's own messages echo back with its own user id.
        if data.get("chatbotUserId").and_then(|c| c.as_str()) == Some(sender.as_str()) {
            return None;
        }
        let text = data
            .pointer("/text/content")
            .and_then(|t| t.as_str())
            .unwrap_or_default()
            .trim()
            .to_string();
        if text.is_empty() {
            return None;
        }
        let webhook = data
            .get("sessionWebhook")
            .and_then(|w| w.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| s.to_string());
        let conversation_type = data
            .get("conversationType")
            .map(|t| match t.as_str() {
                Some(s) => s.to_string(),
                None => t.to_string(),
            })
            .unwrap_or_default();

        let (principal, route) = if conversation_type == "2" {
            let conversation = data
                .get("openConversationId")
                .or_else(|| data.get("conversationId"))
                .and_then(|c| c.as_str())?
                .to_string();
            (
                format!("{conversation}{GROUP_PRINCIPAL_SUFFIX}"),
                Route {
                    target: conversation,
                    kind: ROUTE_CONVERSATION.to_string(),
                    webhook,
                },
            )
        } else {
            (
                format!("{sender}{PRINCIPAL_SUFFIX}"),
                Route {
                    target: sender,
                    kind: ROUTE_USER.to_string(),
                    webhook,
                },
            )
        };
        Some(Self {
            principal,
            route,
            text,
        })
    }
}

fn route_from_principal(principal: &str) -> Option<(String, String)> {
    if let Some(id) = principal.strip_suffix(GROUP_PRINCIPAL_SUFFIX) {
        Some((id.to_string(), ROUTE_CONVERSATION.to_string()))
    } else {
        principal
            .strip_suffix(PRINCIPAL_SUFFIX)
            .map(|id| (id.to_string(), ROUTE_USER.to_string()))
    }
}

fn env_creds() -> Option<AppCreds> {
    let client_id = std::env::var("DINGTALK_CLIENT_ID")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())?;
    let client_secret = std::env::var("DINGTALK_CLIENT_SECRET")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())?;
    Some(AppCreds {
        client_id,
        client_secret,
    })
}

/// True when a DingTalk app can be started without prompting.
pub fn is_configured() -> bool {
    has_env_creds() || !list_accounts().is_empty()
}

pub fn has_env_creds() -> bool {
    env_creds().is_some()
}

pub fn env_client_id() -> Option<String> {
    env_creds().map(|c| c.client_id)
}

/// MorphLink DingTalk credential files (one per client_id).
pub fn list_accounts() -> Vec<PathBuf> {
    crate::paths::list_dingtalk_accounts()
}

/// Read client_id from a credential file (best-effort).
pub fn read_client_id(path: &PathBuf) -> Option<String> {
    crate::paths::peek_dingtalk_client_id(path)
}

/// Short status line that never includes the app secret.
pub fn status_line() -> String {
    if has_env_creds() {
        "dingtalk: using DINGTALK_CLIENT_ID/DINGTALK_CLIENT_SECRET from environment".to_string()
    } else {
        "dingtalk: no accounts. Run `morphlink login --channel dingtalk` to add one.".to_string()
    }
}

fn write_creds_file(path: &PathBuf, creds: &AppCreds) -> Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).with_context(|| format!("create {}", parent.display()))?;
    }
    let file = FileCreds {
        client_id: creds.client_id.clone(),
        client_secret: creds.client_secret.clone(),
    };
    let data = serde_json::to_string_pretty(&file)?;
    std::fs::write(path, data).with_context(|| format!("write {}", path.display()))?;
    Ok(())
}

fn load_file_creds(path: &PathBuf) -> Result<AppCreds> {
    let data = std::fs::read_to_string(path).with_context(|| format!("read {}", path.display()))?;
    let parsed: FileCreds =
        serde_json::from_str(&data).with_context(|| format!("parse {}", path.display()))?;
    if parsed.client_id.trim().is_empty() || parsed.client_secret.trim().is_empty() {
        return Err(anyhow!(
            "empty client_id/client_secret in {}",
            path.display()
        ));
    }
    Ok(AppCreds {
        client_id: parsed.client_id,
        client_secret: parsed.client_secret,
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
        "no DingTalk credentials. Run `morphlink login --channel dingtalk` or set DINGTALK_CLIENT_ID/DINGTALK_CLIENT_SECRET."
    ))
}

fn http_client(timeout: Duration) -> Result<reqwest::Client> {
    reqwest::Client::builder()
        .timeout(timeout)
        .build()
        .context("build dingtalk http client")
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

fn registration_base_url() -> String {
    std::env::var("DINGTALK_REGISTRATION_BASE_URL")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| REGISTRATION_BASE_URL.to_string())
}

fn registration_source() -> String {
    std::env::var("DINGTALK_REGISTRATION_SOURCE")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| REGISTRATION_SOURCE.to_string())
}

/// Same inverted Unicode half-block QR as WeChat/WeCom/Feishu login.
fn print_terminal_qr(auth_url: &str) {
    match QrCode::new(auth_url) {
        Ok(code) => {
            let image = code
                .render::<unicode::Dense1x2>()
                .dark_color(unicode::Dense1x2::Light)
                .light_color(unicode::Dense1x2::Dark)
                .build();
            eprintln!("\n{image}\n");
            eprintln!("Scan the QR code above with DingTalk.\n");
        }
        Err(_) => {
            eprintln!("[dingtalk] Scan: {auth_url}");
        }
    }
}

fn registration_init_body(source: &str) -> Value {
    json!({ "source": source })
}

fn registration_begin_body(nonce: &str) -> Value {
    json!({ "nonce": nonce })
}

fn registration_poll_body(device_code: &str) -> Value {
    json!({ "device_code": device_code })
}

fn registration_ok(v: &Value, action: &str) -> Result<()> {
    let errcode = v.get("errcode").and_then(|c| c.as_i64());
    if errcode == Some(0) {
        return Ok(());
    }
    let errmsg = v
        .get("errmsg")
        .and_then(|m| m.as_str())
        .unwrap_or("unknown error");
    let code = errcode
        .map(|c| c.to_string())
        .unwrap_or_else(|| "N/A".to_string());
    Err(anyhow!(
        "dingtalk registration {action} failed: {errmsg} (errcode={code})"
    ))
}

fn parse_registration_init(v: &Value) -> Result<String> {
    registration_ok(v, "init")?;
    let nonce = v
        .get("nonce")
        .and_then(|n| n.as_str())
        .unwrap_or_default()
        .trim()
        .to_string();
    if nonce.is_empty() {
        return Err(anyhow!("dingtalk registration init returned no nonce"));
    }
    Ok(nonce)
}

struct RegistrationBegin {
    device_code: String,
    verification_uri: String,
    expires_in_secs: u64,
    interval_secs: u64,
}

fn parse_registration_begin(v: &Value) -> Result<RegistrationBegin> {
    registration_ok(v, "begin")?;
    let device_code = v
        .get("device_code")
        .and_then(|d| d.as_str())
        .unwrap_or_default()
        .trim()
        .to_string();
    if device_code.is_empty() {
        return Err(anyhow!(
            "dingtalk registration begin returned no device_code"
        ));
    }
    let verification_uri = v
        .get("verification_uri_complete")
        .and_then(|u| u.as_str())
        .unwrap_or_default()
        .trim()
        .to_string();
    if verification_uri.is_empty() {
        return Err(anyhow!(
            "dingtalk registration begin returned no verification_uri_complete"
        ));
    }
    Ok(RegistrationBegin {
        device_code,
        verification_uri,
        expires_in_secs: v
            .get("expires_in")
            .and_then(|e| e.as_u64())
            .filter(|s| *s > 0)
            .unwrap_or(QR_DEFAULT_EXPIRES_SECS),
        interval_secs: v
            .get("interval")
            .and_then(|i| i.as_u64())
            .filter(|s| *s > 0)
            .unwrap_or(QR_DEFAULT_INTERVAL_SECS),
    })
}

enum PollOutcome {
    Waiting,
    Success(AppCreds),
    Failed(String),
    Expired,
    Unknown(String),
}

fn parse_registration_poll(v: &Value) -> Result<PollOutcome> {
    registration_ok(v, "poll")?;
    let status = v
        .get("status")
        .and_then(|s| s.as_str())
        .unwrap_or_default()
        .trim()
        .to_ascii_uppercase();
    match status.as_str() {
        "WAITING" => Ok(PollOutcome::Waiting),
        "SUCCESS" => {
            let client_id = v
                .get("client_id")
                .and_then(|c| c.as_str())
                .unwrap_or_default()
                .trim()
                .to_string();
            let client_secret = v
                .get("client_secret")
                .and_then(|c| c.as_str())
                .unwrap_or_default()
                .trim()
                .to_string();
            if client_id.is_empty() || client_secret.is_empty() {
                return Err(anyhow!(
                    "dingtalk authorization succeeded but credentials are missing"
                ));
            }
            Ok(PollOutcome::Success(AppCreds {
                client_id,
                client_secret,
            }))
        }
        "FAIL" => Ok(PollOutcome::Failed(
            v.get("fail_reason")
                .and_then(|r| r.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("authorization failed")
                .to_string(),
        )),
        "EXPIRED" => Ok(PollOutcome::Expired),
        other => Ok(PollOutcome::Unknown(other.to_string())),
    }
}

/// A transient poll problem is retried until this window closes.
fn retry_window_open(first_error_at: Instant, now: Instant) -> bool {
    now.duration_since(first_error_at) < Duration::from_secs(QR_POLL_RETRY_WINDOW_SECS)
}

async fn registration_post(client: &reqwest::Client, url: &str, body: Value) -> Result<Value> {
    let resp = client
        .post(url)
        .json(&body)
        .send()
        .await
        .context("dingtalk app registration")?;
    let text = resp.text().await.unwrap_or_default();
    serde_json::from_str(&text).with_context(|| format!("parse dingtalk registration: {text}"))
}

/// Create a DingTalk app by QR scan: DingTalk provisions the app for you and
/// returns AppKey/AppSecret. No developer-console step needed.
async fn qr_login() -> Result<AppCreds> {
    let client = http_client(Duration::from_secs(20))?;
    let base = registration_base_url();
    let init = registration_post(
        &client,
        &format!("{base}/app/registration/init"),
        registration_init_body(&registration_source()),
    )
    .await?;
    let nonce = parse_registration_init(&init)?;
    let begin = registration_post(
        &client,
        &format!("{base}/app/registration/begin"),
        registration_begin_body(&nonce),
    )
    .await?;
    let begin = parse_registration_begin(&begin)?;
    println!("Scan with DingTalk to create your bot (请使用钉钉扫码，自动创建应用):");
    println!("{}\n", begin.verification_uri);
    print_terminal_qr(&begin.verification_uri);

    let poll_url = format!("{base}/app/registration/poll");
    let deadline = Instant::now() + Duration::from_secs(begin.expires_in_secs);
    let mut retry_start: Option<Instant> = None;
    while Instant::now() < deadline {
        tokio::time::sleep(Duration::from_secs(begin.interval_secs)).await;
        let polled = match registration_post(
            &client,
            &poll_url,
            registration_poll_body(&begin.device_code),
        )
        .await
        .and_then(|v| parse_registration_poll(&v))
        {
            Ok(p) => p,
            Err(e) => {
                let started = *retry_start.get_or_insert_with(Instant::now);
                if retry_window_open(started, Instant::now()) {
                    warn!("dingtalk QR poll failed ({e}); retrying");
                    continue;
                }
                return Err(e);
            }
        };
        let terminal = match polled {
            PollOutcome::Waiting => {
                retry_start = None;
                continue;
            }
            PollOutcome::Success(creds) => {
                println!(
                    "DingTalk app created (client_id …{}).",
                    tail(&creds.client_id, 4)
                );
                return Ok(creds);
            }
            PollOutcome::Failed(reason) => anyhow!("dingtalk QR authorization failed: {reason}"),
            PollOutcome::Expired => anyhow!("dingtalk QR session expired; run login again"),
            PollOutcome::Unknown(status) => {
                anyhow!("dingtalk QR poll returned unknown status {status}")
            }
        };
        let started = *retry_start.get_or_insert_with(Instant::now);
        if retry_window_open(started, Instant::now()) {
            warn!("dingtalk QR poll: {terminal}; retrying");
            continue;
        }
        return Err(terminal);
    }
    Err(anyhow!("dingtalk QR login timed out; run login again"))
}

/// Manual fallback used when QR provisioning is unavailable.
fn read_creds_from_stdin() -> Result<AppCreds> {
    println!("改用手动方式，需要先在钉钉开放平台创建应用：");
    println!("  1. 打开钉钉开放平台 open-dev.dingtalk.com，创建一个「企业内部应用」");
    println!("  2. 在应用里开启「机器人」能力，并把消息接收模式设置为「Stream 模式」");
    println!("  3. 在「凭证与基础信息」里复制 AppKey(Client ID) 和 AppSecret(Client Secret)");
    print!("Paste DingTalk AppKey (Client ID): ");
    io::stdout().flush().ok();
    let mut client_id = String::new();
    io::stdin().read_line(&mut client_id)?;
    let client_id = client_id.trim().to_string();
    if client_id.is_empty() {
        return Err(anyhow!("empty AppKey"));
    }
    print!("Paste DingTalk AppSecret (Client Secret): ");
    io::stdout().flush().ok();
    let mut client_secret = String::new();
    io::stdin().read_line(&mut client_secret)?;
    let client_secret = client_secret.trim().to_string();
    if client_secret.is_empty() {
        return Err(anyhow!("empty AppSecret"));
    }
    Ok(AppCreds {
        client_id,
        client_secret,
    })
}

/// Interactive login: QR scan (DingTalk provisions the app and returns
/// AppKey/AppSecret), falling back to pasting them manually. Creds are always
/// validated against `/v1.0/oauth2/accessToken` before being persisted keyed by
/// client_id, including after a QR login. A second login of the same app
/// overwrites that slot; a different app adds another file.
pub async fn login() -> Result<()> {
    let creds = match env_creds() {
        Some(c) => c,
        None => match qr_login().await {
            Ok(c) => c,
            Err(e) => {
                warn!("dingtalk QR login unavailable ({e}); falling back to manual credentials");
                println!("扫码创建应用失败：{e}");
                read_creds_from_stdin()?
            }
        },
    };
    let client = http_client(Duration::from_secs(20))?;
    let (token, _) = fetch_access_token(&client, &creds).await?;
    println!(
        "DingTalk credentials verified (access token …{}).",
        tail(&token, 4)
    );

    let path = crate::paths::dingtalk_cred_path_for(&creds.client_id);
    write_creds_file(&path, &creds)?;
    let removed = crate::paths::replace_dingtalk_creds_for_app(&path, &creds.client_id);
    for p in &removed {
        info!("replaced stale DingTalk credential file {}", p.display());
    }
    println!("Saved DingTalk credentials to {}", path.display());
    Ok(())
}

async fn fetch_access_token(client: &reqwest::Client, creds: &AppCreds) -> Result<(String, i64)> {
    let url = format!("{API_BASE}/v1.0/oauth2/accessToken");
    let resp = client
        .post(url)
        .json(&json!({ "appKey": creds.client_id, "appSecret": creds.client_secret }))
        .send()
        .await
        .context("dingtalk oauth2/accessToken")?;
    let status = resp.status();
    let text = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        return Err(anyhow!(
            "dingtalk accessToken failed (HTTP {status}): {text}"
        ));
    }
    let v: Value = serde_json::from_str(&text).context("parse dingtalk accessToken")?;
    let token = v
        .get("accessToken")
        .and_then(|t| t.as_str())
        .ok_or_else(|| anyhow!("dingtalk accessToken returned no token: {text}"))?
        .to_string();
    let expire = v.get("expireIn").and_then(|e| e.as_i64()).unwrap_or(7200);
    Ok((token, expire))
}

async fn access_token(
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
    let (token, expire) = fetch_access_token(client, creds).await?;
    let lifetime = Duration::from_secs(expire.max(TOKEN_REFRESH_MARGIN_SECS + 60) as u64)
        - Duration::from_secs(TOKEN_REFRESH_MARGIN_SECS as u64);
    *cache.lock().await = Some(TokenCache {
        token: token.clone(),
        expires_at: Instant::now() + lifetime,
    });
    Ok(token)
}

/// Reply through the callback's `sessionWebhook` when possible; the webhook has
/// a short lifetime, so any failure falls back to the robot REST API.
async fn send_text(
    client: &reqwest::Client,
    creds: &AppCreds,
    cache: &Arc<Mutex<Option<TokenCache>>>,
    route: &Route,
    text: &str,
) -> Result<()> {
    if let Some(webhook) = route.webhook.as_deref() {
        match webhook_send(client, webhook, text).await {
            Ok(()) => return Ok(()),
            Err(e) => warn!("dingtalk sessionWebhook failed ({e}); falling back to robot API"),
        }
    }
    api_send(client, creds, cache, route, text).await
}

async fn webhook_send(client: &reqwest::Client, webhook: &str, text: &str) -> Result<()> {
    let resp = client
        .post(webhook)
        .json(&json!({
            "msgtype": "markdown",
            "markdown": { "title": "Morphz", "text": text },
        }))
        .send()
        .await
        .context("dingtalk sessionWebhook send")?;
    let status = resp.status();
    let body = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        return Err(anyhow!(
            "dingtalk sessionWebhook failed (HTTP {status}): {body}"
        ));
    }
    let errcode = serde_json::from_str::<Value>(&body)
        .ok()
        .and_then(|v| v.get("errcode").and_then(|c| c.as_i64()))
        .unwrap_or(0);
    if errcode != 0 {
        return Err(anyhow!(
            "dingtalk sessionWebhook failed (errcode {errcode}): {body}"
        ));
    }
    Ok(())
}

async fn api_send(
    client: &reqwest::Client,
    creds: &AppCreds,
    cache: &Arc<Mutex<Option<TokenCache>>>,
    route: &Route,
    text: &str,
) -> Result<()> {
    let token = access_token(client, creds, cache).await?;
    let msg_param = serde_json::to_string(&json!({ "title": "Morphz", "text": text }))?;
    let (url, body) = if route.kind == ROUTE_CONVERSATION {
        (
            format!("{API_BASE}/v1.0/robot/groupMessages/send"),
            json!({
                "robotCode": creds.client_id,
                "openConversationId": route.target,
                "msgKey": "sampleMarkdown",
                "msgParam": msg_param,
            }),
        )
    } else {
        (
            format!("{API_BASE}/v1.0/robot/oToMessages/batchSend"),
            json!({
                "robotCode": creds.client_id,
                "userIds": [route.target],
                "msgKey": "sampleMarkdown",
                "msgParam": msg_param,
            }),
        )
    };
    let resp = client
        .post(url)
        .header("x-acs-dingtalk-access-token", token)
        .json(&body)
        .send()
        .await
        .context("dingtalk robot send")?;
    let status = resp.status();
    let text = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        return Err(anyhow!("dingtalk send failed (HTTP {status}): {text}"));
    }
    Ok(())
}

fn new_out_track_id() -> String {
    let now = SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    format!("card_{}_{:08x}", now.as_millis(), now.subsec_nanos())
}

fn card_param_map(flow_status: &str, content: &str) -> Value {
    json!({
        "flowStatus": flow_status,
        "msgContent": content,
        "staticMsgContent": "",
        "sys_full_json_obj": serde_json::to_string(&json!({ "order": ["msgContent"] }))
            .unwrap_or_else(|_| "{}".into()),
        "config": serde_json::to_string(&json!({ "autoLayout": true }))
            .unwrap_or_else(|_| "{}".into()),
    })
}

fn card_create_body(out_track_id: &str) -> Value {
    json!({
        "cardTemplateId": AI_CARD_TEMPLATE_ID,
        "outTrackId": out_track_id,
        "cardData": {
            "cardParamMap": {
                "config": serde_json::to_string(&json!({ "autoLayout": true }))
                    .unwrap_or_else(|_| "{}".into()),
            }
        },
        "callbackType": "STREAM",
        "imGroupOpenSpaceModel": { "supportForward": true },
        "imRobotOpenSpaceModel": { "supportForward": true },
    })
}

fn card_deliver_body(out_track_id: &str, route: &Route, robot_code: &str) -> Value {
    if route.kind == ROUTE_CONVERSATION {
        json!({
            "outTrackId": out_track_id,
            "userIdType": 1,
            "openSpaceId": format!("dtv1.card//IM_GROUP.{}", route.target),
            "imGroupOpenDeliverModel": { "robotCode": robot_code },
        })
    } else {
        json!({
            "outTrackId": out_track_id,
            "userIdType": 1,
            "openSpaceId": format!("dtv1.card//IM_ROBOT.{}", route.target),
            "imRobotOpenDeliverModel": {
                "spaceType": "IM_ROBOT",
                "robotCode": robot_code,
                "extension": { "dynamicSummary": "true" },
            },
        })
    }
}

fn card_api_failed(v: &Value) -> bool {
    match v.get("code") {
        Some(Value::String(s)) => {
            let s = s.trim();
            !s.is_empty() && s != "0" && !s.eq_ignore_ascii_case("ok")
        }
        Some(Value::Number(n)) => n.as_i64().unwrap_or(0) != 0,
        _ => false,
    }
}

async fn card_api(
    client: &reqwest::Client,
    token: &str,
    method: reqwest::Method,
    path: &str,
    body: &Value,
    what: &str,
) -> Result<Value> {
    let resp = client
        .request(method, format!("{API_BASE}{path}"))
        .header("x-acs-dingtalk-access-token", token)
        .json(body)
        .send()
        .await
        .with_context(|| format!("dingtalk {what}"))?;
    let status = resp.status();
    let text = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        return Err(anyhow!("dingtalk {what} failed (HTTP {status}): {text}"));
    }
    let v: Value = serde_json::from_str(&text).unwrap_or_else(|_| json!({ "raw": text }));
    if card_api_failed(&v) {
        return Err(anyhow!("dingtalk {what} failed: {text}"));
    }
    Ok(v)
}

async fn create_and_deliver_card(
    client: &reqwest::Client,
    creds: &AppCreds,
    cache: &Arc<Mutex<Option<TokenCache>>>,
    route: &Route,
) -> Result<String> {
    let token = access_token(client, creds, cache).await?;
    let out_track_id = new_out_track_id();
    card_api(
        client,
        &token,
        reqwest::Method::POST,
        "/v1.0/card/instances",
        &card_create_body(&out_track_id),
        "card create",
    )
    .await?;
    card_api(
        client,
        &token,
        reqwest::Method::POST,
        "/v1.0/card/instances/deliver",
        &card_deliver_body(&out_track_id, route, &creds.client_id),
        "card deliver",
    )
    .await?;
    Ok(out_track_id)
}

async fn put_card_status(
    client: &reqwest::Client,
    creds: &AppCreds,
    cache: &Arc<Mutex<Option<TokenCache>>>,
    out_track_id: &str,
    flow_status: &str,
    content: &str,
) -> Result<()> {
    let token = access_token(client, creds, cache).await?;
    let mut body = json!({
        "outTrackId": out_track_id,
        "cardData": { "cardParamMap": card_param_map(flow_status, content) },
    });
    if flow_status == CARD_STATUS_FINISHED {
        body["cardUpdateOptions"] = json!({ "updateCardDataByKey": true });
    }
    card_api(
        client,
        &token,
        reqwest::Method::PUT,
        "/v1.0/card/instances",
        &body,
        "card status",
    )
    .await?;
    Ok(())
}

async fn stream_card_content(
    client: &reqwest::Client,
    creds: &AppCreds,
    cache: &Arc<Mutex<Option<TokenCache>>>,
    out_track_id: &str,
    content: &str,
    finished: bool,
) -> Result<()> {
    let token = access_token(client, creds, cache).await?;
    let stream_content = if finished {
        content.to_string()
    } else {
        content.trim_end_matches('\n').to_string()
    };
    let now = SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    let body = json!({
        "outTrackId": out_track_id,
        "guid": format!("{}_{:08x}", now.as_millis(), now.subsec_nanos()),
        "key": "msgContent",
        "content": stream_content,
        "isFull": true,
        "isFinalize": finished,
        "isError": false,
    });
    card_api(
        client,
        &token,
        reqwest::Method::PUT,
        "/v1.0/card/streaming",
        &body,
        "card streaming",
    )
    .await?;
    Ok(())
}

/// Post an INPUTING AI Card the moment an inbound message is accepted.
/// Leave the body empty: DingTalk then shows its native bouncing typing
/// indicator. A live card for the same principal is reused instead of
/// stacking cards. Failure is non-fatal: delivery then creates its own card
/// or falls back to markdown.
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
    match create_and_deliver_card(client, creds, cache, &msg.route).await {
        Ok(card_id) => {
            if let Err(e) =
                put_card_status(client, creds, cache, &card_id, CARD_STATUS_INPUTING, "").await
            {
                println!(
                    "[dingtalk] thinking card INPUTING failed for {}: {e}",
                    msg.principal
                );
                warn!(
                    "dingtalk thinking card INPUTING failed for {}: {e}",
                    msg.principal
                );
            } else {
                println!("[dingtalk] thinking card {card_id} for {}", msg.principal);
            }
            pending_cards.lock().await.insert(
                msg.principal.clone(),
                PendingCard {
                    card_instance_id: card_id,
                    created_at: Instant::now(),
                },
            );
        }
        Err(e) => {
            println!("[dingtalk] thinking card failed for {}: {e}", msg.principal);
            warn!("dingtalk thinking card failed for {}: {e}", msg.principal);
        }
    }
}

/// Deliver one reply as an AI Card. When `pending_card` carries the placeholder
/// posted at inbound time, the reply streams into that same bubble; otherwise a
/// new card is created. Stream failure returns Err so the caller can fall back
/// to markdown; a failed FINISHED update only warns because the card already
/// carries the complete reply.
async fn deliver_ai_card(
    client: &reqwest::Client,
    creds: &AppCreds,
    cache: &Arc<Mutex<Option<TokenCache>>>,
    route: &Route,
    text: &str,
    pending_card: Option<String>,
) -> Result<()> {
    let card_id = match pending_card {
        Some(id) => id,
        None => create_and_deliver_card(client, creds, cache, route).await?,
    };
    stream_card_content(client, creds, cache, &card_id, text, true).await?;
    if let Err(e) =
        put_card_status(client, creds, cache, &card_id, CARD_STATUS_FINISHED, text).await
    {
        warn!("dingtalk card {card_id} delivered but FINISHED update failed: {e}");
    }
    Ok(())
}

/// In-place progress card per background Thread: thread/session key → outTrackId.
type ProgressCards = Arc<Mutex<HashMap<String, String>>>;

/// Create or update one AI Card per background Thread; the terminal update marks
/// the card FINISHED.
async fn update_progress_card(
    client: &reqwest::Client,
    creds: &AppCreds,
    cache: &Arc<Mutex<Option<TokenCache>>>,
    route: &Route,
    text: &str,
    terminal: bool,
    cards: &ProgressCards,
    key: &str,
) -> Result<()> {
    let existing = cards.lock().await.get(key).cloned();
    let card_id = match existing {
        Some(id) => id,
        None => create_and_deliver_card(client, creds, cache, route).await?,
    };
    stream_card_content(client, creds, cache, &card_id, text, terminal).await?;
    if terminal {
        if let Err(e) =
            put_card_status(client, creds, cache, &card_id, CARD_STATUS_FINISHED, text).await
        {
            warn!("dingtalk progress card {card_id} FINISHED update failed: {e}");
        }
        cards.lock().await.remove(key);
    } else {
        cards.lock().await.insert(key.to_string(), card_id);
    }
    Ok(())
}

struct StreamConnection {
    endpoint: String,
    ticket: String,
}

impl StreamConnection {
    fn ws_url(&self) -> String {
        format!("{}?ticket={}", self.endpoint, self.ticket)
    }
}

/// Stream mode handshake: exchange the app credentials for a one-shot
/// `{endpoint, ticket}` pair used to open the WebSocket.
async fn open_connection(client: &reqwest::Client, creds: &AppCreds) -> Result<StreamConnection> {
    let resp = client
        .post(OPEN_CONNECTION_URL)
        .json(&json!({
            "clientId": creds.client_id,
            "clientSecret": creds.client_secret,
            "subscriptions": [
                { "type": "EVENT", "topic": "*" },
                { "type": "CALLBACK", "topic": BOT_MESSAGE_TOPIC },
            ],
            "ua": concat!("morphlink/", env!("CARGO_PKG_VERSION")),
            "localIp": "127.0.0.1",
        }))
        .timeout(Duration::from_secs(15))
        .send()
        .await
        .context("dingtalk gateway connections/open")?;
    let status = resp.status();
    let text = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        return Err(anyhow!(
            "dingtalk gateway open failed (HTTP {status}): {text}"
        ));
    }
    let v: Value = serde_json::from_str(&text).context("parse dingtalk gateway open")?;
    let endpoint = v
        .get("endpoint")
        .and_then(|e| e.as_str())
        .ok_or_else(|| anyhow!("dingtalk gateway open returned no endpoint: {text}"))?
        .to_string();
    let ticket = v
        .get("ticket")
        .and_then(|t| t.as_str())
        .ok_or_else(|| anyhow!("dingtalk gateway open returned no ticket: {text}"))?
        .to_string();
    Ok(StreamConnection { endpoint, ticket })
}

fn pong_frame(message_id: &str, data: &str) -> String {
    json!({
        "code": 200,
        "type": "SYSTEM",
        "headers": {
            "contentType": "application/json",
            "messageId": message_id,
            "topic": "pong",
        },
        "message": "OK",
        "data": data,
    })
    .to_string()
}

fn callback_ack_frame(message_id: &str) -> String {
    json!({
        "code": 200,
        "type": "CALLBACK",
        "headers": {
            "contentType": "application/json",
            "messageId": message_id,
        },
        "message": "OK",
        "data": json!({ "status": "OK", "message": "OK" }).to_string(),
    })
    .to_string()
}

/// Connect one DingTalk credential file to Morphz until cancelled.
pub async fn run_account(
    cred_path: PathBuf,
    url: String,
    token: String,
    timeout: u64,
) -> Result<()> {
    let creds = load_file_creds(&cred_path)?;
    run_with_creds(creds, url, token, timeout).await
}

/// Connect the DingTalk app and bridge it to Morphz until cancelled.
pub async fn run(url: String, token: String, timeout: u64) -> Result<()> {
    let creds = load_credentials()?;
    run_with_creds(creds, url, token, timeout).await
}

async fn run_with_creds(creds: AppCreds, url: String, token: String, timeout: u64) -> Result<()> {
    let account_id = creds.client_id.clone();
    let bridge = Backend::for_account(&url, &token, timeout, &account_id, CHANNEL)?;
    let routes: Arc<Mutex<HashMap<String, Route>>> = Arc::new(Mutex::new(HashMap::new()));
    let pending_cards: PendingCards = Arc::new(Mutex::new(HashMap::new()));
    let progress_cards: ProgressCards = Arc::new(Mutex::new(HashMap::new()));
    let client = http_client(Duration::from_secs(60))?;
    let token_cache: Arc<Mutex<Option<TokenCache>>> = Arc::new(Mutex::new(None));

    let deliver_bridge = bridge.clone();
    let deliver_routes = Arc::clone(&routes);
    let deliver_pending = Arc::clone(&pending_cards);
    let deliver_progress = Arc::clone(&progress_cards);
    let deliver_client = client.clone();
    let deliver_creds = creds.clone();
    let deliver_cache = Arc::clone(&token_cache);
    let deliver_account = account_id.clone();
    tokio::spawn(async move {
        loop {
            match deliver_bridge.poll_deliveries().await {
                Ok(deliveries) => {
                    for delivery in deliveries {
                        let (user_id, session_id, sequence) = delivery.ack_target();
                        if deliver_to_dingtalk(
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
                Err(e) => warn!("dingtalk poll_deliveries error: {e}"),
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    });

    let mut backoff = 1u64;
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
            Ok(()) => {
                info!("dingtalk stream connection ended; recreating");
                backoff = 1;
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            Err(e) => {
                error!("dingtalk stream connection error: {e}");
                tokio::time::sleep(Duration::from_secs(backoff)).await;
                backoff = (backoff * 2).min(RECONNECT_MAX_BACKOFF_SECS);
            }
        }
    }
}

/// One Stream mode session:
/// - Frames are JSON text with `headers.topic` selecting the handler.
/// - `ping` is answered with a `pong` SYSTEM frame carrying the same messageId.
/// - `disconnect` means the server wants the connection recreated.
/// - Bot messages are acked with a CALLBACK frame using the same messageId.
async fn ws_once(
    client: &reqwest::Client,
    creds: &AppCreds,
    token_cache: &Arc<Mutex<Option<TokenCache>>>,
    bridge: &Backend,
    routes: &Arc<Mutex<HashMap<String, Route>>>,
    pending_cards: &PendingCards,
) -> Result<()> {
    use tokio_tungstenite::tungstenite::Message;

    let conn = open_connection(client, creds).await?;
    info!("dingtalk stream endpoint acquired");
    let (mut ws, _) = tokio_tungstenite::connect_async(conn.ws_url())
        .await
        .context("dingtalk ws connect")?;

    while let Some(frame) = ws.next().await {
        let frame = frame.context("dingtalk ws frame")?;
        if frame.is_ping() {
            ws.send(Message::Pong(frame.into_data())).await.ok();
            continue;
        }
        if frame.is_close() {
            info!("dingtalk stream closed by server; recreating");
            return Ok(());
        }
        if !(frame.is_text() || frame.is_binary()) {
            continue;
        }
        let Ok(text) = frame.into_text() else {
            continue;
        };
        if text.trim().is_empty() {
            continue;
        }
        let envelope: Value = match serde_json::from_str(&text) {
            Ok(v) => v,
            Err(e) => {
                warn!("dingtalk ws frame parse failed: {e}");
                continue;
            }
        };
        let topic = envelope
            .pointer("/headers/topic")
            .and_then(|t| t.as_str())
            .unwrap_or_default()
            .to_string();
        let message_id = envelope
            .pointer("/headers/messageId")
            .and_then(|m| m.as_str())
            .unwrap_or_default()
            .to_string();
        let raw_data = envelope
            .get("data")
            .and_then(|d| d.as_str())
            .unwrap_or_default()
            .to_string();

        match topic.as_str() {
            TOPIC_PING => {
                ws.send(Message::text(pong_frame(&message_id, &raw_data)))
                    .await
                    .ok();
            }
            TOPIC_DISCONNECT => {
                info!("dingtalk server requested disconnect; recreating connection");
                return Ok(());
            }
            BOT_MESSAGE_TOPIC => {
                // Ack the callback before doing any work.
                ws.send(Message::text(callback_ack_frame(&message_id)))
                    .await
                    .ok();

                let data: Value = match serde_json::from_str(&raw_data) {
                    Ok(v) => v,
                    Err(e) => {
                        warn!("dingtalk callback payload parse failed: {e}");
                        continue;
                    }
                };
                let Some(msg) = InboundMessage::from_callback(&data) else {
                    continue;
                };
                println!("\n[dingtalk] {}: {}", msg.principal, msg.text);
                {
                    let mut map = routes.lock().await;
                    map.insert(msg.principal.clone(), msg.route.clone());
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
                        let _ = send_text(
                            client,
                            creds,
                            token_cache,
                            &msg.route,
                            &format!("消息提交失败：{e}"),
                        )
                        .await;
                    }
                }
            }
            _ => {}
        }
    }
    Ok(())
}

async fn deliver_to_dingtalk(
    client: &reqwest::Client,
    creds: &AppCreds,
    token_cache: &Arc<Mutex<Option<TokenCache>>>,
    account_id: &str,
    routes: &Arc<Mutex<HashMap<String, Route>>>,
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
        map.get(&user_id).cloned().or_else(|| {
            route_from_principal(&user_id).map(|(target, kind)| Route {
                target,
                kind,
                webhook: None,
            })
        })
    };
    let Some(route) = route else {
        warn!("dingtalk no route for {user_id}; dropping delivery");
        return false;
    };

    let pending_card = pending_cards
        .lock()
        .await
        .remove(&user_id)
        .filter(|c| c.created_at.elapsed() < CARD_PENDING_TTL)
        .map(|c| c.card_instance_id);

    match delivery {
        BridgeDelivery::Reply {
            user_id,
            text,
            attachments,
            ..
        } => {
            let outbound = format_dingtalk_outbound(text, &attachments);
            if outbound.is_empty() {
                return true;
            }
            if let Err(e) =
                deliver_ai_card(client, creds, token_cache, &route, &outbound, pending_card).await
            {
                warn!(
                    "dingtalk AI Card delivery failed for account {account_id} user {user_id}: {e}; falling back to markdown"
                );
            } else {
                println!(
                    "[dingtalk-delivered] account={account_id} user={user_id} mode=card text={outbound}"
                );
                return true;
            }
            match send_text(client, creds, token_cache, &route, &outbound).await {
                Ok(()) => {
                    println!(
                        "[dingtalk-delivered] account={account_id} user={user_id} mode=text text={outbound}"
                    );
                    true
                }
                Err(e) => {
                    error!("dingtalk send error for account {account_id} user {user_id}: {e}");
                    false
                }
            }
        }
        BridgeDelivery::NoReply { user_id, .. } => {
            info!("Morphz intentionally produced no reply for {user_id}");
            if let Some(card_id) = pending_card {
                if let Err(e) = deliver_ai_card(
                    client,
                    creds,
                    token_cache,
                    &route,
                    CARD_NO_REPLY,
                    Some(card_id),
                )
                .await
                {
                    warn!("dingtalk no-reply card close failed for {user_id}: {e}");
                }
            }
            true
        }
        BridgeDelivery::RuntimeError { user_id, error, .. } => {
            error!("Morphz runtime error for {user_id}: {error}");
            let text = format!("Runtime 处理消息时发生错误：{error}");
            if let Some(card_id) = pending_card {
                if deliver_ai_card(client, creds, token_cache, &route, &text, Some(card_id))
                    .await
                    .is_ok()
                {
                    return true;
                }
            }
            send_text(client, creds, token_cache, &route, &text)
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
                &route,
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
                        "dingtalk progress card failed for account {account_id} user {user_id}: {e}; falling back to markdown"
                    );
                    send_text(client, creds, token_cache, &route, &text)
                        .await
                        .is_ok()
                }
            }
        }
    }
}

fn format_dingtalk_outbound(mut text: String, attachments: &[String]) -> String {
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
        "（附件已生成，当前钉钉通道仅投递文本：{}）",
        names.join(", ")
    ));
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    fn p2p_callback() -> Value {
        json!({
            "conversationId": "cid_1",
            "conversationType": "1",
            "chatbotUserId": "bot_user",
            "senderStaffId": "staff_123",
            "senderNick": "Eric",
            "msgtype": "text",
            "text": { "content": "hi" },
            "sessionWebhook": "https://oapi.dingtalk.com/robot/sendBySession?session=abc"
        })
    }

    fn group_callback() -> Value {
        json!({
            "conversationId": "cid_2",
            "openConversationId": "oc_900",
            "conversationType": "2",
            "chatbotUserId": "bot_user",
            "senderStaffId": "staff_123",
            "msgtype": "text",
            "text": { "content": "hi group" }
        })
    }

    #[test]
    fn principal_p2p_and_group() {
        let p2p = InboundMessage::from_callback(&p2p_callback()).unwrap();
        assert_eq!(p2p.principal, "staff_123@im.dingtalk");
        assert_eq!(p2p.route.target, "staff_123");
        assert_eq!(p2p.route.kind, "userId");
        assert_eq!(p2p.text, "hi");
        assert!(p2p.route.webhook.is_some());

        let group = InboundMessage::from_callback(&group_callback()).unwrap();
        assert_eq!(group.principal, "oc_900@im.dingtalk.group");
        assert_eq!(group.route.target, "oc_900");
        assert_eq!(group.route.kind, "openConversationId");
        assert_eq!(group.text, "hi group");
        assert!(group.route.webhook.is_none());
    }

    #[test]
    fn skips_bot_self_and_non_text() {
        let mut own = p2p_callback();
        own["chatbotUserId"] = json!("staff_123");
        assert!(InboundMessage::from_callback(&own).is_none());

        let mut image = p2p_callback();
        image["msgtype"] = json!("picture");
        assert!(InboundMessage::from_callback(&image).is_none());

        let mut no_sender = p2p_callback();
        no_sender["senderStaffId"] = json!("");
        assert!(InboundMessage::from_callback(&no_sender).is_none());
    }

    #[test]
    fn skips_empty_text() {
        let mut empty = p2p_callback();
        empty["text"]["content"] = json!("   ");
        assert!(InboundMessage::from_callback(&empty).is_none());
    }

    #[test]
    fn card_space_ids_match_official_plugin() {
        let p2p = Route {
            target: "staff_123".into(),
            kind: ROUTE_USER.into(),
            webhook: None,
        };
        let group = Route {
            target: "oc_900".into(),
            kind: ROUTE_CONVERSATION.into(),
            webhook: None,
        };
        let p2p_body = card_deliver_body("card_1", &p2p, "ding_app");
        assert_eq!(
            p2p_body["openSpaceId"],
            json!("dtv1.card//IM_ROBOT.staff_123")
        );
        assert_eq!(
            p2p_body["imRobotOpenDeliverModel"]["robotCode"],
            json!("ding_app")
        );
        let group_body = card_deliver_body("card_1", &group, "ding_app");
        assert_eq!(
            group_body["openSpaceId"],
            json!("dtv1.card//IM_GROUP.oc_900")
        );
        assert_eq!(
            group_body["imGroupOpenDeliverModel"]["robotCode"],
            json!("ding_app")
        );
    }

    #[test]
    fn card_create_body_uses_official_template() {
        let body = card_create_body("card_1");
        assert_eq!(body["cardTemplateId"], json!(AI_CARD_TEMPLATE_ID));
        assert_eq!(body["outTrackId"], json!("card_1"));
        assert_eq!(body["callbackType"], json!("STREAM"));
    }

    #[test]
    fn card_param_map_sets_inputing_without_placeholder_text() {
        let map = card_param_map(CARD_STATUS_INPUTING, "");
        assert_eq!(map["flowStatus"], json!("2"));
        assert_eq!(map["msgContent"], json!(""));
    }

    #[test]
    fn card_api_failed_treats_ok_and_zero_as_success() {
        assert!(!card_api_failed(&json!({})));
        assert!(!card_api_failed(&json!({ "code": 0 })));
        assert!(!card_api_failed(&json!({ "code": "0" })));
        assert!(!card_api_failed(&json!({ "code": "ok" })));
        assert!(card_api_failed(&json!({ "code": "InvalidParameter" })));
        assert!(card_api_failed(&json!({ "code": 88 })));
    }

    #[test]
    fn route_from_principal_roundtrip() {
        assert_eq!(
            route_from_principal("staff_123@im.dingtalk"),
            Some(("staff_123".to_string(), "userId".to_string()))
        );
        assert_eq!(
            route_from_principal("oc_900@im.dingtalk.group"),
            Some(("oc_900".to_string(), "openConversationId".to_string()))
        );
        assert_eq!(route_from_principal("plain"), None);
    }

    #[test]
    fn writes_and_reloads_morphlink_dingtalk_creds() {
        let dir = std::env::temp_dir().join(format!(
            "morphlink-dingtalk-cred-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("credentials_ding_1.json");
        let creds = AppCreds {
            client_id: "ding_1".into(),
            client_secret: "secret".into(),
        };
        write_creds_file(&path, &creds).unwrap();
        let loaded = load_file_creds(&path).unwrap();
        assert_eq!(loaded.client_id, "ding_1");
        assert_eq!(loaded.client_secret, "secret");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn registration_request_bodies() {
        assert_eq!(
            registration_init_body("DING_DWS_CLAW"),
            json!({ "source": "DING_DWS_CLAW" })
        );
        assert_eq!(
            registration_begin_body("nonce_1"),
            json!({ "nonce": "nonce_1" })
        );
        assert_eq!(
            registration_poll_body("dev_1"),
            json!({ "device_code": "dev_1" })
        );
    }

    #[test]
    fn registration_init_requires_ok_and_nonce() {
        assert_eq!(
            parse_registration_init(&json!({ "errcode": 0, "nonce": " n1 " })).unwrap(),
            "n1"
        );
        assert!(parse_registration_init(&json!({ "errcode": 0 })).is_err());
        assert!(
            parse_registration_init(&json!({ "errcode": 40001, "errmsg": "bad source" })).is_err()
        );
    }

    #[test]
    fn registration_begin_defaults_and_required_fields() {
        let begin = parse_registration_begin(&json!({
            "errcode": 0,
            "device_code": "dev_1",
            "verification_uri_complete": "https://qr.dingtalk.com/x"
        }))
        .unwrap();
        assert_eq!(begin.device_code, "dev_1");
        assert_eq!(begin.verification_uri, "https://qr.dingtalk.com/x");
        assert_eq!(begin.expires_in_secs, QR_DEFAULT_EXPIRES_SECS);
        assert_eq!(begin.interval_secs, QR_DEFAULT_INTERVAL_SECS);

        let explicit = parse_registration_begin(&json!({
            "errcode": 0,
            "device_code": "dev_1",
            "verification_uri_complete": "https://qr.dingtalk.com/x",
            "expires_in": 60,
            "interval": 5
        }))
        .unwrap();
        assert_eq!(explicit.expires_in_secs, 60);
        assert_eq!(explicit.interval_secs, 5);

        assert!(parse_registration_begin(&json!({
            "errcode": 0,
            "verification_uri_complete": "https://qr.dingtalk.com/x"
        }))
        .is_err());
        assert!(
            parse_registration_begin(&json!({ "errcode": 0, "device_code": "dev_1" })).is_err()
        );
    }

    #[test]
    fn poll_status_mapping() {
        assert!(matches!(
            parse_registration_poll(&json!({ "errcode": 0, "status": "waiting" })).unwrap(),
            PollOutcome::Waiting
        ));
        match parse_registration_poll(&json!({
            "errcode": 0,
            "status": "SUCCESS",
            "client_id": "ding_1",
            "client_secret": "secret"
        }))
        .unwrap()
        {
            PollOutcome::Success(creds) => {
                assert_eq!(creds.client_id, "ding_1");
                assert_eq!(creds.client_secret, "secret");
            }
            _ => panic!("expected success"),
        }
        assert!(parse_registration_poll(&json!({
            "errcode": 0,
            "status": "SUCCESS",
            "client_id": "ding_1"
        }))
        .is_err());
        match parse_registration_poll(&json!({
            "errcode": 0,
            "status": "FAIL",
            "fail_reason": "denied"
        }))
        .unwrap()
        {
            PollOutcome::Failed(reason) => assert_eq!(reason, "denied"),
            _ => panic!("expected failure"),
        }
        assert!(matches!(
            parse_registration_poll(&json!({ "errcode": 0, "status": "EXPIRED" })).unwrap(),
            PollOutcome::Expired
        ));
        match parse_registration_poll(&json!({ "errcode": 0, "status": "weird" })).unwrap() {
            PollOutcome::Unknown(status) => assert_eq!(status, "WEIRD"),
            _ => panic!("expected unknown"),
        }
        assert!(parse_registration_poll(&json!({ "errcode": 88, "errmsg": "nope" })).is_err());
    }

    #[test]
    fn poll_retry_window_closes_after_two_minutes() {
        let started = Instant::now();
        assert!(retry_window_open(
            started,
            started + Duration::from_secs(QR_POLL_RETRY_WINDOW_SECS - 1)
        ));
        assert!(!retry_window_open(
            started,
            started + Duration::from_secs(QR_POLL_RETRY_WINDOW_SECS + 1)
        ));
    }

    #[test]
    fn rejects_empty_file_creds() {
        let dir = std::env::temp_dir().join(format!(
            "morphlink-dingtalk-empty-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("credentials.json");
        std::fs::write(&path, r#"{"client_id":"","client_secret":""}"#).unwrap();
        assert!(load_file_creds(&path).is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
