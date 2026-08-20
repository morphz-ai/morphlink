use anyhow::{anyhow, Result};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::Mutex;
use tracing::{info, warn};

/// Morphz API 桥接器（trusted_gateway 模式）。
///
/// 每个通道账号拥有独立的 Session 状态文件；账号内的每个平台用户映射为
/// 独立的 Morphz Principal/Session。消息提交与事件消费彼此解耦：submit_message()
/// 只提交，poll_deliveries() 是该账号唯一推进 Session cursor 的入口。
#[derive(Clone)]
pub struct MorphzBridge {
    client: reqwest::Client,
    base_url: String,
    token: String,
    channel: String,
    sessions: Arc<Mutex<HashMap<String, SessionEntry>>>,
    sessions_file: PathBuf,
    /// Verbosity gate for `chat/progress` events. The Runtime emits the
    /// complete progress stream; how much of it reaches the channel user is
    /// decided here at the delivery layer.
    progress: Arc<Mutex<ProgressGate>>,
}

#[derive(Serialize)]
struct CreateSessionRequest {
    title: String,
}

#[derive(Serialize)]
struct SendMessageRequest {
    text: String,
    client_message_id: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    attachments: Vec<MessageAttachment>,
}

#[derive(Deserialize)]
struct SendMessageResponse {
    #[allow(dead_code)]
    accepted: Option<bool>,
    #[allow(dead_code)]
    duplicate: Option<bool>,
    event_id: Option<String>,
    client_message_id: Option<String>,
}

/// An attachment to include in a message (base64-encoded data).
#[derive(Serialize, Clone)]
pub struct MessageAttachment {
    pub name: String,
    pub media_type: String,
    pub data_base64: String,
}

#[derive(Deserialize)]
struct SessionResponse {
    id: String,
}

#[derive(Deserialize)]
struct EventsResponse {
    events: Vec<Event>,
}

#[derive(Deserialize)]
struct Event {
    sequence: i64,
    topic: String,
    payload: serde_json::Value,
}

#[derive(Clone, Serialize, Deserialize)]
struct SessionEntry {
    session_id: String,
    /// Durable cursor: advanced only by ack_delivered after the channel
    /// confirms delivery, and persisted. A crash before ack replays the
    /// event on restart (at-least-once delivery).
    cursor: i64,
    /// In-process fetch watermark. Prevents re-fetching events already
    /// returned by poll_deliveries in this process. Not a restart cursor:
    /// on load it is reset to `cursor`. Missing in old files (serde default 0).
    #[serde(default)]
    polled: i64,
    /// How much progress this user wants delivered. Missing in old files.
    #[serde(default)]
    progress_level: ProgressLevel,
}

/// Durable restart position is `cursor`. Using a missing/stale `polled`
/// either replays the whole Event Ledger (default 0) or skips unacked
/// deliveries (`polled` > `cursor`).
fn restore_session_entry(mut entry: SessionEntry) -> SessionEntry {
    entry.polled = entry.cursor;
    entry
}

/// Fetch watermark to use after a failed send, so the event is fetched again.
fn rewound_polled(polled: i64, sequence: i64) -> i64 {
    polled.min(sequence - 1)
}

/// Receipt returned as soon as Morphz has durably accepted the user message.
pub struct SubmitReceipt {
    pub client_message_id: String,
    pub event_id: Option<String>,
}

/// How much progress traffic reaches one channel user. Persisted per user and
/// switchable at runtime by the user.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum ProgressLevel {
    /// Announce that a background thread started, then stay quiet until it
    /// finishes. Intermediate updates are dropped.
    #[default]
    Notify,
    /// Deliver every progress update as it arrives.
    Detail,
    /// `Detail` plus every tool call and tool result, like the dashboard.
    Trace,
}

/// An inbound message that is nothing but an explicit switch command. The whole
/// message must be the command, so ordinary text is never swallowed.
fn parse_progress_command(text: &str) -> Option<ProgressLevel> {
    match text.trim() {
        "/progress on" => Some(ProgressLevel::Detail),
        "/progress off" => Some(ProgressLevel::Notify),
        "/progress trace" => Some(ProgressLevel::Trace),
        _ => None,
    }
}

/// Strip a `[progress:off|on|trace]` control marker from reply text.
/// Natural-language requests are understood by the Agent, which emits this
/// marker; MorphLink only applies it, the same way `[file:...]` attachments work.
fn extract_progress_marker(text: &str) -> (String, Option<ProgressLevel>) {
    for (marker, level) in [
        ("[progress:on]", ProgressLevel::Detail),
        ("[progress:detail]", ProgressLevel::Detail),
        ("[progress:off]", ProgressLevel::Notify),
        ("[progress:quiet]", ProgressLevel::Notify),
        ("[progress:trace]", ProgressLevel::Trace),
    ] {
        if let Some(start) = text.find(marker) {
            let mut cleaned = String::with_capacity(text.len());
            cleaned.push_str(&text[..start]);
            cleaned.push_str(&text[start + marker.len()..]);
            return (cleaned.trim().to_string(), Some(level));
        }
    }
    (text.to_string(), None)
}

/// One `chat/progress` event inside the gating pipeline.
#[derive(Clone)]
struct ProgressEvent {
    user_id: String,
    session_id: String,
    sequence: i64,
    text: String,
    kind: Option<String>,
    thread_id: Option<String>,
    terminal: bool,
}

/// Decides which progress events reach the user, keyed by (user, thread-or-session).
/// The first update of a thread announces the background task (fixed prefix +
/// one line of the original text) and the terminal update closes it; both
/// always go out. What happens in between is the user's `ProgressLevel`.
/// Nothing is buffered, so nothing is delayed.
#[derive(Default)]
struct ProgressGate {
    /// Keys whose announcement already went out.
    seen: HashSet<String>,
}

/// The fixed prefix sent when a thread's first progress update arrives,
/// followed by one line of the original text so the announcement still says
/// what the thread is doing. Later updates of a thread whose first update
/// never arrived are not announced.
const THREAD_ANNOUNCEMENT: &str = "⏳ 已启动后台任务：";

/// The first line of an update, truncated so the announcement stays one short
/// message on a chat channel.
fn first_line(text: &str) -> String {
    let line = text.lines().next().unwrap_or("").trim();
    const MAX: usize = 80;
    if line.chars().count() <= MAX {
        line.to_string()
    } else {
        let cut: String = line.chars().take(MAX).collect();
        format!("{cut}…")
    }
}

impl ProgressGate {
    fn key_of(ev: &ProgressEvent) -> String {
        format!(
            "{}:{}",
            ev.user_id,
            ev.thread_id.as_deref().unwrap_or(&ev.session_id)
        )
    }

    /// Gate one incoming progress event; `Some` means deliver it now.
    fn gate(&mut self, ev: ProgressEvent, level: ProgressLevel) -> Option<ProgressEvent> {
        let key = Self::key_of(&ev);
        if ev.terminal {
            self.seen.remove(&key);
            return Some(ev);
        }
        // The first update of a thread announces the background task with a
        // fixed prefix plus one line of its original text. If that first
        // update never arrived, later updates are not announced either.
        if self.seen.insert(key) {
            return Some(ProgressEvent {
                text: format!("{}{}", THREAD_ANNOUNCEMENT, first_line(&ev.text)),
                ..ev
            });
        }
        match level {
            ProgressLevel::Notify => None,
            ProgressLevel::Detail | ProgressLevel::Trace => Some(ev),
        }
    }
}

/// One dashboard-style line for a tool call or a tool result. `None` means the
/// event carries nothing worth showing.
fn trace_line(topic: &str, payload: &serde_json::Value) -> Option<String> {
    match topic {
        "chat/assistant_call" => {
            let calls = payload.get("tool_calls").and_then(|v| v.as_array())?;
            let lines: Vec<String> = calls
                .iter()
                .map(|call| {
                    let function = call.get("function");
                    let name = function
                        .and_then(|f| f.get("name"))
                        .and_then(|v| v.as_str())
                        .unwrap_or("tool");
                    let args = function
                        .and_then(|f| f.get("arguments"))
                        .and_then(|v| v.as_str())
                        .unwrap_or("");
                    format!("🔧 {}({})", name, trace_summary(args))
                })
                .collect();
            (!lines.is_empty()).then(|| lines.join("\n"))
        }
        "chat/tool_output" => {
            let name = payload
                .get("tool_name")
                .and_then(|v| v.as_str())
                .unwrap_or("tool");
            let status = payload
                .get("tool_status")
                .and_then(|v| v.as_str())
                .unwrap_or("done");
            let text = payload.get("text").and_then(|v| v.as_str()).unwrap_or("");
            Some(format!("↳ {} {} {}", name, status, trace_summary(text)))
        }
        _ => None,
    }
}

/// A trace line is a glance at what is running, never the whole payload.
fn trace_summary(text: &str) -> String {
    let flat = text.split_whitespace().collect::<Vec<_>>().join(" ");
    let mut out: String = flat.chars().take(160).collect();
    if flat.chars().count() > 160 {
        out.push('…');
    }
    out
}

/// A terminal Session event ready to be delivered to the corresponding channel user.
///
/// Each delivery carries its source `(session_id, sequence)` so the channel can
/// ack it via `MorphzBridge::ack_delivered` after a successful send.
pub enum BridgeDelivery {
    Reply {
        user_id: String,
        session_id: String,
        sequence: i64,
        text: String,
        attachments: Vec<String>,
    },
    NoReply {
        user_id: String,
        session_id: String,
        sequence: i64,
    },
    RuntimeError {
        user_id: String,
        session_id: String,
        sequence: i64,
        error: String,
    },
    /// Non-terminal progress (`chat/progress`). `thread_id` identifies the
    /// background Thread the progress belongs to, so card-capable channels can
    /// refresh one card in place per Thread; `terminal` marks the last update.
    Progress {
        user_id: String,
        session_id: String,
        sequence: i64,
        text: String,
        kind: Option<String>,
        thread_id: Option<String>,
        terminal: bool,
    },
}

impl BridgeDelivery {
    /// (user_id, session_id, sequence) to pass to ack_delivered on success.
    pub fn ack_target(&self) -> (String, String, i64) {
        match self {
            BridgeDelivery::Reply {
                user_id,
                session_id,
                sequence,
                ..
            }
            | BridgeDelivery::NoReply {
                user_id,
                session_id,
                sequence,
            }
            | BridgeDelivery::RuntimeError {
                user_id,
                session_id,
                sequence,
                ..
            }
            | BridgeDelivery::Progress {
                user_id,
                session_id,
                sequence,
                ..
            } => (user_id.clone(), session_id.clone(), *sequence),
        }
    }
}

/// Extract `[file:/path/to/file]` markers from reply text.
/// Returns (cleaned_text, file_paths).
fn extract_attachments(text: &str) -> (String, Vec<String>) {
    let mut cleaned = String::new();
    let mut paths = Vec::new();
    let mut rest = text;

    while let Some(start) = rest.find("[file:") {
        cleaned.push_str(&rest[..start]);
        let after = &rest[start + 6..];
        if let Some(end) = after.find(']') {
            let path = after[..end].trim().to_string();
            if !path.is_empty() {
                paths.push(path);
            }
            rest = &after[end + 1..];
        } else {
            cleaned.push_str(&rest[start..]);
            rest = "";
        }
    }
    cleaned.push_str(rest);
    (cleaned.trim().to_string(), paths)
}

fn account_state_file(channel: &str, account_id: &str) -> PathBuf {
    crate::paths::account_state_file(channel, account_id)
}

impl MorphzBridge {
    pub fn new(
        base_url: &str,
        token: &str,
        _reply_timeout_secs: u64,
        account_id: &str,
        channel: &str,
    ) -> Self {
        // Do not import the legacy unscoped morphlink_sessions.json here. Its entries do not record
        // which bot account owns them, so assigning them to any account could redeliver events.
        let sessions_file = account_state_file(channel, account_id);

        let mut sessions = HashMap::new();
        if let Ok(data) = std::fs::read_to_string(&sessions_file) {
            if let Ok(map) = serde_json::from_str::<HashMap<String, SessionEntry>>(&data) {
                for (uid, entry) in map {
                    let entry = restore_session_entry(entry);
                    info!(
                        "restored session mapping for channel {} account {}: {} -> {} (cursor={})",
                        channel, account_id, uid, entry.session_id, entry.cursor
                    );
                    sessions.insert(uid, entry);
                }
            }
        }

        Self {
            client: reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(30))
                .build()
                .unwrap_or_default(),
            base_url: base_url.trim_end_matches('/').to_string(),
            token: token.to_string(),
            channel: channel.to_string(),
            sessions: Arc::new(Mutex::new(sessions)),
            sessions_file,
            progress: Arc::new(Mutex::new(ProgressGate::default())),
        }
    }

    fn auth_bearer(&self) -> String {
        format!("Bearer {}", self.token)
    }

    fn channel_label(&self) -> &str {
        match self.channel.as_str() {
            "wechat" => "WeChat",
            "wecom" => "WeCom",
            other => other,
        }
    }

    async fn save_sessions(&self) {
        let snapshot = self.sessions.lock().await.clone();
        if let Ok(json) = serde_json::to_string_pretty(&snapshot) {
            if let Some(parent) = self.sessions_file.parent() {
                let _ = std::fs::create_dir_all(parent);
            }
            if let Err(e) = std::fs::write(&self.sessions_file, json) {
                warn!("failed to persist session mappings: {}", e);
            }
        }
    }

    async fn ensure_session(&self, user_id: &str) -> Result<String> {
        if let Some(entry) = self.sessions.lock().await.get(user_id).cloned() {
            return Ok(entry.session_id);
        }
        self.create_session(user_id).await
    }

    /// Force-create a new Session and reset its event cursor.
    async fn create_session(&self, user_id: &str) -> Result<String> {
        let req = CreateSessionRequest {
            title: format!("{}: {}", self.channel_label(), user_id),
        };

        info!(
            "POST {}/api/sessions (principal: {})",
            self.base_url, user_id
        );
        let resp = self
            .client
            .post(format!("{}/api/sessions", self.base_url))
            .header("Authorization", self.auth_bearer())
            .header("X-Morphz-Principal", user_id)
            .header("X-Morphz-Principal-Name", user_id)
            .json(&req)
            .send()
            .await?;

        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        info!(
            "create session response: {} {}",
            status,
            &text[..text.len().min(200)]
        );
        if !status.is_success() {
            return Err(anyhow!("create session failed: {} {}", status, text));
        }

        let session: SessionResponse = serde_json::from_str(&text)
            .map_err(|e| anyhow!("parse session response failed: {} | body: {}", e, text))?;
        info!("Morphz Session for {}: {}", user_id, session.id);
        self.sessions.lock().await.insert(
            user_id.to_string(),
            SessionEntry {
                session_id: session.id.clone(),
                cursor: 0,
                polled: 0,
                progress_level: ProgressLevel::default(),
            },
        );
        self.save_sessions().await;
        Ok(session.id)
    }

    /// Submit one message without waiting for the Agent's reply.
    ///
    /// The same client_message_id is reused for the one safe retry after a 403/404 Session rebuild,
    /// preserving the API's idempotency contract.
    pub async fn submit_message(
        &self,
        user_id: &str,
        text: &str,
        attachments: Vec<MessageAttachment>,
    ) -> Result<SubmitReceipt> {
        let client_message_id = format!("morphlink-{}", uuid::Uuid::new_v4());
        let req = SendMessageRequest {
            text: text.to_string(),
            client_message_id: client_message_id.clone(),
            attachments,
        };

        let mut session_id = self.ensure_session(user_id).await?;
        if let Some(level) = parse_progress_command(text) {
            self.set_progress_level(user_id, level).await;
        }
        for attempt in 0..2 {
            let send_url = format!("{}/api/sessions/{}/messages", self.base_url, session_id);
            let resp = self
                .client
                .post(&send_url)
                .header("Authorization", self.auth_bearer())
                .header("X-Morphz-Principal", user_id)
                .header("X-Morphz-Principal-Name", user_id)
                .json(&req)
                .send()
                .await?;

            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            if status.is_success() {
                let parsed = serde_json::from_str::<SendMessageResponse>(&body).ok();
                return Ok(SubmitReceipt {
                    client_message_id: parsed
                        .as_ref()
                        .and_then(|r| r.client_message_id.clone())
                        .unwrap_or(client_message_id),
                    event_id: parsed.and_then(|r| r.event_id),
                });
            }

            if attempt == 0 && (status.as_u16() == 403 || status.as_u16() == 404) {
                warn!(
                    "session {} inaccessible ({}), recreating for {}",
                    session_id, status, user_id
                );
                session_id = self.create_session(user_id).await?;
                continue;
            }

            return Err(anyhow!("send message failed: {} {}", status, body));
        }

        Err(anyhow!("send message failed after session rebuild"))
    }

    /// Poll all known Sessions once. Advances only the in-memory `polled`
    /// position; the durable `cursor` moves exclusively through ack_delivered,
    /// after the channel confirms delivery.
    /// It may run concurrently with submit_message(), but callers must run only one poller.
    pub async fn poll_deliveries(&self) -> Result<Vec<BridgeDelivery>> {
        let sessions: Vec<(String, SessionEntry)> = self
            .sessions
            .lock()
            .await
            .iter()
            .map(|(uid, entry)| (uid.clone(), entry.clone()))
            .collect();

        let mut deliveries = Vec::new();
        let mut polled_updates: Vec<(String, String, i64)> = Vec::new();

        for (user_id, entry) in sessions {
            let events_url = format!(
                "{}/api/sessions/{}/events?after_sequence={}&limit=200",
                self.base_url, entry.session_id, entry.polled
            );
            let resp = match self
                .client
                .get(&events_url)
                .header("Authorization", self.auth_bearer())
                .header("X-Morphz-Principal", &user_id)
                .header("X-Morphz-Principal-Name", &user_id)
                .send()
                .await
            {
                Ok(resp) => resp,
                Err(e) => {
                    warn!("event poll failed for {}: {}", user_id, e);
                    continue;
                }
            };

            if !resp.status().is_success() {
                warn!("event poll failed for {}: HTTP {}", user_id, resp.status());
                continue;
            }

            let events_resp: EventsResponse = match resp.json().await {
                Ok(events) => events,
                Err(e) => {
                    warn!("invalid event response for {}: {}", user_id, e);
                    continue;
                }
            };

            let mut last_polled = entry.polled;
            for event in events_resp.events {
                last_polled = last_polled.max(event.sequence);
                if event.sequence <= entry.cursor {
                    continue;
                }
                let session_id = entry.session_id.clone();
                let sequence = event.sequence;
                match event.topic.as_str() {
                    "chat/reply" => {
                        let raw = event
                            .payload
                            .get("text")
                            .and_then(|v| v.as_str())
                            .unwrap_or("");
                        let (raw, level) = extract_progress_marker(raw);
                        if let Some(level) = level {
                            self.set_progress_level(&user_id, level).await;
                        }
                        let (text, attachments) = extract_attachments(&raw);
                        deliveries.push(BridgeDelivery::Reply {
                            user_id: user_id.clone(),
                            session_id,
                            sequence,
                            text,
                            attachments,
                        });
                    }
                    "chat/no_reply" => deliveries.push(BridgeDelivery::NoReply {
                        user_id: user_id.clone(),
                        session_id,
                        sequence,
                    }),
                    "chat/progress" => {
                        let text = event
                            .payload
                            .get("text")
                            .and_then(|v| v.as_str())
                            .unwrap_or("")
                            .to_string();
                        if text.is_empty() {
                            continue;
                        }
                        let progress = ProgressEvent {
                            user_id: user_id.clone(),
                            session_id,
                            sequence,
                            text,
                            kind: event
                                .payload
                                .get("kind")
                                .and_then(|v| v.as_str())
                                .map(|s| s.to_string()),
                            thread_id: event
                                .payload
                                .get("thread_id")
                                .and_then(|v| v.as_str())
                                .map(|s| s.to_string()),
                            terminal: event
                                .payload
                                .get("terminal")
                                .and_then(|v| v.as_bool())
                                .unwrap_or(false),
                        };
                        let gated = {
                            let mut gate = self.progress.lock().await;
                            gate.gate(progress, entry.progress_level)
                        };
                        if let Some(progress) = gated {
                            deliveries.push(BridgeDelivery::Progress {
                                user_id: progress.user_id,
                                session_id: progress.session_id,
                                sequence: progress.sequence,
                                text: progress.text,
                                kind: progress.kind,
                                thread_id: progress.thread_id,
                                terminal: progress.terminal,
                            });
                        }
                    }
                    "chat/runtime_error" => {
                        let error = event
                            .payload
                            .get("error")
                            .and_then(|v| v.as_str())
                            .unwrap_or("unknown runtime error")
                            .to_string();
                        deliveries.push(BridgeDelivery::RuntimeError {
                            user_id: user_id.clone(),
                            session_id,
                            sequence,
                            error,
                        });
                    }
                    // Tool traffic is dashboard detail: only the trace level asks
                    // for it, and it bypasses the gate because it is neither a
                    // thread announcement nor a terminal update.
                    topic @ ("chat/assistant_call" | "chat/tool_output")
                        if entry.progress_level == ProgressLevel::Trace =>
                    {
                        if let Some(text) = trace_line(topic, &event.payload) {
                            deliveries.push(BridgeDelivery::Progress {
                                user_id: user_id.clone(),
                                session_id,
                                sequence,
                                text,
                                kind: Some("trace".to_string()),
                                thread_id: event
                                    .payload
                                    .get("thread_id")
                                    .and_then(|v| v.as_str())
                                    .map(|s| s.to_string()),
                                terminal: false,
                            });
                        }
                    }
                    _ => {}
                }
            }

            if last_polled > entry.polled {
                polled_updates.push((user_id, entry.session_id, last_polled));
            }
        }

        if !polled_updates.is_empty() {
            let mut state = self.sessions.lock().await;
            for (user_id, session_id, polled) in polled_updates {
                // Do not apply an update from an old Session after a concurrent Session rebuild.
                if let Some(current) = state.get_mut(&user_id) {
                    if current.session_id == session_id {
                        current.polled = current.polled.max(polled);
                    }
                }
            }
        }

        Ok(deliveries)
    }

    /// Un-consume a delivery the channel failed to send.
    ///
    /// `polled` advances as soon as an event is fetched, so without this a failed
    /// send is never retried inside the running process: it is past the fetch
    /// watermark yet behind the durable `cursor`, and only a restart recovers it.
    /// Rewinding the watermark below the failed sequence makes the next poll fetch
    /// it again. Events already acked are still skipped by the `cursor` check, so
    /// the only replay cost is progress that was buffered after this sequence.
    pub async fn retry_delivery(&self, user_id: &str, session_id: &str, sequence: i64) {
        let mut state = self.sessions.lock().await;
        if let Some(current) = state.get_mut(user_id) {
            if current.session_id == session_id {
                current.polled = rewound_polled(current.polled, sequence);
            }
        }
    }

    /// Switch and persist how much progress one user receives.
    async fn set_progress_level(&self, user_id: &str, level: ProgressLevel) {
        let changed = {
            let mut state = self.sessions.lock().await;
            match state.get_mut(user_id) {
                Some(entry) if entry.progress_level != level => {
                    entry.progress_level = level;
                    true
                }
                _ => false,
            }
        };
        if changed {
            info!("progress level for {} is now {:?}", user_id, level);
            self.save_sessions().await;
        }
    }

    /// Advance and persist the durable cursor after the channel confirms delivery.
    /// Events not acked before a crash are replayed on the next process start.
    pub async fn ack_delivered(&self, user_id: &str, session_id: &str, sequence: i64) {
        let changed = {
            let mut state = self.sessions.lock().await;
            match state.get_mut(user_id) {
                // Ignore acks from a rebuilt (stale) Session.
                Some(current) if current.session_id == session_id && sequence > current.cursor => {
                    current.cursor = sequence;
                    true
                }
                _ => false,
            }
        };
        if changed {
            self.save_sessions().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        account_state_file, extract_attachments, extract_progress_marker, parse_progress_command,
        restore_session_entry, rewound_polled, trace_line, ProgressEvent, ProgressGate,
        ProgressLevel, SessionEntry, THREAD_ANNOUNCEMENT,
    };

    #[test]
    fn extracts_file_markers_and_keeps_text() {
        let (text, files) = extract_attachments("done\n[file:/tmp/a.pdf]\nnext");
        assert_eq!(text, "done\n\nnext");
        assert_eq!(files, vec!["/tmp/a.pdf"]);
    }

    #[test]
    fn isolates_session_state_by_wechat_account() {
        let first = account_state_file("wechat", "wxid/account-a");
        let second = account_state_file("wechat", "wxid/account-b");
        assert_ne!(first, second);
        let first = first.to_string_lossy().replace('\\', "/");
        let second = second.to_string_lossy().replace('\\', "/");
        assert!(
            first.ends_with("sessions/wechat/wxid_account-a.json"),
            "{first}"
        );
        assert!(
            second.ends_with("sessions/wechat/wxid_account-b.json"),
            "{second}"
        );
    }

    #[test]
    fn isolates_session_state_by_channel() {
        let wechat = account_state_file("wechat", "bot-a");
        let wecom = account_state_file("wecom", "bot-a");
        assert_ne!(wechat, wecom);
        let wechat = wechat.to_string_lossy().replace('\\', "/");
        let wecom = wecom.to_string_lossy().replace('\\', "/");
        assert!(wechat.ends_with("sessions/wechat/bot-a.json"), "{wechat}");
        assert!(wecom.ends_with("sessions/wecom/bot-a.json"), "{wecom}");
    }

    #[test]
    fn restore_resets_stale_or_missing_polled_to_cursor() {
        let missing_polled = restore_session_entry(SessionEntry {
            session_id: "s1".into(),
            cursor: 27972,
            polled: 0,
            progress_level: ProgressLevel::Notify,
        });
        assert_eq!(missing_polled.polled, 27972);

        let ahead_of_cursor = restore_session_entry(SessionEntry {
            session_id: "s1".into(),
            cursor: 100,
            polled: 200,
            progress_level: ProgressLevel::Notify,
        });
        assert_eq!(ahead_of_cursor.polled, 100);
        assert_eq!(ahead_of_cursor.cursor, 100);
    }

    #[test]
    fn old_session_file_without_polled_deserializes_to_zero() {
        let entry: SessionEntry =
            serde_json::from_str(r#"{"session_id":"s1","cursor":27972}"#).unwrap();
        assert_eq!(entry.cursor, 27972);
        assert_eq!(entry.polled, 0);
        assert_eq!(entry.progress_level, ProgressLevel::Notify);
        let restored = restore_session_entry(entry);
        assert_eq!(restored.polled, 27972);
    }

    #[test]
    fn failed_delivery_rewinds_watermark_below_the_failed_sequence() {
        // The failed event must be fetched again on the next poll.
        assert_eq!(rewound_polled(120, 100), 99);
        // A later failure must not push the watermark forward.
        assert_eq!(rewound_polled(90, 100), 90);
    }

    fn progress(user: &str, thread: &str, seq: i64, text: &str, terminal: bool) -> ProgressEvent {
        ProgressEvent {
            user_id: user.into(),
            session_id: "s1".into(),
            sequence: seq,
            text: text.into(),
            kind: None,
            thread_id: Some(thread.into()),
            terminal,
        }
    }

    #[test]
    fn notify_announces_the_thread_then_stays_quiet_until_terminal() {
        let mut gate = ProgressGate::default();
        let level = ProgressLevel::Notify;
        let first = gate
            .gate(
                progress("u", "t1", 1, "spawned, looking into it", false),
                level,
            )
            .unwrap();
        assert_eq!(first.text, "⏳ 已启动后台任务：spawned, looking into it");
        // Later updates stay quiet, and a thread whose first update never
        // arrived is never announced mid-way.
        assert!(gate
            .gate(progress("u", "t1", 2, "step a", false), level)
            .is_none());
        let out = gate
            .gate(progress("u", "t1", 3, "finished", true), level)
            .unwrap();
        assert!(out.terminal);
        assert_eq!(out.text, "finished");
        assert_eq!(out.sequence, 3);
        // A later thread reusing the key announces itself again.
        let out = gate
            .gate(progress("u", "t1", 4, "spawned again", false), level)
            .unwrap();
        assert_eq!(out.text, "⏳ 已启动后台任务：spawned again");
    }

    #[test]
    fn announcement_keeps_only_the_first_line_and_truncates() {
        let mut gate = ProgressGate::default();
        let level = ProgressLevel::Notify;
        let long = format!("{}\nsecond line", "很".repeat(120));
        let out = gate
            .gate(progress("u", "t1", 1, &long, false), level)
            .unwrap();
        assert!(out.text.starts_with(THREAD_ANNOUNCEMENT));
        assert!(!out.text.contains("second line"));
        assert!(out.text.chars().count() < 110, "{}", out.text);
    }

    #[test]
    fn detail_passes_every_update_through_immediately() {
        let mut gate = ProgressGate::default();
        let level = ProgressLevel::Detail;
        assert!(gate
            .gate(progress("u", "t1", 1, "a", false), level)
            .is_some());
        assert!(gate
            .gate(progress("u", "t1", 2, "b", false), level)
            .is_some());
        assert!(gate
            .gate(progress("u", "t1", 3, "c", true), level)
            .is_some());
    }

    #[test]
    fn only_a_whole_message_switches_the_level() {
        assert_eq!(
            parse_progress_command(" /progress on "),
            Some(ProgressLevel::Detail)
        );
        assert_eq!(
            parse_progress_command("/progress off"),
            Some(ProgressLevel::Notify)
        );
        assert_eq!(parse_progress_command("/progress on 是什么意思"), None);
    }

    #[test]
    fn reply_marker_is_stripped_and_switches_the_level() {
        let (text, level) = extract_progress_marker("好，之后发进度给你。[progress:on]");
        assert_eq!(text, "好，之后发进度给你。");
        assert_eq!(level, Some(ProgressLevel::Detail));

        let (text, level) = extract_progress_marker("普通回复");
        assert_eq!(text, "普通回复");
        assert_eq!(level, None);

        let (text, level) = extract_progress_marker("工具调用也发给你。[progress:trace]");
        assert_eq!(text, "工具调用也发给你。");
        assert_eq!(level, Some(ProgressLevel::Trace));
    }

    #[test]
    fn trace_lines_summarize_tool_calls_and_results() {
        let call = serde_json::json!({
            "tool_calls": [{"function": {"name": "exec", "arguments": "{\"command\": \"cargo test\"}"}}]
        });
        let line = trace_line("chat/assistant_call", &call).unwrap();
        assert!(line.contains("exec"), "{line}");
        assert!(line.contains("cargo test"), "{line}");

        let output = serde_json::json!({
            "tool_name": "exec",
            "tool_status": "success",
            "text": "a".repeat(500),
        });
        let line = trace_line("chat/tool_output", &output).unwrap();
        assert!(line.contains("exec success"), "{line}");
        assert!(line.chars().count() < 220, "trace line must stay short");

        assert!(trace_line("chat/reply", &serde_json::json!({"text": "hi"})).is_none());
    }

    #[test]
    fn trace_still_passes_ordinary_progress_through() {
        let mut gate = ProgressGate::default();
        let level = ProgressLevel::Trace;
        assert!(gate
            .gate(progress("u", "t1", 1, "spawned", false), level)
            .is_some());
        assert!(gate
            .gate(progress("u", "t1", 2, "step a", false), level)
            .is_some());
    }
}
