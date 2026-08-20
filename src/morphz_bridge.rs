use anyhow::{anyhow, Result};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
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
    /// Batching/verbosity gate for `chat/progress` events. The Runtime emits
    /// the complete progress stream; how much of it reaches the channel user,
    /// and how often, is decided here at the delivery layer.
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

/// How much progress traffic reaches the channel user.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Verbosity {
    /// Only terminal progress (completion/failure) is delivered.
    Quiet,
    /// The first progress of a thread goes out immediately; later updates are
    /// aggregated and flushed every `flush_after`.
    Normal,
    /// Every progress event is delivered as it arrives.
    Verbose,
}

impl Verbosity {
    fn from_env() -> Self {
        match std::env::var("MORPHLINK_PROGRESS_VERBOSITY").as_deref() {
            Ok("quiet") => Verbosity::Quiet,
            Ok("verbose") => Verbosity::Verbose,
            _ => Verbosity::Normal,
        }
    }
}

/// Aggregation window for buffered progress; `MORPHLINK_PROGRESS_FLUSH_SECS`
/// overrides the 15s default.
fn progress_flush_interval() -> Duration {
    std::env::var("MORPHLINK_PROGRESS_FLUSH_SECS")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .filter(|s| *s > 0)
        .map(Duration::from_secs)
        .unwrap_or(Duration::from_secs(15))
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

/// Buffered updates of one (user, thread) awaiting the next flush.
struct ProgressBuffer {
    user_id: String,
    session_id: String,
    thread_id: Option<String>,
    kind: Option<String>,
    texts: Vec<String>,
    max_sequence: i64,
    since: Instant,
}

impl ProgressBuffer {
    fn into_event(self, terminal: bool) -> ProgressEvent {
        ProgressEvent {
            user_id: self.user_id,
            session_id: self.session_id,
            sequence: self.max_sequence,
            text: self.texts.join("\n"),
            kind: self.kind,
            thread_id: self.thread_id,
            terminal,
        }
    }
}

/// Decides which progress events are delivered immediately and which are
/// aggregated into a delayed batch. Keyed by (user, thread-or-session).
struct ProgressGate {
    verbosity: Verbosity,
    flush_after: Duration,
    /// Keys whose first progress already went out.
    seen: HashSet<String>,
    buffers: HashMap<String, ProgressBuffer>,
}

impl ProgressGate {
    fn new(verbosity: Verbosity, flush_after: Duration) -> Self {
        Self {
            verbosity,
            flush_after,
            seen: HashSet::new(),
            buffers: HashMap::new(),
        }
    }

    fn key_of(ev: &ProgressEvent) -> String {
        format!(
            "{}:{}",
            ev.user_id,
            ev.thread_id.as_deref().unwrap_or(&ev.session_id)
        )
    }

    /// Gate one incoming progress event; `Some` means deliver it now.
    fn gate(&mut self, ev: ProgressEvent, now: Instant) -> Option<ProgressEvent> {
        let key = Self::key_of(&ev);
        match self.verbosity {
            Verbosity::Verbose => Some(ev),
            Verbosity::Quiet => {
                if ev.terminal {
                    self.seen.remove(&key);
                    Some(ev)
                } else {
                    None
                }
            }
            Verbosity::Normal => {
                if ev.terminal {
                    self.seen.remove(&key);
                    if let Some(mut buf) = self.buffers.remove(&key) {
                        buf.texts.push(ev.text);
                        buf.max_sequence = buf.max_sequence.max(ev.sequence);
                        if ev.kind.is_some() {
                            buf.kind = ev.kind;
                        }
                        return Some(buf.into_event(true));
                    }
                    return Some(ev);
                }
                // First progress of a thread is the spawn notification: immediate.
                if self.seen.insert(key.clone()) {
                    return Some(ev);
                }
                let buf = self.buffers.entry(key).or_insert_with(|| ProgressBuffer {
                    user_id: ev.user_id.clone(),
                    session_id: ev.session_id.clone(),
                    thread_id: ev.thread_id.clone(),
                    kind: None,
                    texts: Vec::new(),
                    max_sequence: ev.sequence,
                    since: now,
                });
                buf.texts.push(ev.text);
                buf.max_sequence = buf.max_sequence.max(ev.sequence);
                if ev.kind.is_some() {
                    buf.kind = ev.kind;
                }
                None
            }
        }
    }

    /// Pop buffers that have waited at least `flush_after`, as one aggregated
    /// non-terminal event each.
    fn flush_due(&mut self, now: Instant) -> Vec<ProgressEvent> {
        let due: Vec<String> = self
            .buffers
            .iter()
            .filter(|(_, b)| now.duration_since(b.since) >= self.flush_after)
            .map(|(k, _)| k.clone())
            .collect();
        due.into_iter()
            .filter_map(|k| self.buffers.remove(&k))
            .map(|b| b.into_event(false))
            .collect()
    }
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
            progress: Arc::new(Mutex::new(ProgressGate::new(
                Verbosity::from_env(),
                progress_flush_interval(),
            ))),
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
                        let (text, attachments) = extract_attachments(raw);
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
                            gate.gate(progress, Instant::now())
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

        // Flush progress batches whose aggregation window has elapsed.
        let flushed = {
            let mut gate = self.progress.lock().await;
            gate.flush_due(Instant::now())
        };
        for progress in flushed {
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
        account_state_file, extract_attachments, restore_session_entry, rewound_polled,
        ProgressEvent, ProgressGate, SessionEntry, Verbosity,
    };
    use std::time::{Duration, Instant};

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
        });
        assert_eq!(missing_polled.polled, 27972);

        let ahead_of_cursor = restore_session_entry(SessionEntry {
            session_id: "s1".into(),
            cursor: 100,
            polled: 200,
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
    fn quiet_drops_intermediate_and_passes_terminal() {
        let mut gate = ProgressGate::new(Verbosity::Quiet, Duration::from_secs(15));
        let now = Instant::now();
        assert!(gate
            .gate(progress("u", "t1", 1, "working", false), now)
            .is_none());
        let out = gate
            .gate(progress("u", "t1", 2, "done", true), now)
            .unwrap();
        assert!(out.terminal);
        assert_eq!(out.text, "done");
        assert_eq!(out.sequence, 2);
    }

    #[test]
    fn normal_first_immediate_then_batches() {
        let mut gate = ProgressGate::new(Verbosity::Normal, Duration::from_secs(15));
        let now = Instant::now();
        let first = gate
            .gate(progress("u", "t1", 1, "spawned", false), now)
            .unwrap();
        assert_eq!(first.text, "spawned");
        assert!(gate
            .gate(progress("u", "t1", 2, "step a", false), now)
            .is_none());
        assert!(gate
            .gate(progress("u", "t1", 3, "step b", false), now)
            .is_none());
        assert!(gate.flush_due(now + Duration::from_secs(5)).is_empty());
        let flushed = gate.flush_due(now + Duration::from_secs(16));
        assert_eq!(flushed.len(), 1);
        assert_eq!(flushed[0].text, "step a\nstep b");
        assert_eq!(flushed[0].sequence, 3);
        assert!(!flushed[0].terminal);
        // After a flush the buffer restarts, so the next batch gets a fresh window.
        assert!(gate
            .gate(progress("u", "t1", 4, "step c", false), now)
            .is_none());
        let flushed = gate.flush_due(now + Duration::from_secs(40));
        assert_eq!(flushed.len(), 1);
        assert_eq!(flushed[0].text, "step c");
    }

    #[test]
    fn normal_terminal_merges_buffer_and_resets_thread() {
        let mut gate = ProgressGate::new(Verbosity::Normal, Duration::from_secs(15));
        let now = Instant::now();
        gate.gate(progress("u", "t1", 1, "spawned", false), now);
        gate.gate(progress("u", "t1", 2, "step a", false), now);
        let out = gate
            .gate(progress("u", "t1", 3, "finished", true), now)
            .unwrap();
        assert!(out.terminal);
        assert_eq!(out.text, "step a\nfinished");
        assert_eq!(out.sequence, 3);
        assert!(gate.flush_due(now + Duration::from_secs(60)).is_empty());
        // A later thread reusing the key starts over with an immediate first message.
        let out = gate
            .gate(progress("u", "t1", 4, "spawned again", false), now)
            .unwrap();
        assert_eq!(out.text, "spawned again");
    }

    #[test]
    fn verbose_passes_everything_through() {
        let mut gate = ProgressGate::new(Verbosity::Verbose, Duration::from_secs(15));
        let now = Instant::now();
        assert!(gate.gate(progress("u", "t1", 1, "a", false), now).is_some());
        assert!(gate.gate(progress("u", "t1", 2, "b", false), now).is_some());
    }
}
