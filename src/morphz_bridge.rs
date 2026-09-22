use anyhow::{anyhow, Result};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::Mutex;
use tracing::{error, info, warn};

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
    /// Serialize state snapshots so an older concurrent save can never replace
    /// a newer delivery settlement on disk.
    save_lock: Arc<Mutex<()>>,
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

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct PendingVisibleText {
    assistant_sequence: i64,
    text: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum VisibleTextDisposition {
    SuppressForReply,
    DeliverOnNoReply,
    Discard,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct TerminalVisibleText {
    assistant_sequence: Option<i64>,
    text: Option<String>,
    disposition: VisibleTextDisposition,
}

/// Durable user-visible text awaiting the Runtime's authoritative terminal event.
///
/// Tool names are deliberately absent: any non-empty `chat/assistant_call` text is
/// staged by Thread. `chat/reply` suppresses the staged duplicate, while
/// `chat/no_reply` promotes it to the terminal channel delivery. Terminal records
/// survive retries/restarts and are removed only after that exact event is acked.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct VisibleTextState {
    pending_by_thread: HashMap<String, PendingVisibleText>,
    terminal_by_sequence: HashMap<i64, TerminalVisibleText>,
}

impl VisibleTextState {
    fn stage(&mut self, thread_key: Option<String>, assistant_sequence: i64, text: &str) {
        let Some(thread_key) = thread_key else {
            return;
        };
        let text = text.trim();
        if text.is_empty()
            || self
                .terminal_by_sequence
                .values()
                .any(|terminal| terminal.assistant_sequence == Some(assistant_sequence))
        {
            return;
        }
        let should_replace = match self.pending_by_thread.get(&thread_key) {
            Some(current) => assistant_sequence >= current.assistant_sequence,
            None => true,
        };
        if should_replace {
            self.pending_by_thread.insert(
                thread_key,
                PendingVisibleText {
                    assistant_sequence,
                    text: text.to_string(),
                },
            );
        }
    }

    fn resolve(
        &mut self,
        thread_key: Option<&str>,
        terminal_sequence: i64,
        disposition: VisibleTextDisposition,
    ) -> TerminalVisibleText {
        if let Some(existing) = self.terminal_by_sequence.get(&terminal_sequence).cloned() {
            if let (Some(thread_key), Some(assistant_sequence)) =
                (thread_key, existing.assistant_sequence)
            {
                let replayed_source = self
                    .pending_by_thread
                    .get(thread_key)
                    .is_some_and(|pending| pending.assistant_sequence <= assistant_sequence);
                if replayed_source {
                    self.pending_by_thread.remove(thread_key);
                }
            }
            return existing;
        }

        let pending = thread_key.and_then(|key| self.pending_by_thread.remove(key));
        let terminal = TerminalVisibleText {
            assistant_sequence: pending.as_ref().map(|pending| pending.assistant_sequence),
            text: pending.map(|pending| pending.text),
            disposition,
        };
        self.terminal_by_sequence
            .insert(terminal_sequence, terminal.clone());
        terminal
    }

    fn acknowledge(&mut self, terminal_sequence: i64) -> bool {
        self.terminal_by_sequence
            .remove(&terminal_sequence)
            .is_some()
    }

    fn first_unacknowledged_terminal(&self) -> Option<i64> {
        self.terminal_by_sequence.keys().min().copied()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
enum DeliverySettlement {
    Confirmed,
    Quarantined { reason_class: String },
}

const MAX_RETAINED_DELIVERY_SETTLEMENTS: usize = 512;

/// Advance across every delivery already settled by the channel, while never
/// crossing an earlier Runtime terminal that is still awaiting a disposition.
/// Keeping later settlements as tombstones is what prevents a restart from
/// sending those already-finished events again while an earlier event blocks
/// the durable cursor.
fn cursor_after_delivery_settlement(
    current_cursor: i64,
    settled_sequence: i64,
    visible_text: &VisibleTextState,
    settled_deliveries: &BTreeMap<i64, DeliverySettlement>,
) -> i64 {
    let furthest_settled = settled_deliveries
        .last_key_value()
        .map(|(sequence, _)| *sequence)
        .unwrap_or(settled_sequence)
        .max(settled_sequence);
    let candidate = visible_text
        .first_unacknowledged_terminal()
        .filter(|pending| *pending <= furthest_settled)
        .map_or(furthest_settled, |pending| pending.saturating_sub(1));
    current_cursor.max(candidate)
}

#[derive(Clone, Serialize, Deserialize)]
struct SessionEntry {
    session_id: String,
    /// Durable cursor: advanced only after the channel confirms delivery or
    /// explicitly quarantines an outcome whose send status cannot be retried
    /// safely. A crash before either disposition replays the event.
    cursor: i64,
    /// In-process fetch watermark. Prevents re-fetching events already
    /// returned by poll_deliveries in this process. Not a restart cursor:
    /// on load it is reset to `cursor`. Missing in old files (serde default 0).
    #[serde(default)]
    polled: i64,
    /// How much progress this user wants delivered. Missing in old files.
    #[serde(default)]
    progress_level: ProgressLevel,
    /// Tool-agnostic visible text staging and terminal retry state.
    #[serde(default)]
    visible_text: VisibleTextState,
    /// Exact event dispositions beyond (or recently behind) `cursor`. These
    /// tombstones suppress duplicate external sends when an earlier terminal
    /// keeps the cursor behind a later event that already finished.
    #[serde(default)]
    settled_deliveries: BTreeMap<i64, DeliverySettlement>,
}

fn prune_settled_deliveries(entry: &mut SessionEntry) {
    while entry.settled_deliveries.len() > MAX_RETAINED_DELIVERY_SETTLEMENTS {
        let Some((&sequence, _)) = entry.settled_deliveries.first_key_value() else {
            break;
        };
        if sequence > entry.cursor {
            break;
        }
        entry.settled_deliveries.remove(&sequence);
    }
}

// A cancelled model attempt is not necessarily a finished execution. Only the
// terminal, non-continuing DialogueTurn contract proves this inbound was replaced.
fn cancelled_inbound(payload: &serde_json::Value) -> bool {
    payload.get("state").and_then(|v| v.as_str()) == Some("cancelled")
        && payload.get("terminal").and_then(|v| v.as_bool()) == Some(true)
        && payload.get("continuation_pending").and_then(|v| v.as_bool()) == Some(false)
        && payload.get("thread_kind").and_then(|v| v.as_str()) == Some("dialogue_turn")
        && payload.get("root_turn_id").and_then(|v| v.as_str()).is_some_and(|s| !s.is_empty())
}

#[test]
fn cancelled_inbound_requires_terminal_noncontinuing_dialogue() {
    let p = serde_json::json!({"state":"cancelled", "terminal":true,
        "continuation_pending":false, "thread_kind":"dialogue_turn", "root_turn_id":"old"});
    assert!(cancelled_inbound(&p));
    for (key, value) in [("terminal", serde_json::json!(false)),
        ("continuation_pending", serde_json::json!(true)),
        ("thread_kind", serde_json::json!("execution")),
        ("root_turn_id", serde_json::json!("")),
        ("state", serde_json::json!("streaming"))] {
        let mut other = p.clone(); other[key] = value;
        assert!(!cancelled_inbound(&other));
    }
}

fn terminal_visible_disposition(topic: &str) -> Option<VisibleTextDisposition> {
    match topic {
        "chat/reply" => Some(VisibleTextDisposition::SuppressForReply),
        "chat/no_reply" => Some(VisibleTextDisposition::DeliverOnNoReply),
        "chat/runtime_error" => Some(VisibleTextDisposition::Discard),
        _ => None,
    }
}

/// Durable restart position is `cursor`. Using a missing/stale `polled`
/// either replays the whole Event Ledger (default 0) or skips unacked
/// deliveries (`polled` > `cursor`).
fn restore_session_entry(mut entry: SessionEntry) -> SessionEntry {
    entry.polled = entry.cursor;
    prune_settled_deliveries(&mut entry);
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

/// Identifies which inbound WeChat reply ticket a terminal delivery belongs to.
///
/// Ordinary Runtime terminal replies use their stable inbound `root_turn_id`.
/// Explicit task-completion replies have a synthetic delivery root, not an
/// inbound ticket, and use `Latest` like proactive messages. That route stays
/// scoped to the polled Session's user within the channel account. A backend
/// without Runtime root turns may also explicitly use `Latest`. Missing ordinary
/// roots remain fail-closed rather than falling back to another turn's context.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReplyContext {
    RootTurn(String),
    Latest,
    MissingRootTurn,
}

impl ReplyContext {
    /// Called only for `chat/reply`, never an internal completion trigger,
    /// `chat/no_reply`, or `chat/runtime_error`. Both the fast router and Composer
    /// mark final task-completion deliveries this way. Their roots are synthetic;
    /// `covers` contains Thread IDs, not inbound reply-ticket IDs.
    fn from_runtime_reply_payload(payload: &serde_json::Value) -> Self {
        if payload.get("delivery_kind").and_then(|v| v.as_str()) == Some("thread_delivery")
            && payload.get("thread_kind").and_then(|v| v.as_str()) == Some("delivery")
            && payload.get("disposition").and_then(|v| v.as_str()) == Some("deliver")
        {
            // Do not classify by actor or a root prefix: Composer uses a different
            // actor, and neither identifies ordinary inbound replies safely.
            return Self::Latest;
        }
        Self::from_runtime_payload(payload)
    }

    fn from_runtime_payload(payload: &serde_json::Value) -> Self {
        payload
            .get("root_turn_id")
            .and_then(|value| value.as_str())
            .filter(|value| !value.is_empty())
            .map(|value| Self::RootTurn(value.to_string()))
            .unwrap_or(Self::MissingRootTurn)
    }

    pub fn root_turn_id(&self) -> Option<&str> {
        match self {
            Self::RootTurn(root_turn_id) => Some(root_turn_id),
            Self::Latest | Self::MissingRootTurn => None,
        }
    }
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
const THREAD_ANNOUNCEMENT_BARE: &str = "⏳ 已启动后台任务";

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
    fn thread_key(user_id: &str, session_id: &str, thread_id: Option<&str>) -> String {
        format!("{}:{}", user_id, thread_id.unwrap_or(session_id))
    }

    fn key_of(ev: &ProgressEvent) -> String {
        Self::thread_key(&ev.user_id, &ev.session_id, ev.thread_id.as_deref())
    }

    /// Check if a thread start needs to be announced (e.g. on a tool-bearing
    /// assistant_call before any progress update). If it was not seen yet, mark
    /// seen and return a bare announcement event. Callers must first filter out
    /// pure-text `chat/assistant_call` events (`tool_calls: []`).
    fn announce_thread_start(
        &mut self,
        user_id: &str,
        session_id: &str,
        sequence: i64,
        thread_id: Option<String>,
    ) -> Option<ProgressEvent> {
        let key = Self::thread_key(user_id, session_id, thread_id.as_deref());
        if self.seen.insert(key) {
            Some(ProgressEvent {
                user_id: user_id.to_string(),
                session_id: session_id.to_string(),
                sequence,
                text: THREAD_ANNOUNCEMENT_BARE.to_string(),
                kind: None,
                thread_id,
                terminal: false,
            })
        } else {
            None
        }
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

    /// Drop the seen key for one finished thread so a later turn that reuses
    /// the same thread id can announce again. Sibling threads of the same user
    /// must not be cleared: concurrent dialogue on one IM account would otherwise
    /// re-announce every in-flight progress as if it were the first.
    fn finish_thread(&mut self, user_id: &str, session_id: &str, thread_id: Option<&str>) {
        let key = Self::thread_key(user_id, session_id, thread_id);
        self.seen.remove(&key);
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

/// Runtime emits `chat/assistant_call` for every model response, including
/// pure text replies (`tool_calls: []`, often `terminal_outcome: true`)
/// immediately before `chat/reply`. Only a non-empty tool-call list means
/// the model actually started background work.
fn assistant_call_has_tools(payload: &serde_json::Value) -> bool {
    let nonempty = |key: &str| {
        payload
            .get(key)
            .and_then(|v| v.as_array())
            .is_some_and(|a| !a.is_empty())
    };
    nonempty("tool_calls") || nonempty("continuation_tool_calls")
}

/// Stable response lane used across the multiple model attempts in one Thread.
/// Runtime activations/attempts change after tool results, so they are only
/// fallbacks when a Thread or root-turn identifier is unavailable.
fn response_thread_key(payload: &serde_json::Value) -> Option<String> {
    [
        ("thread_id", "thread"),
        ("root_turn_id", "root"),
        ("attempt_id", "attempt"),
        ("activation_id", "activation"),
    ]
    .into_iter()
    .find_map(|(field, prefix)| {
        payload
            .get(field)
            .and_then(|value| value.as_str())
            .filter(|value| !value.is_empty())
            .map(|value| format!("{prefix}:{value}"))
    })
}

/// Any non-empty visible Assistant text is eligible for staging, regardless of
/// whether the accompanying internal call is objective_update, context_tx,
/// schedule_tx, or a future tool unknown to MorphLink.
fn assistant_call_visible_text(payload: &serde_json::Value) -> Option<&str> {
    payload
        .get("text")
        .and_then(|value| value.as_str())
        .map(str::trim)
        .filter(|text| !text.is_empty())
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
        reply_context: ReplyContext,
    },
    NoReply {
        user_id: String,
        session_id: String,
        sequence: i64,
        reply_context: ReplyContext,
    },
    RuntimeError {
        user_id: String,
        session_id: String,
        sequence: i64,
        error: String,
        reply_context: ReplyContext,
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
                ..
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

    pub fn reply_context(&self) -> Option<&ReplyContext> {
        match self {
            BridgeDelivery::Reply { reply_context, .. }
            | BridgeDelivery::NoReply { reply_context, .. }
            | BridgeDelivery::RuntimeError { reply_context, .. } => Some(reply_context),
            BridgeDelivery::Progress { .. } => None,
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
    /// Isolated state for wire-to-channel regression tests; never touches HOME.
    #[cfg(test)]
    pub(crate) fn test_session(
        base_url: &str,
        sessions_file: PathBuf,
        user_id: &str,
        session_id: &str,
    ) -> Self {
        let mut bridge = Self {
            client: reqwest::Client::builder()
                .no_proxy()
                .timeout(std::time::Duration::from_secs(3))
                .build()
                .unwrap(),
            base_url: base_url.to_string(),
            token: String::new(),
            channel: "wechat".to_string(),
            sessions: Arc::new(Mutex::new(HashMap::from([(
                user_id.to_string(),
                SessionEntry {
                    session_id: session_id.to_string(),
                    cursor: 0,
                    polled: 0,
                    progress_level: ProgressLevel::default(),
                    visible_text: VisibleTextState::default(),
                    settled_deliveries: BTreeMap::new(),
                },
            )]))),
            sessions_file,
            save_lock: Arc::new(Mutex::new(())),
            progress: Arc::new(Mutex::new(ProgressGate::default())),
        };
        if bridge.sessions_file.exists() {
            let saved: HashMap<String, SessionEntry> = serde_json::from_slice(
                &std::fs::read(&bridge.sessions_file).unwrap(),
            )
            .unwrap();
            bridge.sessions = Arc::new(Mutex::new(
                saved
                    .into_iter()
                    .map(|(user, entry)| (user, restore_session_entry(entry)))
                    .collect(),
            ));
        }
        bridge
    }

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
            save_lock: Arc::new(Mutex::new(())),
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

    async fn save_sessions(&self) -> Result<()> {
        let _save_guard = self.save_lock.lock().await;
        let snapshot = self.sessions.lock().await.clone();
        let json = match serde_json::to_string_pretty(&snapshot) {
            Ok(json) => json,
            Err(e) => {
                warn!("failed to encode session mappings: {}", e);
                return Err(anyhow!("failed to encode session mappings: {e}"));
            }
        };
        if let Some(parent) = self.sessions_file.parent() {
            if let Err(e) = std::fs::create_dir_all(parent) {
                warn!("failed to create session state directory: {}", e);
                return Err(anyhow!("failed to create session state directory: {e}"));
            }
        }
        let file_name = self
            .sessions_file
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("sessions.json");
        let temp_path = self.sessions_file.with_file_name(format!(
            ".{file_name}.{}.tmp",
            uuid::Uuid::new_v4()
        ));
        let result = std::fs::write(&temp_path, json)
            .and_then(|_| std::fs::rename(&temp_path, &self.sessions_file));
        if let Err(e) = result {
            let _ = std::fs::remove_file(&temp_path);
            warn!("failed to atomically persist session mappings: {}", e);
            return Err(anyhow!("failed to atomically persist session mappings: {e}"));
        }
        Ok(())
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
                visible_text: VisibleTextState::default(),
                settled_deliveries: BTreeMap::new(),
            },
        );
        if let Err(e) = self.save_sessions().await {
            error!(
                "failed to persist new session mapping for {}: {}",
                user_id, e
            );
        }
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
        let mut session_updates: Vec<(String, String, i64, VisibleTextState)> = Vec::new();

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
            let mut visible_text = entry.visible_text.clone();
            let mut visible_text_dirty = false;
            for event in events_resp.events {
                last_polled = last_polled.max(event.sequence);
                if event.sequence <= entry.cursor {
                    continue;
                }
                let session_id = entry.session_id.clone();
                let sequence = event.sequence;

                // A later event may have been confirmed or quarantined while an
                // earlier terminal held the durable cursor behind it. Replaying
                // from that cursor must rebuild/clear any staged visible text,
                // but must never emit the settled event to the channel again.
                if entry.settled_deliveries.contains_key(&sequence) {
                    if let Some(disposition) = terminal_visible_disposition(&event.topic) {
                        let thread_id = event.payload.get("thread_id").and_then(|v| v.as_str());
                        self.progress
                            .lock()
                            .await
                            .finish_thread(&user_id, &session_id, thread_id);
                        let thread_key = response_thread_key(&event.payload);
                        visible_text.resolve(thread_key.as_deref(), sequence, disposition);
                        visible_text.acknowledge(sequence);
                        visible_text_dirty = true;
                    }
                    continue;
                }

                match event.topic.as_str() {
                    "runtime/model_attempt_state" if cancelled_inbound(&event.payload) => {
                        let thread_id = event.payload.get("thread_id").and_then(|v| v.as_str());
                        self.progress.lock().await.finish_thread(&user_id, &session_id, thread_id);
                        let thread_key = response_thread_key(&event.payload);
                        visible_text.resolve(thread_key.as_deref(), sequence, VisibleTextDisposition::Discard);
                        visible_text_dirty = true;
                        // No text is sent for a replaced input. The existing confirmed
                        // NoReply delivery path releases only this root's typing lease.
                        deliveries.push(BridgeDelivery::NoReply {
                            user_id: user_id.clone(),
                            session_id,
                            sequence,
                            reply_context: ReplyContext::from_runtime_payload(&event.payload),
                        });
                    }
                    "chat/reply" => {
                        let thread_id = event.payload.get("thread_id").and_then(|v| v.as_str());
                        self.progress
                            .lock()
                            .await
                            .finish_thread(&user_id, &session_id, thread_id);
                        let thread_key = response_thread_key(&event.payload);
                        visible_text.resolve(
                            thread_key.as_deref(),
                            sequence,
                            VisibleTextDisposition::SuppressForReply,
                        );
                        visible_text_dirty = true;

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
                            reply_context: ReplyContext::from_runtime_reply_payload(&event.payload),
                        });
                    }
                    // Agent-initiated cross-session messages (send_message) arrive
                    // as chat/outbound_message on the target session; deliver them
                    // like a reply, otherwise they silently vanish into `_ => {}`.
                    "chat/outbound_message" => {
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
                            reply_context: ReplyContext::Latest,
                        });
                    }
                    "chat/no_reply" => {
                        let thread_id = event.payload.get("thread_id").and_then(|v| v.as_str());
                        self.progress
                            .lock()
                            .await
                            .finish_thread(&user_id, &session_id, thread_id);
                        let thread_key = response_thread_key(&event.payload);
                        let reply_context = ReplyContext::from_runtime_payload(&event.payload);
                        let terminal = visible_text.resolve(
                            thread_key.as_deref(),
                            sequence,
                            VisibleTextDisposition::DeliverOnNoReply,
                        );
                        visible_text_dirty = true;

                        if terminal.disposition == VisibleTextDisposition::DeliverOnNoReply {
                            if let Some(raw) = terminal.text.as_deref() {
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
                                    reply_context,
                                });
                            } else {
                                deliveries.push(BridgeDelivery::NoReply {
                                    user_id: user_id.clone(),
                                    session_id,
                                    sequence,
                                    reply_context,
                                });
                            }
                        } else {
                            deliveries.push(BridgeDelivery::NoReply {
                                user_id: user_id.clone(),
                                session_id,
                                sequence,
                                reply_context,
                            });
                        }
                    }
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
                        let thread_id = event.payload.get("thread_id").and_then(|v| v.as_str());
                        self.progress
                            .lock()
                            .await
                            .finish_thread(&user_id, &session_id, thread_id);
                        let thread_key = response_thread_key(&event.payload);
                        visible_text.resolve(
                            thread_key.as_deref(),
                            sequence,
                            VisibleTextDisposition::Discard,
                        );
                        visible_text_dirty = true;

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
                            reply_context: ReplyContext::from_runtime_payload(&event.payload),
                        });
                    }
                    // chat/assistant_call is emitted for every model response,
                    // including pure text replies with an empty tool_calls list.
                    // Stage every non-empty visible text by response Thread; tool
                    // names do not participate in deciding whether that text is
                    // terminal. The following chat/reply or chat/no_reply is the
                    // Runtime-authoritative disposition.
                    "chat/assistant_call" => {
                        let thread_id = event
                            .payload
                            .get("thread_id")
                            .and_then(|v| v.as_str())
                            .map(|s| s.to_string());
                        if let Some(raw) = assistant_call_visible_text(&event.payload) {
                            visible_text.stage(response_thread_key(&event.payload), sequence, raw);
                            visible_text_dirty = true;
                        }

                        // A non-empty tool list still controls only the progress
                        // announcement. It never classifies the visible text.
                        if assistant_call_has_tools(&event.payload) {
                            let announcement = {
                                let mut gate = self.progress.lock().await;
                                gate.announce_thread_start(
                                    &user_id,
                                    &session_id,
                                    sequence,
                                    thread_id.clone(),
                                )
                            };
                            if let Some(ann) = announcement {
                                deliveries.push(BridgeDelivery::Progress {
                                    user_id: ann.user_id,
                                    session_id: ann.session_id,
                                    sequence: ann.sequence,
                                    text: ann.text,
                                    kind: ann.kind,
                                    thread_id: ann.thread_id,
                                    terminal: ann.terminal,
                                });
                            }
                        }
                        if entry.progress_level == ProgressLevel::Trace {
                            if let Some(text) = trace_line("chat/assistant_call", &event.payload) {
                                deliveries.push(BridgeDelivery::Progress {
                                    user_id: user_id.clone(),
                                    session_id,
                                    sequence,
                                    text,
                                    kind: Some("trace".to_string()),
                                    thread_id,
                                    terminal: false,
                                });
                            }
                        }
                    }
                    "chat/tool_output" if entry.progress_level == ProgressLevel::Trace => {
                        if let Some(text) = trace_line("chat/tool_output", &event.payload) {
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

            if last_polled > entry.polled || visible_text_dirty {
                session_updates.push((user_id, entry.session_id, last_polled, visible_text));
            }
        }

        let mut persist_sessions = false;
        if !session_updates.is_empty() {
            let mut state = self.sessions.lock().await;
            for (user_id, session_id, polled, visible_text) in session_updates {
                // Do not apply an update from an old Session after a concurrent Session rebuild.
                if let Some(current) = state.get_mut(&user_id) {
                    if current.session_id == session_id {
                        current.polled = current.polled.max(polled);
                        if current.visible_text != visible_text {
                            current.visible_text = visible_text;
                            persist_sessions = true;
                        }
                    }
                }
            }
        }
        if persist_sessions {
            if let Err(e) = self.save_sessions().await {
                error!("failed to persist polled session state: {}", e);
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
    /// it again. If a caller explicitly retries a previously settled event, its
    /// tombstone is removed and persisted before the next poll.
    pub async fn retry_delivery(
        &self,
        user_id: &str,
        session_id: &str,
        sequence: i64,
    ) -> Result<()> {
        let settlement_removed = {
            let mut state = self.sessions.lock().await;
            match state.get_mut(user_id) {
                Some(current) if current.session_id == session_id => {
                    current.polled = rewound_polled(current.polled, sequence);
                    current.settled_deliveries.remove(&sequence).is_some()
                }
                _ => false,
            }
        };
        if settlement_removed {
            self.save_sessions().await?;
        }
        Ok(())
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
            if let Err(e) = self.save_sessions().await {
                error!("failed to persist progress level: {}", e);
            }
        }
    }

    async fn settle_delivery(
        &self,
        user_id: &str,
        session_id: &str,
        sequence: i64,
        settlement: DeliverySettlement,
    ) -> Result<()> {
        let changed = {
            let mut state = self.sessions.lock().await;
            match state.get_mut(user_id) {
                // Ignore dispositions from a rebuilt (stale) Session.
                Some(current) if current.session_id == session_id => {
                    let visible_text_changed = current.visible_text.acknowledge(sequence);
                    let settlement_changed = if let Some(existing) =
                        current.settled_deliveries.get(&sequence)
                    {
                        if existing != &settlement {
                            warn!(
                                "delivery {} already settled as {:?}; keeping first disposition",
                                sequence, existing
                            );
                        }
                        false
                    } else {
                        current
                            .settled_deliveries
                            .insert(sequence, settlement);
                        true
                    };
                    let next_cursor = cursor_after_delivery_settlement(
                        current.cursor,
                        sequence,
                        &current.visible_text,
                        &current.settled_deliveries,
                    );
                    let cursor_changed = next_cursor != current.cursor;
                    current.cursor = next_cursor;
                    let settlements_before_prune = current.settled_deliveries.len();
                    prune_settled_deliveries(current);
                    let settlements_pruned =
                        current.settled_deliveries.len() != settlements_before_prune;
                    cursor_changed
                        || visible_text_changed
                        || settlement_changed
                        || settlements_pruned
                }
                _ => false,
            }
        };
        if changed {
            self.save_sessions().await?;
        }
        Ok(())
    }

    /// Advance and atomically persist the durable cursor after the channel
    /// confirms delivery. Events not settled before a crash are replayed.
    ///
    /// Returns `Err` when the settlement could not be persisted. The in-memory
    /// state is still updated, so callers must retain any replay capability
    /// (for example the per-turn reply ticket) instead of dropping it.
    pub async fn ack_delivered(&self, user_id: &str, session_id: &str, sequence: i64) -> Result<()> {
        self.settle_delivery(
            user_id,
            session_id,
            sequence,
            DeliverySettlement::Confirmed,
        )
        .await
    }

    /// Permanently suppress a delivery whose external send outcome is unsafe to
    /// retry. The reason class is persisted with the same atomic state update as
    /// its cursor/tombstone so restarts cannot turn quarantine into redelivery.
    /// Returns `Err` when that persist fails; callers must keep replay capability.
    pub async fn quarantine_delivery(
        &self,
        user_id: &str,
        session_id: &str,
        sequence: i64,
        reason_class: &str,
    ) -> Result<()> {
        self.settle_delivery(
            user_id,
            session_id,
            sequence,
            DeliverySettlement::Quarantined {
                reason_class: reason_class.to_string(),
            },
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::{
        account_state_file, assistant_call_has_tools, assistant_call_visible_text,
        cursor_after_delivery_settlement, extract_attachments, extract_progress_marker,
        parse_progress_command, response_thread_key, restore_session_entry, rewound_polled,
        trace_line, DeliverySettlement, ProgressEvent, ProgressGate, ProgressLevel, SessionEntry,
        VisibleTextDisposition, VisibleTextState, THREAD_ANNOUNCEMENT, THREAD_ANNOUNCEMENT_BARE,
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
            visible_text: VisibleTextState::default(),
            settled_deliveries: Default::default(),
        });
        assert_eq!(missing_polled.polled, 27972);

        let ahead_of_cursor = restore_session_entry(SessionEntry {
            session_id: "s1".into(),
            cursor: 100,
            polled: 200,
            progress_level: ProgressLevel::Notify,
            visible_text: VisibleTextState::default(),
            settled_deliveries: Default::default(),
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
        assert_eq!(entry.visible_text, VisibleTextState::default());
        assert!(entry.settled_deliveries.is_empty());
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
    fn finish_thread_resets_seen_for_subsequent_turns() {
        let mut gate = ProgressGate::default();
        let level = ProgressLevel::Notify;
        let out = gate
            .gate(progress("u", "t1", 1, "task 1", false), level)
            .unwrap();
        assert_eq!(out.text, "⏳ 已启动后台任务：task 1");
        assert!(gate
            .gate(progress("u", "t1", 2, "task 1 step 2", false), level)
            .is_none());

        // Without terminal progress event, turn completes via reply
        gate.finish_thread("u", "s1", Some("t1"));

        // Next turn can announce again
        let out2 = gate
            .gate(progress("u", "t1", 3, "task 2", false), level)
            .unwrap();
        assert_eq!(out2.text, "⏳ 已启动后台任务：task 2");
    }

    #[test]
    fn finish_thread_does_not_reset_a_sibling_threads_gate() {
        let mut gate = ProgressGate::default();
        let level = ProgressLevel::Notify;
        let first = gate
            .gate(progress("u", "t1", 1, "task 1", false), level)
            .unwrap();
        assert_eq!(first.text, "⏳ 已启动后台任务：task 1");
        let other = gate
            .gate(progress("u", "t2", 2, "task 2", false), level)
            .unwrap();
        assert_eq!(other.text, "⏳ 已启动后台任务：task 2");
        assert!(gate
            .gate(progress("u", "t1", 3, "task 1 step 2", false), level)
            .is_none());

        // Completing t2 must not re-open t1 as a first announcement.
        gate.finish_thread("u", "s1", Some("t2"));
        assert!(gate
            .gate(progress("u", "t1", 4, "task 1 still going", false), level)
            .is_none());
        let again = gate
            .gate(progress("u", "t2", 5, "task 2 again", false), level)
            .unwrap();
        assert_eq!(again.text, "⏳ 已启动后台任务：task 2 again");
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

    #[test]
    fn assistant_call_emits_bare_announcement_when_no_progress_preceded() {
        let mut gate = ProgressGate::default();
        let out = gate
            .announce_thread_start("u", "s1", 1, Some("t1".into()))
            .unwrap();
        assert_eq!(out.text, THREAD_ANNOUNCEMENT_BARE);
        assert!(!out.terminal);
        // A second assistant_call on the same thread stays quiet.
        assert!(gate
            .announce_thread_start("u", "s1", 2, Some("t1".into()))
            .is_none());
        // Subsequent progress is not re-announced (already seen).
        let level = ProgressLevel::Notify;
        assert!(gate
            .gate(progress("u", "t1", 3, "still working", false), level)
            .is_none());
    }

    #[test]
    fn progress_first_then_assistant_call_does_not_double_announce() {
        let mut gate = ProgressGate::default();
        let level = ProgressLevel::Notify;
        let first = gate
            .gate(progress("u", "t1", 1, "looking into it", false), level)
            .unwrap();
        assert_eq!(first.text, "⏳ 已启动后台任务：looking into it");
        assert!(gate
            .announce_thread_start("u", "s1", 2, Some("t1".into()))
            .is_none());
    }

    #[test]
    fn finish_thread_allows_assistant_call_to_announce_again() {
        let mut gate = ProgressGate::default();
        let out = gate
            .announce_thread_start("u", "s1", 1, Some("t1".into()))
            .unwrap();
        assert_eq!(out.text, THREAD_ANNOUNCEMENT_BARE);
        gate.finish_thread("u", "s1", Some("t1"));
        let out2 = gate
            .announce_thread_start("u", "s1", 2, Some("t1".into()))
            .unwrap();
        assert_eq!(out2.text, THREAD_ANNOUNCEMENT_BARE);
    }

    #[test]
    fn assistant_call_has_tools_ignores_empty_and_terminal_replies() {
        assert!(!assistant_call_has_tools(&serde_json::json!({
            "tool_calls": [],
            "text": "hello",
            "terminal_outcome": true
        })));
        assert!(!assistant_call_has_tools(&serde_json::json!({
            "text": "no tools field"
        })));
        assert!(assistant_call_has_tools(&serde_json::json!({
            "tool_calls": [{"function": {"name": "exec"}}]
        })));
        assert!(assistant_call_has_tools(&serde_json::json!({
            "continuation_tool_calls": [{"function": {"name": "read"}}]
        })));
    }

    #[test]
    fn visible_text_extraction_is_tool_agnostic() {
        for tool in [
            "objective_update",
            "context_tx",
            "schedule_tx",
            "future_internal_tool",
        ] {
            let payload = serde_json::json!({
                "thread_id": "t1",
                "text": format!("visible via {tool}"),
                "tool_calls": [{"function": {"name": tool, "arguments": "{}"}}]
            });
            assert_eq!(
                assistant_call_visible_text(&payload),
                Some(format!("visible via {tool}")).as_deref()
            );
            assert_eq!(response_thread_key(&payload).as_deref(), Some("thread:t1"));
        }

        assert_eq!(
            assistant_call_visible_text(&serde_json::json!({"text": "  "})),
            None
        );
    }

    #[test]
    fn no_reply_promotes_the_latest_staged_text_without_inspecting_tools() {
        let mut state = VisibleTextState::default();
        state.stage(Some("thread:t1".into()), 10, "first instruction");
        state.stage(Some("thread:t1".into()), 12, "final instruction");

        let terminal = state.resolve(
            Some("thread:t1"),
            20,
            VisibleTextDisposition::DeliverOnNoReply,
        );
        assert_eq!(terminal.text.as_deref(), Some("final instruction"));
        assert_eq!(terminal.assistant_sequence, Some(12));
        assert_eq!(
            terminal.disposition,
            VisibleTextDisposition::DeliverOnNoReply
        );
        assert!(state.pending_by_thread.is_empty());
    }

    #[test]
    fn reply_suppresses_the_staged_duplicate_and_threads_remain_isolated() {
        let mut state = VisibleTextState::default();
        state.stage(Some("thread:t1".into()), 10, "duplicate of reply");
        state.stage(Some("thread:t2".into()), 11, "other thread");

        let terminal = state.resolve(
            Some("thread:t1"),
            20,
            VisibleTextDisposition::SuppressForReply,
        );
        assert_eq!(terminal.text.as_deref(), Some("duplicate of reply"));
        assert_eq!(
            terminal.disposition,
            VisibleTextDisposition::SuppressForReply
        );
        assert!(!state.pending_by_thread.contains_key("thread:t1"));
        assert_eq!(
            state
                .pending_by_thread
                .get("thread:t2")
                .map(|pending| pending.text.as_str()),
            Some("other thread")
        );
    }

    #[test]
    fn terminal_resolution_survives_replay_until_exact_ack() {
        let mut state = VisibleTextState::default();
        state.stage(Some("thread:t1".into()), 10, "deliver me");
        let first = state.resolve(
            Some("thread:t1"),
            20,
            VisibleTextDisposition::DeliverOnNoReply,
        );

        // A restart replays the source assistant_call before the terminal event.
        state.stage(Some("thread:t1".into()), 10, "deliver me");
        let replay = state.resolve(
            Some("thread:t1"),
            20,
            VisibleTextDisposition::SuppressForReply,
        );
        assert_eq!(replay, first);
        assert!(state.pending_by_thread.is_empty());
        assert!(!state.acknowledge(19));
        assert!(state.terminal_by_sequence.contains_key(&20));
        assert!(state.acknowledge(20));
        assert!(!state.terminal_by_sequence.contains_key(&20));
    }

    #[test]
    fn later_settlement_cannot_skip_an_earlier_unacknowledged_terminal() {
        let mut state = VisibleTextState::default();
        state.stage(Some("thread:t1".into()), 10, "deliver me");
        state.resolve(
            Some("thread:t1"),
            20,
            VisibleTextDisposition::DeliverOnNoReply,
        );
        let settlements = std::collections::BTreeMap::from([(
            30,
            DeliverySettlement::Confirmed,
        )]);

        assert_eq!(
            cursor_after_delivery_settlement(12, 30, &state, &settlements),
            19
        );
        assert!(state.acknowledge(20));
        assert_eq!(
            cursor_after_delivery_settlement(19, 30, &state, &settlements),
            30
        );
    }

    fn test_bridge(sessions_file: std::path::PathBuf) -> super::MorphzBridge {
        super::MorphzBridge {
            client: reqwest::Client::new(),
            base_url: "http://127.0.0.1:9".to_string(),
            token: "test-token".to_string(),
            channel: "wechat".to_string(),
            sessions: std::sync::Arc::new(tokio::sync::Mutex::new(
                std::collections::HashMap::new(),
            )),
            sessions_file,
            save_lock: std::sync::Arc::new(tokio::sync::Mutex::new(())),
            progress: std::sync::Arc::new(tokio::sync::Mutex::new(ProgressGate::default())),
        }
    }

    fn test_session_entry() -> SessionEntry {
        SessionEntry {
            session_id: "s1".into(),
            cursor: 0,
            polled: 0,
            progress_level: ProgressLevel::default(),
            visible_text: VisibleTextState::default(),
            settled_deliveries: std::collections::BTreeMap::new(),
        }
    }

    #[tokio::test]
    async fn settlement_persist_failure_is_reported_and_kept_in_memory() {
        let dir = std::env::temp_dir().join(format!(
            "morphz-bridge-persist-fail-{}",
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        // A regular file where the state directory is expected makes every
        // save fail without touching real account state files.
        let blocker = dir.join("blocker");
        std::fs::write(&blocker, b"not a directory").unwrap();
        let bridge = test_bridge(blocker.join("sessions.json"));
        bridge
            .sessions
            .lock()
            .await
            .insert("user-a".to_string(), test_session_entry());

        let err = bridge
            .ack_delivered("user-a", "s1", 10)
            .await
            .expect_err("save failure must be reported to the caller");
        assert!(
            err.to_string().contains("session state directory")
                || err.to_string().contains("persist"),
            "unexpected error: {err}"
        );

        // The in-memory settlement is retained, so a later successful save
        // still records the disposition instead of losing it.
        let state = bridge.sessions.lock().await;
        assert!(state["user-a"].settled_deliveries.contains_key(&10));
        drop(state);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn settlement_persist_success_writes_state_file() {
        let dir = std::env::temp_dir().join(format!(
            "morphz-bridge-persist-ok-{}",
            uuid::Uuid::new_v4()
        ));
        let sessions_file = dir.join("sessions.json");
        let bridge = test_bridge(sessions_file.clone());
        bridge
            .sessions
            .lock()
            .await
            .insert("user-a".to_string(), test_session_entry());

        bridge.ack_delivered("user-a", "s1", 10).await.unwrap();
        let data = std::fs::read_to_string(&sessions_file).unwrap();
        let map: std::collections::HashMap<String, SessionEntry> =
            serde_json::from_str(&data).unwrap();
        assert_eq!(
            map["user-a"].settled_deliveries.get(&10),
            Some(&DeliverySettlement::Confirmed)
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn response_thread_key_has_stable_fallbacks() {
        assert_eq!(
            response_thread_key(&serde_json::json!({
                "thread_id": "t1",
                "root_turn_id": "r1"
            }))
            .as_deref(),
            Some("thread:t1")
        );
        assert_eq!(
            response_thread_key(&serde_json::json!({"root_turn_id": "r1"})).as_deref(),
            Some("root:r1")
        );
        assert_eq!(
            response_thread_key(&serde_json::json!({"attempt_id": "a1"})).as_deref(),
            Some("attempt:a1")
        );
        assert_eq!(response_thread_key(&serde_json::json!({})), None);
    }
}
