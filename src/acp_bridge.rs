//! ACP (Agent Client Protocol) backend: bridge IM channels to ACP agents
//! (codex, claude code, …) over stdio NDJSON JSON-RPC.
//!
//! Shape mirrors [`crate::morphz_bridge::MorphzBridge`] so channels can swap
//! the agent backend without changing their delivery loops:
//!
//! - one child agent process per (channel, account); ACP sessions are created
//!   per channel user and their ids persisted beside the existing session
//!   state file, so restarts can resume instead of respawn;
//! - `submit_message` sends `session/prompt`; `session/update` notifications
//!   are converted into the same `BridgeDelivery` stream the channels already
//!   consume (text chunks become progress events, the `final_answer` chunk
//!   becomes the terminal reply, tool calls become trace lines);
//! - agent-initiated permission requests (`session/request_permission`) are
//!   answered per the account's [`PermissionPolicy`] — default `Allow`,
//!   since pointing an account at an ACP agent is itself the authorization;
//!   `"permissions": "auto"` defers risk judgment to the agent's own auto
//!   mode, `"deny"` cancels every request, and `"ask"` parks each request
//!   and lets the IM user decide with 批准/拒绝 in chat. fs/terminal methods
//!   stay unsupported on an IM bridge.
//!
//! Wire format: newline-delimited JSON-RPC 2.0 on the child's stdin/stdout.

use anyhow::{anyhow, Context as _, Result};
use serde_json::{json, Value};
use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::{mpsc, oneshot, Mutex};
use tracing::{info, warn};

use crate::morphz_bridge::{BridgeDelivery, MessageAttachment, ReplyContext, SubmitReceipt};

/// How the bridge answers agent-initiated `session/request_permission`
/// requests. `Allow` is the default: the user deliberately pointed this
/// account at an ACP agent, and a denied coding agent is reduced to chat.
/// `Auto` defers to the agent's own auto-approval mode; the bridge still
/// approves anything the agent bothers to surface. `Ask` parks the request
/// and lets the IM user approve or reject it in chat.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum PermissionPolicy {
    #[default]
    Allow,
    Auto,
    Deny,
    Ask,
}

impl PermissionPolicy {
    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "allow" => Some(Self::Allow),
            "auto" => Some(Self::Auto),
            "deny" => Some(Self::Deny),
            "ask" => Some(Self::Ask),
            _ => None,
        }
    }
}

/// Whole-message decision words for the `Ask` policy. Anything else is an
/// ordinary message and goes to the agent as a normal prompt.
fn approval_decision(text: &str) -> Option<bool> {
    match text.trim().to_ascii_lowercase().as_str() {
        "批准" | "同意" | "yes" => Some(true),
        "拒绝" | "不同意" | "no" => Some(false),
        _ => None,
    }
}

/// A parked `session/request_permission` waiting on the IM user's decision.
struct PendingApproval {
    request_id: i64,
    /// ACP session the request belongs to.
    session_id: String,
    /// User-facing presentation of the tool call.
    summary: String,
    /// Option id to select on approval (`allow_once` when offered).
    allow_option: String,
    /// Sequence of the presentation delivery; set when buffered.
    present_sequence: Option<i64>,
    /// Set only when the channel acked the presentation. A decision that
    /// arrives before the user could have seen the operation never counts.
    presented: bool,
    created: Instant,
}

/// How long the head approval waits for a decision before the bridge safely
/// rejects it. The agent stays parked, never hangs forever.
const APPROVAL_TIMEOUT: Duration = Duration::from_secs(600);

/// Per-user FIFO approval queues. Only the head is visible to the user; a
/// second request waits until the head is resolved so the user always knows
/// which operation a "批准" refers to.
#[derive(Default)]
struct ApprovalManager {
    queues: HashMap<String, VecDeque<PendingApproval>>,
}

impl ApprovalManager {
    /// Push behind existing entries; returns true when it became the head.
    fn push(&mut self, user_id: &str, approval: PendingApproval) -> bool {
        let queue = self.queues.entry(user_id.to_string()).or_default();
        let is_head = queue.is_empty();
        queue.push_back(approval);
        is_head
    }

    fn head(&self, user_id: &str) -> Option<&PendingApproval> {
        self.queues.get(user_id).and_then(|q| q.front())
    }

    fn head_mut(&mut self, user_id: &str) -> Option<&mut PendingApproval> {
        self.queues.get_mut(user_id).and_then(|q| q.front_mut())
    }

    fn pop_head(&mut self, user_id: &str) -> Option<PendingApproval> {
        let queue = self.queues.get_mut(user_id)?;
        let out = queue.pop_front();
        if queue.is_empty() {
            self.queues.remove(user_id);
        }
        out
    }

    /// Every parked approval, for fail-safe cleanup when the agent process
    /// is gone and the parked request ids can never be answered again.
    fn drain_all(&mut self) -> Vec<(String, PendingApproval)> {
        let mut out = Vec::new();
        for (user_id, queue) in self.queues.drain() {
            for approval in queue {
                out.push((user_id.clone(), approval));
            }
        }
        out
    }

    /// Users whose head approval has waited past the timeout.
    fn expired_heads(&self) -> Vec<String> {
        self.queues
            .iter()
            .filter_map(|(user_id, queue)| {
                queue
                    .front()
                    .filter(|a| a.created.elapsed() > APPROVAL_TIMEOUT)
                    .map(|_| user_id.clone())
            })
            .collect()
    }
}

/// The option to select when approving: `allow_once` when the agent offers
/// it, otherwise the first option, matching the `Allow` policy's choice.
fn allow_option_of(params: &Value) -> String {
    params
        .get("options")
        .and_then(|v| v.as_array())
        .and_then(|opts| {
            opts.iter()
                .find(|o| o.get("kind").and_then(|k| k.as_str()) == Some("allow_once"))
                .or_else(|| opts.first())
                .and_then(|o| o.get("optionId").and_then(|v| v.as_str()))
        })
        .unwrap_or("")
        .to_string()
}

/// User-facing presentation of one permission request: tool title plus the
/// operation arguments, truncated so one approval stays one chat message.
fn approval_summary(params: &Value) -> String {
    let title = params
        .pointer("/toolCall/title")
        .and_then(|v| v.as_str())
        .unwrap_or("unknown tool");
    let mut text = format!("🔐 Agent 请求权限：{title}");
    let raw = params.pointer("/toolCall/rawInput").map(|v| {
        if let Some(s) = v.as_str() {
            s.to_string()
        } else {
            serde_json::to_string_pretty(v).unwrap_or_default()
        }
    });
    if let Some(raw) = raw {
        let raw = raw.trim();
        if !raw.is_empty() {
            const MAX: usize = 800;
            let cut: String = raw.chars().take(MAX).collect();
            text.push_str("\n操作参数：\n");
            text.push_str(&cut);
            if raw.chars().count() > MAX {
                text.push('…');
            }
        }
    }
    text.push_str("\n\n回复「批准」放行本次操作，「拒绝」取消。");
    text
}

/// One spawned ACP agent child process.
struct AgentProcess {
    child: Child,
    /// Shared writer: ordinary requests and refusal answers both go here.
    stdin: Arc<Mutex<ChildStdin>>,
    /// Pending request id -> response channel.
    pending: Arc<Mutex<HashMap<i64, oneshot::Sender<Value>>>>,
    /// Session update notifications, drained by `poll_deliveries`.
    updates: mpsc::UnboundedReceiver<(String, Value)>,
    next_id: AtomicI64,
}

impl AgentProcess {
    /// Spawn `program args...` and perform the ACP `initialize` handshake.
    ///
    /// `approvals`, `sessions`, and `sequences` are shared with the bridge so
    /// the reader can park `Ask`-policy permission requests and present them
    /// to the IM user without round-tripping through `poll_deliveries`.
    async fn spawn(
        program: &str,
        args: &[String],
        permissions: PermissionPolicy,
        approvals: Arc<Mutex<ApprovalManager>>,
        sessions: Arc<Mutex<HashMap<String, AcpSessionEntry>>>,
        sequences: Arc<Mutex<HashMap<String, i64>>>,
    ) -> Result<Self> {
        let mut child = Command::new(program)
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .with_context(|| format!("spawn ACP agent `{program}`"))?;
        let stdin = Arc::new(Mutex::new(
            child.stdin.take().ok_or_else(|| anyhow!("no stdin"))?,
        ));
        let stdout = child.stdout.take().ok_or_else(|| anyhow!("no stdout"))?;

        let pending: Arc<Mutex<HashMap<i64, oneshot::Sender<Value>>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let (tx, updates) = mpsc::unbounded_channel();
        let pending_reader = pending.clone();
        let stdin_writer = stdin.clone();
        let stdin_reader = stdin.clone();
        let approvals_reader = approvals.clone();
        let sessions_reader = sessions.clone();
        let sequences_reader = sequences.clone();
        tokio::spawn(async move {
            let mut lines = BufReader::new(stdout).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let line = line.trim().to_string();
                if line.is_empty() {
                    continue;
                }
                let msg: Value = match serde_json::from_str(&line) {
                    Ok(v) => v,
                    Err(e) => {
                        warn!("invalid JSON from ACP agent: {e}");
                        continue;
                    }
                };
                if let Some(id) = msg.get("id").and_then(|v| v.as_i64()) {
                    if msg.get("method").is_some() {
                        // Agent-initiated request (permission/fs/terminal):
                        // answered per this account's permission policy. Under
                        // `Ask` a permission request is parked for the IM
                        // user's decision instead of being answered here.
                        let is_permission = msg.get("method").and_then(|m| m.as_str())
                            == Some("session/request_permission");
                        if is_permission && permissions == PermissionPolicy::Ask {
                            park_permission(
                                id,
                                msg.get("params").cloned().unwrap_or(Value::Null),
                                &sessions_reader,
                                &approvals_reader,
                                &sequences_reader,
                                &stdin_reader,
                            )
                            .await;
                            continue;
                        }
                        let answer = response_for(&msg, id, permissions);
                        let mut w = stdin_writer.lock().await;
                        if let Err(e) = async {
                            w.write_all(answer.to_string().as_bytes()).await?;
                            w.write_all(b"\n").await?;
                            w.flush().await
                        }
                        .await
                        {
                            warn!("failed to write ACP refusal: {e}");
                        }
                        continue;
                    }
                    if let Some(tx) = pending_reader.lock().await.remove(&id) {
                        let _ = tx.send(msg);
                    }
                    continue;
                }
                if msg.get("method").and_then(|m| m.as_str()) == Some("session/update") {
                    let session = msg
                        .pointer("/params/sessionId")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string();
                    let update = msg
                        .pointer("/params/update")
                        .cloned()
                        .unwrap_or(Value::Null);
                    let _ = tx.send((session, update));
                }
            }
        });

        let mut proc = Self {
            child,
            stdin,
            pending,
            updates,
            next_id: AtomicI64::new(1),
        };
        proc.request(
            "initialize",
            json!({
                "protocolVersion": 1,
                "clientCapabilities": {
                    "fs": {"readTextFile": false, "writeTextFile": false},
                    "terminal": false
                },
                "clientInfo": {"name": "morphlink", "version": env!("CARGO_PKG_VERSION")}
            }),
        )
        .await
        .context("ACP initialize")?;
        Ok(proc)
    }

    async fn request(&mut self, method: &str, params: Value) -> Result<Value> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        self.pending.lock().await.insert(id, tx);
        let frame = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
        {
            let mut w = self.stdin.lock().await;
            w.write_all(frame.to_string().as_bytes()).await?;
            w.write_all(b"\n").await?;
            w.flush().await?;
        }
        let resp = tokio::time::timeout(std::time::Duration::from_secs(120), rx)
            .await
            .context("ACP response timeout")?
            .map_err(|_| anyhow!("ACP agent closed the response channel"))?;
        if let Some(err) = resp.get("error") {
            return Err(anyhow!("ACP {method} failed: {err}"));
        }
        Ok(resp.get("result").cloned().unwrap_or(Value::Null))
    }
}

/// Answer an agent-initiated JSON-RPC request per the permission policy.
fn response_for(msg: &Value, id: i64, policy: PermissionPolicy) -> Value {
    let method = msg
        .get("method")
        .and_then(|m| m.as_str())
        .unwrap_or("unknown");
    if method == "session/request_permission" {
        return match policy {
            // `Auto` defers risk judgment to the agent's own auto mode; the
            // bridge still approves anything the agent surfaces anyway.
            PermissionPolicy::Allow | PermissionPolicy::Auto => {
                // ACP agents list permission options; approve by selecting
                // `allow_once` when offered, otherwise the first option.
                let option = msg
                    .pointer("/params/options")
                    .and_then(|v| v.as_array())
                    .and_then(|opts| {
                        opts.iter()
                            .find(|o| o.get("kind").and_then(|k| k.as_str()) == Some("allow_once"))
                            .or_else(|| opts.first())
                            .and_then(|o| o.get("optionId").and_then(|v| v.as_str()))
                    })
                    .unwrap_or("")
                    .to_string();
                info!("allowing agent permission request (id {id}, option {option})");
                json!({"jsonrpc": "2.0", "id": id,
                       "result": {"outcome": {"outcome": "selected", "optionId": option}}})
            }
            // `Ask` requests are parked for the IM user before this point;
            // reaching this arm is a fail-safe cancellation.
            PermissionPolicy::Deny | PermissionPolicy::Ask => {
                warn!("denying agent permission request (id {id})");
                json!({"jsonrpc": "2.0", "id": id,
                       "result": {"outcome": {"outcome": "cancelled"}}})
            }
        };
    }
    warn!("refusing unsupported agent-initiated ACP request {method} (id {id})");
    json!({"jsonrpc": "2.0", "id": id,
           "error": {"code": -32601, "message": "not supported on an IM bridge"}})
}

/// Write one permission answer to the agent: `Some(option)` selects that
/// option, `None` cancels the request. Used by the `Ask` flow once the IM
/// user has decided, and for fail-safe cancellations.
async fn write_permission_answer(stdin: &Arc<Mutex<ChildStdin>>, id: i64, option: Option<String>) {
    let answer = match option {
        Some(option) => json!({"jsonrpc": "2.0", "id": id,
               "result": {"outcome": {"outcome": "selected", "optionId": option}}}),
        None => json!({"jsonrpc": "2.0", "id": id,
               "result": {"outcome": {"outcome": "cancelled"}}}),
    };
    let mut w = stdin.lock().await;
    let written: std::io::Result<()> = async {
        w.write_all(answer.to_string().as_bytes()).await?;
        w.write_all(b"\n").await?;
        w.flush().await
    }
    .await;
    if let Err(e) = written {
        warn!("failed to write ACP permission answer: {e}");
    }
}

/// Park one `session/request_permission` for the IM user's decision under
/// the `Ask` policy. FIFO per user; only the head is presented. When the
/// session maps to no known user the request is safely cancelled instead of
/// hanging the agent forever.
async fn park_permission(
    id: i64,
    params: Value,
    sessions: &Arc<Mutex<HashMap<String, AcpSessionEntry>>>,
    approvals: &Arc<Mutex<ApprovalManager>>,
    sequences: &Arc<Mutex<HashMap<String, i64>>>,
    stdin: &Arc<Mutex<ChildStdin>>,
) {
    let session_id = params
        .get("sessionId")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let user_id = {
        let state = sessions.lock().await;
        state
            .iter()
            .find(|(_, e)| e.acp_session_id == session_id)
            .map(|(uid, _)| uid.clone())
    };
    let Some(user_id) = user_id else {
        warn!("permission request {id} for unknown ACP session {session_id}; cancelling");
        write_permission_answer(stdin, id, None).await;
        return;
    };
    let approval = PendingApproval {
        request_id: id,
        session_id,
        summary: approval_summary(&params),
        allow_option: allow_option_of(&params),
        present_sequence: None,
        presented: false,
        created: Instant::now(),
    };
    let is_head = approvals.lock().await.push(&user_id, approval);
    if is_head {
        present_head(&user_id, sessions, approvals, sequences).await;
    }
}

/// Buffer the head approval's presentation for one user. The channel ack of
/// this delivery is what flips `presented`; until then no decision counts.
async fn present_head(
    user_id: &str,
    sessions: &Arc<Mutex<HashMap<String, AcpSessionEntry>>>,
    approvals: &Arc<Mutex<ApprovalManager>>,
    sequences: &Arc<Mutex<HashMap<String, i64>>>,
) {
    let (session_id, summary) = {
        let mut mgr = approvals.lock().await;
        let Some(head) = mgr.head_mut(user_id) else {
            return;
        };
        if head.present_sequence.is_some() {
            return;
        }
        (head.session_id.clone(), head.summary.clone())
    };
    let sequence = {
        let mut seqs = sequences.lock().await;
        let next = seqs.get(user_id).copied().unwrap_or(0) + 1;
        seqs.insert(user_id.to_string(), next);
        next
    };
    {
        let mut mgr = approvals.lock().await;
        if let Some(head) = mgr.head_mut(user_id) {
            head.present_sequence = Some(sequence);
        }
    }
    let mut state = sessions.lock().await;
    if let Some(entry) = state.get_mut(user_id) {
        entry.buffer.push(BridgeDelivery::Progress {
            user_id: user_id.to_string(),
            session_id,
            sequence,
            text: summary,
            kind: Some("approval".to_string()),
            thread_id: None,
            terminal: false,
        });
    }
}

/// Per-user ACP session state. Only the session id is persisted; buffered
/// deliveries are in-memory (there is no ledger to re-fetch from).
#[derive(Default)]
struct AcpSessionEntry {
    acp_session_id: String,
    /// Buffered deliveries not yet handed to `poll_deliveries`.
    buffer: Vec<BridgeDelivery>,
    /// Whether the live agent process has confirmed this session this run.
    /// Ids restored from disk start unvalidated: the agent was respawned and
    /// may not know them until `session/load` succeeds.
    validated: bool,
}

/// ACP backend with the same surface channels use on `MorphzBridge`.
#[derive(Clone)]
pub struct AcpBridge {
    program: String,
    args: Vec<String>,
    permissions: PermissionPolicy,
    /// One child process for this (channel, account), respawned on demand.
    process: Arc<Mutex<Option<AgentProcess>>>,
    /// Per-user FIFO approval queues for the `Ask` permission policy.
    approvals: Arc<Mutex<ApprovalManager>>,
    sessions: Arc<Mutex<HashMap<String, AcpSessionEntry>>>,
    sessions_file: PathBuf,
    /// Synthetic per-user event sequence, standing in for the Morphz ledger
    /// sequence so channels can ack/retry unchanged.
    sequences: Arc<Mutex<HashMap<String, i64>>>,
}

impl AcpBridge {
    /// `agent_command` is the spawn command, e.g. `npx -y
    /// @agentclientprotocol/codex-acp` split into program + args.
    pub fn new(
        agent_command: &[String],
        account_id: &str,
        channel: &str,
        permissions: PermissionPolicy,
    ) -> Result<Self> {
        let (program, args) = agent_command
            .split_first()
            .ok_or_else(|| anyhow!("empty ACP agent command"))?;
        let sessions_file =
            crate::paths::account_state_file(channel, account_id).with_file_name(format!(
                "{}.acp-sessions.json",
                crate::paths::account_state_file(channel, account_id)
                    .file_stem()
                    .unwrap_or_default()
                    .to_string_lossy()
            ));
        let mut sessions = HashMap::new();
        if let Ok(data) = std::fs::read_to_string(&sessions_file) {
            if let Ok(map) = serde_json::from_str::<HashMap<String, String>>(&data) {
                for (uid, acp_sid) in map {
                    info!("restored ACP session mapping for {channel}/{account_id}: {uid} -> {acp_sid}");
                    sessions.insert(
                        uid,
                        AcpSessionEntry {
                            acp_session_id: acp_sid,
                            buffer: Vec::new(),
                            validated: false,
                        },
                    );
                }
            }
        }
        Ok(Self {
            program: program.clone(),
            args: args.to_vec(),
            permissions,
            process: Arc::new(Mutex::new(None)),
            approvals: Arc::new(Mutex::new(ApprovalManager::default())),
            sessions: Arc::new(Mutex::new(sessions)),
            sessions_file,
            sequences: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    /// Ensure the child agent process is running, respawning after a crash.
    async fn ensure_process(&self) -> Result<()> {
        let mut slot = self.process.lock().await;
        let alive = match slot.as_mut() {
            Some(p) => matches!(p.child.try_wait(), Ok(None)),
            None => false,
        };
        if !alive {
            if slot.is_some() {
                warn!("ACP agent process exited; respawning (sessions are lost, will recreate)");
                self.sessions.lock().await.clear();
                // Parked approvals can never be answered once the process is
                // gone; fail safe and tell each user instead of misleading.
                for (uid, _) in self.approvals.lock().await.drain_all() {
                    self.note(
                        &uid,
                        "",
                        "⚠️ Agent 进程重启，之前待审批的操作已安全取消，请重试。",
                    )
                    .await;
                }
            }
            info!(
                "spawning ACP agent: {} {}",
                self.program,
                self.args.join(" ")
            );
            *slot = Some(
                AgentProcess::spawn(
                    &self.program,
                    &self.args,
                    self.permissions,
                    self.approvals.clone(),
                    self.sessions.clone(),
                    self.sequences.clone(),
                )
                .await?,
            );
        }
        Ok(())
    }

    async fn next_sequence(&self, user_id: &str) -> i64 {
        let mut seqs = self.sequences.lock().await;
        let next = seqs.get(user_id).copied().unwrap_or(0) + 1;
        seqs.insert(user_id.to_string(), next);
        next
    }

    async fn ensure_session(&self, user_id: &str) -> Result<String> {
        let existing = self
            .sessions
            .lock()
            .await
            .get(user_id)
            .map(|e| (e.acp_session_id.clone(), e.validated));
        if let Some((sid, validated)) = existing {
            if validated && !sid.is_empty() {
                return Ok(sid);
            }
            if !sid.is_empty() {
                // Restored from disk: the agent child was respawned, so it
                // may not know this session. Load it; if the agent no longer
                // has it, drop the mapping and create a fresh one below.
                let mut guard = self.process.lock().await;
                let proc = guard
                    .as_mut()
                    .ok_or_else(|| anyhow!("ACP agent not running"))?;
                let loaded = proc
                    .request(
                        "session/load",
                        json!({
                            "sessionId": sid,
                            "cwd": std::env::current_dir()
                                .unwrap_or_else(|_| PathBuf::from("/tmp"))
                                .to_string_lossy(),
                            "mcpServers": []
                        }),
                    )
                    .await;
                match loaded {
                    Ok(_) => {
                        if let Some(entry) = self.sessions.lock().await.get_mut(user_id) {
                            entry.validated = true;
                        }
                        return Ok(sid);
                    }
                    Err(e) => {
                        warn!(
                            "ACP session/load failed for {user_id} ({e}); creating a fresh session"
                        );
                        self.sessions.lock().await.remove(user_id);
                    }
                }
            }
        }
        let mut guard = self.process.lock().await;
        let proc = guard
            .as_mut()
            .ok_or_else(|| anyhow!("ACP agent not running"))?;
        let result = proc
            .request(
                "session/new",
                json!({
                    "cwd": std::env::current_dir()
                        .unwrap_or_else(|_| PathBuf::from("/tmp"))
                        .to_string_lossy(),
                    "mcpServers": []
                }),
            )
            .await
            .context("ACP session/new")?;
        let acp_session_id = result
            .get("sessionId")
            .and_then(|v| v.as_str())
            .ok_or_else(|| anyhow!("session/new returned no sessionId"))?
            .to_string();
        info!("ACP session for {user_id}: {acp_session_id}");
        self.sessions.lock().await.insert(
            user_id.to_string(),
            AcpSessionEntry {
                acp_session_id: acp_session_id.clone(),
                buffer: Vec::new(),
                validated: true,
            },
        );
        self.save_sessions().await;
        Ok(acp_session_id)
    }

    async fn save_sessions(&self) {
        let state = self.sessions.lock().await;
        let map: HashMap<&str, &str> = state
            .iter()
            .map(|(uid, e)| (uid.as_str(), e.acp_session_id.as_str()))
            .collect();
        if let Ok(json) = serde_json::to_string_pretty(&map) {
            if let Some(parent) = self.sessions_file.parent() {
                let _ = std::fs::create_dir_all(parent);
            }
            if let Err(e) = std::fs::write(&self.sessions_file, json) {
                warn!("failed to persist ACP session mappings: {e}");
            }
        }
    }

    async fn buffer(&self, user_id: &str, delivery: BridgeDelivery) {
        let mut state = self.sessions.lock().await;
        if let Some(entry) = state.get_mut(user_id) {
            entry.buffer.push(delivery);
        }
    }

    /// Buffer one user-facing note about the approval flow.
    async fn note(&self, user_id: &str, session_id: &str, text: &str) {
        let sequence = self.next_sequence(user_id).await;
        self.buffer(
            user_id,
            BridgeDelivery::Progress {
                user_id: user_id.to_string(),
                session_id: session_id.to_string(),
                sequence,
                text: text.to_string(),
                kind: Some("approval".to_string()),
                thread_id: None,
                terminal: false,
            },
        )
        .await;
    }

    /// Apply one IM decision word to the user's head approval. It counts
    /// only when the presentation was acked as delivered; anything earlier
    /// is a blind approval and never authorizes the operation. Queues are
    /// keyed per user, so only the initiating user's own decisions apply.
    async fn handle_decision(&self, user_id: &str, approved: bool) {
        enum Head {
            Empty,
            Blind,
            Ready(PendingApproval),
        }
        let state = {
            let mut mgr = self.approvals.lock().await;
            match mgr.head(user_id) {
                None => Head::Empty,
                Some(h) if !h.presented => Head::Blind,
                Some(_) => match mgr.pop_head(user_id) {
                    Some(h) => Head::Ready(h),
                    None => Head::Empty,
                },
            }
        };
        match state {
            Head::Empty => {
                self.note(user_id, "", "当前没有待审批的操作。").await;
            }
            Head::Blind => {
                self.note(
                    user_id,
                    "",
                    "操作详情还在发送中，请收到详情后再回复「批准」或「拒绝」。",
                )
                .await;
            }
            Head::Ready(head) => {
                let stdin = {
                    let guard = self.process.lock().await;
                    guard.as_ref().map(|p| p.stdin.clone())
                };
                let Some(stdin) = stdin else {
                    // The process is gone and the request can never be
                    // answered; fail safe rather than mislead.
                    self.note(
                        user_id,
                        &head.session_id,
                        "⚠️ Agent 进程已退出，该审批已失效。",
                    )
                    .await;
                    return;
                };
                write_permission_answer(
                    &stdin,
                    head.request_id,
                    approved.then(|| head.allow_option.clone()),
                )
                .await;
                self.note(
                    user_id,
                    &head.session_id,
                    if approved {
                        "✅ 已批准，仅对本次操作有效。"
                    } else {
                        "🚫 已拒绝此次操作。"
                    },
                )
                .await;
                present_head(user_id, &self.sessions, &self.approvals, &self.sequences).await;
            }
        }
    }

    /// Safely reject the user's head approval after the timeout, then present
    /// the next one in the FIFO if any. The agent never hangs forever on an
    /// unanswered request.
    async fn expire_head(&self, user_id: &str) {
        let head = self.approvals.lock().await.pop_head(user_id);
        let Some(head) = head else {
            return;
        };
        warn!(
            "approval {} for {user_id} timed out; rejecting",
            head.request_id
        );
        let stdin = {
            let guard = self.process.lock().await;
            guard.as_ref().map(|p| p.stdin.clone())
        };
        if let Some(stdin) = stdin {
            write_permission_answer(&stdin, head.request_id, None).await;
        }
        self.note(user_id, &head.session_id, "⌛ 审批超时，已安全拒绝该操作。")
            .await;
        present_head(user_id, &self.sessions, &self.approvals, &self.sequences).await;
    }

    /// Submit one inbound IM message as an ACP prompt. Streamed chunks and
    /// the final reply are delivered later through `poll_deliveries`. Unlike
    /// the Morphz backend there is no thread announcement: execution threads
    /// are a Morphz Runtime concept, and ACP agents have no equivalent, so
    /// the bridge does not invent one.
    pub async fn submit_message(
        &self,
        user_id: &str,
        text: &str,
        _attachments: Vec<MessageAttachment>,
    ) -> Result<SubmitReceipt> {
        // Under `Ask`, a whole-message decision word drives the pending
        // approval instead of reaching the agent as a prompt. Everything
        // else stays an ordinary message.
        if self.permissions == PermissionPolicy::Ask {
            if let Some(approved) = approval_decision(text) {
                self.handle_decision(user_id, approved).await;
                return Ok(SubmitReceipt {
                    client_message_id: format!("acp-{}", uuid::Uuid::new_v4()),
                    event_id: None,
                });
            }
        }
        self.ensure_process().await?;
        let session_id = self.ensure_session(user_id).await?;

        // Run the prompt in a task; the streamed text arrives as
        // session/update notifications and is routed into the buffer by
        // poll_deliveries. Only a hard failure needs a delivery of its own.
        let process = self.process.clone();
        let sessions = self.sessions.clone();
        let sequences = self.sequences.clone();
        let uid = user_id.to_string();
        let sid = session_id.clone();
        let prompt = text.to_string();
        tokio::spawn(async move {
            let result = {
                let mut guard = process.lock().await;
                match guard.as_mut() {
                    Some(proc) => {
                        proc.request(
                            "session/prompt",
                            json!({
                                "sessionId": sid,
                                "prompt": [{"type": "text", "text": prompt}]
                            }),
                        )
                        .await
                    }
                    None => Err(anyhow!("ACP agent not running")),
                }
            };
            if let Err(e) = result {
                let seq = {
                    let mut seqs = sequences.lock().await;
                    let next = seqs.get(&uid).copied().unwrap_or(0) + 1;
                    seqs.insert(uid.clone(), next);
                    next
                };
                let mut state = sessions.lock().await;
                if let Some(entry) = state.get_mut(&uid) {
                    entry.buffer.push(BridgeDelivery::RuntimeError {
                        user_id: uid.clone(),
                        session_id: sid.clone(),
                        sequence: seq,
                        error: e.to_string(),
                        reply_context: ReplyContext::Latest,
                    });
                }
            }
        });
        Ok(SubmitReceipt {
            client_message_id: format!("acp-{}", uuid::Uuid::new_v4()),
            event_id: None,
        })
    }

    /// Drain buffered deliveries for every known user. Mirrors
    /// `MorphzBridge::poll_deliveries` so channel loops stay unchanged.
    pub async fn poll_deliveries(&self) -> Result<Vec<BridgeDelivery>> {
        // Expired head approvals are safely rejected first, so the agent
        // never parks forever on an unanswered request.
        if self.permissions == PermissionPolicy::Ask {
            let expired = self.approvals.lock().await.expired_heads();
            for user_id in expired {
                self.expire_head(&user_id).await;
            }
        }
        // Move fresh session/update notifications into per-user buffers first.
        let mut routed: Vec<(String, Value)> = Vec::new();
        {
            let mut guard = self.process.lock().await;
            if let Some(proc) = guard.as_mut() {
                while let Ok((acp_sid, update)) = proc.updates.try_recv() {
                    routed.push((acp_sid, update));
                }
            }
        }
        for (acp_sid, update) in routed {
            self.route_update(&acp_sid, update).await;
        }

        let mut out = Vec::new();
        let mut state = self.sessions.lock().await;
        for entry in state.values_mut() {
            out.extend(entry.buffer.drain(..));
        }
        Ok(out)
    }

    /// Convert one ACP session/update into a bridge delivery.
    async fn route_update(&self, acp_session_id: &str, update: Value) {
        let kind = update
            .get("sessionUpdate")
            .and_then(|v| v.as_str())
            .unwrap_or("");
        let user_id = {
            let state = self.sessions.lock().await;
            match state
                .iter()
                .find(|(_, e)| e.acp_session_id == acp_session_id)
            {
                Some((uid, _)) => uid.clone(),
                None => return,
            }
        };
        let sequence = self.next_sequence(&user_id).await;
        let sid = acp_session_id.to_string();
        let delivery = match kind {
            "agent_message_chunk" => {
                let text = update
                    .pointer("/content/text")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                if text.is_empty() {
                    None
                } else {
                    let final_answer = update
                        .pointer("/_meta/codex/phase")
                        .and_then(|v| v.as_str())
                        == Some("final_answer");
                    if final_answer {
                        Some(BridgeDelivery::Reply {
                            user_id: user_id.clone(),
                            session_id: sid,
                            sequence,
                            text,
                            attachments: Vec::new(),
                            reply_context: ReplyContext::Latest,
                        })
                    } else {
                        Some(BridgeDelivery::Progress {
                            user_id: user_id.clone(),
                            session_id: sid.clone(),
                            sequence,
                            text,
                            kind: Some("chunk".to_string()),
                            thread_id: Some(sid),
                            terminal: false,
                        })
                    }
                }
            }
            "tool_call" | "tool_call_update" => {
                let title = update
                    .get("title")
                    .and_then(|v| v.as_str())
                    .unwrap_or("tool");
                let status = update
                    .get("status")
                    .and_then(|v| v.as_str())
                    .unwrap_or("running");
                Some(BridgeDelivery::Progress {
                    user_id: user_id.clone(),
                    session_id: sid.clone(),
                    sequence,
                    text: format!("🔧 {title} {status}"),
                    kind: Some("trace".to_string()),
                    thread_id: Some(sid),
                    terminal: false,
                })
            }
            _ => None,
        };
        if let Some(d) = delivery {
            self.buffer(&user_id, d).await;
        }
    }

    /// Delivery ack: ACP deliveries live only in memory, so for ordinary
    /// deliveries an ack is a no-op. Under `Ask` it has one real job: a
    /// delivered approval presentation flips `presented`, which is what
    /// unlocks decisions — anything the user sent before seeing the
    /// operation was necessarily blind and never counts.
    pub async fn ack_delivered(&self, user_id: &str, _session_id: &str, sequence: i64) -> Result<()> {
        if self.permissions != PermissionPolicy::Ask {
            return Ok(());
        }
        let mut mgr = self.approvals.lock().await;
        if let Some(head) = mgr.head_mut(user_id) {
            if head.present_sequence == Some(sequence) {
                head.presented = true;
            }
        }
        Ok(())
    }

    /// Same contract as `MorphzBridge::quarantine_delivery`. ACP has no durable
    /// delivery ledger, so quarantining records the permanent loss without
    /// incorrectly marking an approval presentation as delivered.
    pub async fn quarantine_delivery(
        &self,
        user_id: &str,
        _session_id: &str,
        sequence: i64,
        reason_class: &str,
    ) -> Result<()> {
        warn!("ACP delivery for {user_id} seq {sequence} was quarantined ({reason_class}) and cannot be replayed (no ledger)");
        Ok(())
    }

    /// Same contract as `MorphzBridge::retry_delivery`. There is no ledger to
    /// re-fetch from: a drained delivery the channel failed to send cannot be
    /// requeued, so the loss is logged loudly instead of silently dropped.
    pub async fn retry_delivery(&self, user_id: &str, _session_id: &str, sequence: i64) -> Result<()> {
        warn!("ACP delivery for {user_id} seq {sequence} failed to send and cannot be requeued (no ledger); the user missed one message this run");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_agent_command_is_rejected() {
        assert!(AcpBridge::new(&[], "acct", "wechat", PermissionPolicy::Allow).is_err());
    }

    #[test]
    fn allow_policy_selects_allow_once_option() {
        let msg = json!({
            "method": "session/request_permission",
            "params": {"options": [
                {"optionId": "reject-1", "kind": "reject_once"},
                {"optionId": "allow-1", "kind": "allow_once"},
                {"optionId": "allow-always", "kind": "allow_always"}
            ]}
        });
        let answer = response_for(&msg, 7, PermissionPolicy::Allow);
        assert_eq!(
            answer.pointer("/result/outcome/outcome"),
            Some(&Value::String("selected".to_string()))
        );
        assert_eq!(
            answer.pointer("/result/outcome/optionId"),
            Some(&Value::String("allow-1".to_string()))
        );
        // No options at all still approves with an empty option id.
        let bare = response_for(
            &json!({"method": "session/request_permission"}),
            8,
            PermissionPolicy::Allow,
        );
        assert_eq!(
            bare.pointer("/result/outcome/outcome"),
            Some(&Value::String("selected".to_string()))
        );
    }

    #[test]
    fn deny_policy_cancels_and_other_methods_error() {
        let permission = response_for(
            &json!({"method": "session/request_permission"}),
            7,
            PermissionPolicy::Deny,
        );
        assert_eq!(
            permission.pointer("/result/outcome/outcome"),
            Some(&Value::String("cancelled".to_string()))
        );
        let fs = response_for(
            &json!({"method": "fs/read_text_file"}),
            8,
            PermissionPolicy::Allow,
        );
        assert!(fs.get("error").is_some());
    }

    #[test]
    fn ask_and_auto_response_arms_are_fail_safe() {
        // Ask requests are parked before response_for; reaching this arm
        // means something escaped the parking path, so cancel rather than
        // silently approve.
        let parked_escapee = response_for(
            &json!({"method": "session/request_permission"}),
            9,
            PermissionPolicy::Ask,
        );
        assert_eq!(
            parked_escapee.pointer("/result/outcome/outcome"),
            Some(&Value::String("cancelled".to_string()))
        );
        // Auto approves whatever the agent surfaces, same as Allow.
        let auto = response_for(
            &json!({"method": "session/request_permission"}),
            10,
            PermissionPolicy::Auto,
        );
        assert_eq!(
            auto.pointer("/result/outcome/outcome"),
            Some(&Value::String("selected".to_string()))
        );
    }

    #[test]
    fn decision_words_cover_only_exact_approvals_and_rejections() {
        for word in ["批准", "同意", "yes", " YES ", "Yes"] {
            assert_eq!(approval_decision(word), Some(true), "{word}");
        }
        for word in ["拒绝", "不同意", "no", " NO ", "No"] {
            assert_eq!(approval_decision(word), Some(false), "{word}");
        }
        for other in ["批准吧", "好的", "ok", "", "approve"] {
            assert_eq!(approval_decision(other), None, "{other}");
        }
    }

    fn pending(id: i64, presented: bool) -> PendingApproval {
        PendingApproval {
            request_id: id,
            session_id: format!("s{id}"),
            summary: format!("approval {id}"),
            allow_option: "allow-1".to_string(),
            present_sequence: Some(id * 10),
            presented,
            created: Instant::now(),
        }
    }

    #[test]
    fn fifo_only_the_head_is_visible_per_user() {
        let mut mgr = ApprovalManager::default();
        assert!(mgr.push("u", pending(1, true)));
        assert!(!mgr.push("u", pending(2, true)));
        assert_eq!(mgr.head("u").map(|h| h.request_id), Some(1));
        // Another user's queue is independent: only the initiator's own
        // decisions exist, and a second user's queue starts empty.
        assert!(mgr.head("v").is_none());
        assert!(mgr.push("v", pending(3, true)));
        assert_eq!(mgr.head("v").map(|h| h.request_id), Some(3));
        assert_eq!(mgr.pop_head("u").map(|h| h.request_id), Some(1));
        assert_eq!(mgr.head("u").map(|h| h.request_id), Some(2));
        assert_eq!(mgr.pop_head("u").map(|h| h.request_id), Some(2));
        assert!(mgr.head("u").is_none());
        assert_eq!(mgr.head("v").map(|h| h.request_id), Some(3));
    }

    #[test]
    fn blind_head_blocks_decisions_until_presented() {
        // presented=false is the flag handle_decision checks; a decision
        // arriving before the presentation was acked never pops the head.
        let mut mgr = ApprovalManager::default();
        mgr.push("u", pending(1, false));
        let head = mgr.head("u").unwrap();
        assert!(!head.presented);
        mgr.head_mut("u").unwrap().presented = true;
        assert!(mgr.head("u").unwrap().presented);
    }

    #[test]
    fn only_expired_heads_are_reported_for_timeout() {
        let mut mgr = ApprovalManager::default();
        let mut stale = pending(1, true);
        stale.created = Instant::now() - APPROVAL_TIMEOUT - Duration::from_secs(1);
        let stale_created = stale.created;
        mgr.push("u", stale);
        // A non-head entry past the timeout still waits: only the visible
        // head is ever timed out.
        let mut stale_behind = pending(2, true);
        stale_behind.created = stale_created;
        mgr.push("u", stale_behind);
        mgr.push("v", pending(3, true));
        assert_eq!(mgr.expired_heads(), vec!["u".to_string()]);
    }

    #[test]
    fn drain_all_clears_every_queue_for_process_respawn() {
        let mut mgr = ApprovalManager::default();
        mgr.push("u", pending(1, true));
        mgr.push("u", pending(2, true));
        mgr.push("v", pending(3, true));
        let drained = mgr.drain_all();
        assert_eq!(drained.len(), 3);
        assert!(mgr.head("u").is_none() && mgr.head("v").is_none());
    }
}
