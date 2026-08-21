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
//!   `"permissions": "deny"` in backends.json opts out. fs/terminal methods
//!   stay unsupported on an IM bridge.
//!
//! Wire format: newline-delimited JSON-RPC 2.0 on the child's stdin/stdout.

use anyhow::{anyhow, Context as _, Result};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::{mpsc, oneshot, Mutex};
use tracing::{info, warn};

use crate::morphz_bridge::{BridgeDelivery, MessageAttachment, SubmitReceipt};

/// How the bridge answers agent-initiated `session/request_permission`
/// requests. `Allow` is the default: the user deliberately pointed this
/// account at an ACP agent, and a denied coding agent is reduced to chat.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum PermissionPolicy {
    #[default]
    Allow,
    Deny,
}

impl PermissionPolicy {
    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "allow" => Some(Self::Allow),
            "deny" => Some(Self::Deny),
            _ => None,
        }
    }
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
    async fn spawn(program: &str, args: &[String], permissions: PermissionPolicy) -> Result<Self> {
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
                        // answer per this account's permission policy.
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
            PermissionPolicy::Allow => {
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
            PermissionPolicy::Deny => {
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
            }
            info!(
                "spawning ACP agent: {} {}",
                self.program,
                self.args.join(" ")
            );
            *slot = Some(AgentProcess::spawn(&self.program, &self.args, self.permissions).await?);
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

    /// Submit one inbound IM message as an ACP prompt. The announcement,
    /// progress, and the final reply are delivered later through
    /// `poll_deliveries`, same as the Morphz backend.
    pub async fn submit_message(
        &self,
        user_id: &str,
        text: &str,
        _attachments: Vec<MessageAttachment>,
    ) -> Result<SubmitReceipt> {
        self.ensure_process().await?;
        let session_id = self.ensure_session(user_id).await?;

        // Announce the background work immediately. The Morphz backend gets
        // this from the Runtime's first chat/progress event; ACP agents do
        // not announce themselves, so the bridge emits it here.
        let sequence = self.next_sequence(user_id).await;
        self.buffer(
            user_id,
            BridgeDelivery::Progress {
                user_id: user_id.to_string(),
                session_id: session_id.clone(),
                sequence,
                text: "⏳ 已启动执行线程，处理中…".to_string(),
                kind: Some("announce".to_string()),
                thread_id: Some(session_id.clone()),
                terminal: false,
            },
        )
        .await;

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

    /// Delivery ack: ACP deliveries live only in memory, so an ack is a
    /// no-op. Kept for channel-loop compatibility.
    pub async fn ack_delivered(&self, _user_id: &str, _session_id: &str, _sequence: i64) {}

    /// Same contract as `MorphzBridge::retry_delivery`. There is no ledger to
    /// re-fetch from: a drained delivery the channel failed to send cannot be
    /// requeued, so the loss is logged loudly instead of silently dropped.
    pub async fn retry_delivery(&self, user_id: &str, _session_id: &str, sequence: i64) {
        warn!("ACP delivery for {user_id} seq {sequence} failed to send and cannot be requeued (no ledger); the user missed one message this run");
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
}
