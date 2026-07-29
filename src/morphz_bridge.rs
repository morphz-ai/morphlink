use anyhow::{anyhow, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::PathBuf;
use tracing::{info, warn};

/// Morphz API 桥接器（trusted_gateway 模式）
/// 每个微信用户映射为独立的 Morphz Principal，各自拥有独立 Session 和对话上下文。
/// Session 映射持久化到磁盘，重启后复用已有 session，不会每次 start 都新建。
pub struct MorphzBridge {
    client: reqwest::Client,
    base_url: String,
    token: String,
    /// user_id -> (session_id, last_sequence)
    sessions: HashMap<String, (String, i64)>,
    /// How long to wait for AI reply before giving up (seconds).
    timeout_secs: u64,
    /// Persistent session mapping file (user_id -> session_id + cursor).
    sessions_file: PathBuf,
}

#[derive(Serialize)]
struct CreateSessionRequest {
    title: String,
}

#[derive(Serialize)]
struct SendMessageRequest {
    text: String,
    client_message_id: String,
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

#[derive(Serialize, Deserialize)]
struct SessionEntry {
    session_id: String,
    cursor: i64,
}

/// A reply from the AI, potentially containing file attachments.
pub struct BridgeReply {
    pub text: String,
    /// Local file paths extracted from [file:...] markers in the reply.
    pub attachments: Vec<String>,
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

impl MorphzBridge {
    pub fn new(base_url: &str, token: &str, timeout_secs: u64) -> Self {
        let sessions_file = dirs::home_dir()
            .map(|h| h.join(".wechatbot").join("morphlink_sessions.json"))
            .unwrap_or_else(|| PathBuf::from("morphlink_sessions.json"));

        // Load persisted session mappings so restarts reuse existing sessions.
        let mut sessions = HashMap::new();
        if let Ok(data) = std::fs::read_to_string(&sessions_file) {
            if let Ok(map) = serde_json::from_str::<HashMap<String, SessionEntry>>(&data) {
                for (uid, entry) in map {
                    info!("restored session mapping: {} -> {} (cursor={})", uid, entry.session_id, entry.cursor);
                    sessions.insert(uid, (entry.session_id, entry.cursor));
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
            sessions,
            timeout_secs,
            sessions_file,
        }
    }

    /// Persist the user_id -> (session_id, cursor) mapping to disk.
    fn save_sessions(&self) {
        let map: HashMap<&String, SessionEntry> = self
            .sessions
            .iter()
            .map(|(uid, (sid, cursor))| (uid, SessionEntry { session_id: sid.clone(), cursor: *cursor }))
            .collect();
        if let Ok(json) = serde_json::to_string_pretty(&map) {
            if let Err(e) = std::fs::write(&self.sessions_file, json) {
                warn!("failed to persist session mappings: {}", e);
            }
        }
    }

    fn auth_bearer(&self) -> String {
        format!("Bearer {}", self.token)
    }

    /// 确保指定微信用户有对应的 Morphz Session（按 principal 隔离）。
    /// 优先复用持久化的 session；如果服务端已不存在则自动重建。
    async fn ensure_session(&mut self, user_id: &str) -> Result<String> {
        if let Some((session_id, _)) = self.sessions.get(user_id) {
            return Ok(session_id.clone());
        }
        self.create_session(user_id).await
    }

    /// 强制创建新 session 并持久化。
    async fn create_session(&mut self, user_id: &str) -> Result<String> {
        let req = CreateSessionRequest {
            title: format!("WeChat: {}", user_id),
        };

        let body = serde_json::to_string(&req).unwrap();
        info!("POST {}/api/sessions (principal: {})", self.base_url, user_id);
        let resp = self
            .client
            .post(format!("{}/api/sessions", self.base_url))
            .header("Authorization", self.auth_bearer())
            .header("Content-Type", "application/json")
            .header("X-Morphz-Principal", user_id)
            .header("X-Morphz-Principal-Name", user_id)
            .body(body)
            .send()
            .await?;

        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        info!("create session response: {} {}", status, &text[..text.len().min(200)]);
        if !status.is_success() {
            return Err(anyhow!("create session failed: {} {}", status, text));
        }

        let session: SessionResponse = serde_json::from_str(&text)
            .map_err(|e| anyhow!("parse session response failed: {} | body: {}", e, text))?;
        info!("Morphz Session for {}: {}", user_id, session.id);
        self.sessions.insert(user_id.to_string(), (session.id.clone(), 0));
        self.save_sessions();
        Ok(session.id)
    }

    /// 发送消息到 Morphz API 并等待 AI 回复（按 user_id 路由到对应 principal/session）
    pub async fn ask(&mut self, user_id: &str, text: &str) -> Result<BridgeReply> {
        let session_id = self.ensure_session(user_id).await?;
        let client_msg_id = format!("morphlink-{}", uuid::Uuid::new_v4());

        let req = SendMessageRequest {
            text: text.to_string(),
            client_message_id: client_msg_id,
        };

        let send_body = serde_json::to_string(&req).unwrap();
        let send_url = format!("{}/api/sessions/{}/messages", self.base_url, session_id);
        let resp = self
            .client
            .post(&send_url)
            .header("Authorization", self.auth_bearer())
            .header("Content-Type", "application/json")
            .header("X-Morphz-Principal", user_id)
            .header("X-Morphz-Principal-Name", user_id)
            .body(send_body)
            .send()
            .await?;

        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            // Session may have been removed server-side (404), or the
            // principal changed (e.g. token switch) and no longer participates
            // in the old session (403).  Recreate and retry once.
            if status.as_u16() == 404 || status.as_u16() == 403 {
                warn!("session {} inaccessible ({}), recreating for {}", session_id, status, user_id);
                self.create_session(user_id).await?;
                // Retry with the fresh session.
                return Box::pin(self.ask(user_id, text)).await;
            }
            return Err(anyhow!("send message failed: {} {}", status, body));
        }

        let mut last_seq = self.sessions.get(user_id).map(|(_, s)| *s).unwrap_or(0);

        // Drain stale events so we only poll for replies generated after this
        // message.  Without this, a late reply from a previous (timed-out)
        // message would be returned as the reply to the current message.
        loop {
            let drain_url = format!(
                "{}/api/sessions/{}/events?after_sequence={}&limit=200",
                self.base_url, session_id, last_seq
            );
            let drain_resp = self
                .client
                .get(&drain_url)
                .header("Authorization", self.auth_bearer())
                .header("X-Morphz-Principal", user_id)
                .header("X-Morphz-Principal-Name", user_id)
                .send()
                .await?;
            if !drain_resp.status().is_success() {
                break;
            }
            let drain_events: EventsResponse = drain_resp.json().await?;
            if drain_events.events.is_empty() {
                break;
            }
            for event in &drain_events.events {
                last_seq = last_seq.max(event.sequence);
            }
        }

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(self.timeout_secs);
        loop {
            if std::time::Instant::now() > deadline {
                return Ok(BridgeReply { text: "AI timeout".to_string(), attachments: vec![] });
            }

            let events_url = format!(
                "{}/api/sessions/{}/events?after_sequence={}&limit=200",
                self.base_url, session_id, last_seq
            );

            let resp = self
                .client
                .get(&events_url)
                .header("Authorization", self.auth_bearer())
                .header("X-Morphz-Principal", user_id)
                .header("X-Morphz-Principal-Name", user_id)
                .send()
                .await?;

            if !resp.status().is_success() {
                tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                continue;
            }

            let events_resp: EventsResponse = resp.json().await?;

            for event in events_resp.events {
                last_seq = last_seq.max(event.sequence);

                match event.topic.as_str() {
                    "chat/reply" => {
                        // 持久化游标
                        if let Some(entry) = self.sessions.get_mut(user_id) {
                            entry.1 = last_seq;
                        }
                        self.save_sessions();
                        let raw = event
                            .payload
                            .get("text")
                            .and_then(|v| v.as_str())
                            .unwrap_or("(empty)");
                        let (text, attachments) = extract_attachments(raw);
                        return Ok(BridgeReply { text, attachments });
                    }
                    "chat/no_reply" => {
                        if let Some(entry) = self.sessions.get_mut(user_id) {
                            entry.1 = last_seq;
                        }
                        self.save_sessions();
                        return Ok(BridgeReply { text: "(no reply)".to_string(), attachments: vec![] });
                    }
                    "chat/runtime_error" => {
                        if let Some(entry) = self.sessions.get_mut(user_id) {
                            entry.1 = last_seq;
                        }
                        self.save_sessions();
                        let err = event
                            .payload
                            .get("error")
                            .and_then(|v| v.as_str())
                            .unwrap_or("unknown");
                        warn!("runtime error: {}", err);
                        return Ok(BridgeReply { text: format!("error: {}", err), attachments: vec![] });
                    }
                    _ => {}
                }
            }

            // 更新游标（即使没有终态事件）
            if let Some(entry) = self.sessions.get_mut(user_id) {
                entry.1 = last_seq;
            }

            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        }
    }
}
