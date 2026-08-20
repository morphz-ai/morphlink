use anyhow::{anyhow, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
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

/// Receipt returned as soon as Morphz has durably accepted the user message.
pub struct SubmitReceipt {
    pub client_message_id: String,
    pub event_id: Option<String>,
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

        Ok(deliveries)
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
    use super::{account_state_file, extract_attachments, restore_session_entry, SessionEntry};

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
}
