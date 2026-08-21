//! The agent backend seam: channels talk to either the Morphz HTTP gateway
//! or an ACP agent process through one enum with the four operations the
//! channel delivery loops already use.
//!
//! [`BridgeDelivery`] is the shared delivery type, so channel sending code
//! (`deliver_to_*`, ack/retry) compiles unchanged against either backend.

use anyhow::Result;

use crate::acp_bridge::AcpBridge;
use crate::morphz_bridge::{BridgeDelivery, MessageAttachment, MorphzBridge, SubmitReceipt};

/// Resolve the ACP spawn command for one account: per-account config first,
/// then the global env fallback.
pub(crate) fn acp_agent_command_for(channel: &str, account_id: &str) -> Option<String> {
    if let Some(command) = per_account_agent_command(channel, account_id) {
        return Some(command);
    }
    std::env::var("MORPHLINK_ACP_AGENT")
        .ok()
        .filter(|c| !c.trim().is_empty())
}

fn per_account_agent_command(channel: &str, account_id: &str) -> Option<String> {
    let path = crate::paths::morphlink_home().join("backends.json");
    let data = std::fs::read_to_string(path).ok()?;
    parse_backend_config(&data, channel, account_id)
}

/// Parse `backends.json`: `{"accounts": {"<channel>/<account>"|"<account>": {"agent": "..."} | "..."}}`.
/// The channel-qualified key wins over the bare account key.
fn parse_backend_config(data: &str, channel: &str, account_id: &str) -> Option<String> {
    let v: serde_json::Value = serde_json::from_str(data).ok()?;
    let accounts = v.get("accounts")?;
    let entry = accounts
        .get(format!("{channel}/{account_id}"))
        .or_else(|| accounts.get(account_id))?;
    let command = entry
        .get("agent")
        .and_then(|a| a.as_str())
        .or_else(|| entry.as_str())?
        .trim();
    if command.is_empty() {
        None
    } else {
        Some(command.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::parse_backend_config;

    #[test]
    fn per_account_entry_selects_acp_only_for_that_account() {
        let data = r#"{"accounts":{"wechat/alice@im.wechat":{"agent":"npx -y codex-acp"}}}"#;
        assert_eq!(
            parse_backend_config(data, "wechat", "alice@im.wechat").as_deref(),
            Some("npx -y codex-acp")
        );
        assert_eq!(parse_backend_config(data, "wechat", "bob@im.wechat"), None);
        assert_eq!(
            parse_backend_config(data, "telegram", "alice@im.wechat"),
            None
        );
    }

    #[test]
    fn channel_qualified_key_wins_over_bare_key() {
        let data =
            r#"{"accounts":{"bot-1":"bare-cmd","telegram/bot-1":{"agent":"qualified-cmd"}}}"#;
        assert_eq!(
            parse_backend_config(data, "telegram", "bot-1").as_deref(),
            Some("qualified-cmd")
        );
        assert_eq!(
            parse_backend_config(data, "discord", "bot-1").as_deref(),
            Some("bare-cmd")
        );
    }

    #[test]
    fn malformed_or_empty_config_falls_back() {
        assert_eq!(parse_backend_config("not json", "wechat", "a"), None);
        assert_eq!(parse_backend_config("{}", "wechat", "a"), None);
        assert_eq!(
            parse_backend_config(r#"{"accounts":{"wechat/a":{"agent":"  "}}}"#, "wechat", "a"),
            None
        );
    }
}

/// Which agent backend serves a channel account.
#[derive(Clone)]
pub enum Backend {
    Morphz(MorphzBridge),
    Acp(AcpBridge),
}

impl Backend {
    /// Build the backend for one channel account. Default is the Morphz HTTP
    /// gateway. Per-account ACP selection lives in `~/.morphlink/backends.json`:
    ///
    /// ```json
    /// { "accounts": { "wechat/o9cq80@im.wechat": { "agent": "npx -y @agentclientprotocol/codex-acp" } } }
    /// ```
    ///
    /// A `<channel>/<account_id>` key (or bare `<account_id>`) with an agent
    /// spawn command makes only that account use the ACP agent process; every
    /// other account stays on Morphz. The global `MORPHLINK_ACP_AGENT` env
    /// remains as a fallback that switches every account. `url`/`token`/
    /// `timeout` are ignored in ACP mode.
    pub fn for_account(
        url: &str,
        token: &str,
        timeout: u64,
        account_id: &str,
        channel: &str,
    ) -> Result<Self> {
        match acp_agent_command_for(channel, account_id) {
            Some(command) => {
                let words: Vec<String> = command.split_whitespace().map(str::to_string).collect();
                Ok(Backend::Acp(AcpBridge::new(&words, account_id, channel)?))
            }
            None => Ok(Backend::Morphz(MorphzBridge::new(
                url, token, timeout, account_id, channel,
            ))),
        }
    }

    /// Submit one inbound IM message to the agent.
    pub async fn submit_message(
        &self,
        user_id: &str,
        text: &str,
        attachments: Vec<MessageAttachment>,
    ) -> Result<SubmitReceipt> {
        match self {
            Backend::Morphz(b) => b.submit_message(user_id, text, attachments).await,
            Backend::Acp(b) => b.submit_message(user_id, text, attachments).await,
        }
    }

    /// Poll the backend once for outbound deliveries.
    pub async fn poll_deliveries(&self) -> Result<Vec<BridgeDelivery>> {
        match self {
            Backend::Morphz(b) => b.poll_deliveries().await,
            Backend::Acp(b) => b.poll_deliveries().await,
        }
    }

    /// Confirm the channel delivered the event.
    pub async fn ack_delivered(&self, user_id: &str, session_id: &str, sequence: i64) {
        match self {
            Backend::Morphz(b) => b.ack_delivered(user_id, session_id, sequence).await,
            Backend::Acp(b) => b.ack_delivered(user_id, session_id, sequence).await,
        }
    }

    /// Rewind after a failed channel send so the event is delivered again.
    pub async fn retry_delivery(&self, user_id: &str, session_id: &str, sequence: i64) {
        match self {
            Backend::Morphz(b) => b.retry_delivery(user_id, session_id, sequence).await,
            Backend::Acp(b) => b.retry_delivery(user_id, session_id, sequence).await,
        }
    }
}
