//! WeChat channel adapter. Everything in this file is WeChat-specific:
//! QR login, account discovery in `~/.wechatbot/`, bot event wiring, text/media
//! sending, and the typing-indicator controller.
//!
//! The Morphz-facing delivery contract stays in `crate::morphz_bridge`.

use anyhow::Result;
use base64::Engine as _;
use qrcode::{render::unicode, QrCode};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::{mpsc, Mutex};
use tokio::task::JoinHandle;
use tracing::{error, info, warn};
use wechatbot::{BotOptions, IncomingMessage, SendContent, WeChatBot};

use crate::morphz_bridge::{self, BridgeDelivery, MessageAttachment, MorphzBridge};

/// Login a new WeChat account by scanning a QR code in the terminal.
pub async fn login() -> Result<()> {
    let cred_path = new_account_cred_path();
    info!("login new account -> {}", cred_path.display());

    let mut opts = terminal_qr_options();
    opts.cred_path = Some(cred_path.to_string_lossy().to_string());
    let bot = WeChatBot::new(opts);

    println!("Login new WeChat account (scan QR in terminal)...");
    let creds = bot.login(true).await?;
    println!("\n✅ Logged in as: {}", creds.user_id);
    println!("   Credentials: {}", cred_path.display());
    Ok(())
}

/// Run one WeChat bot account against Morphz until the bot stops.
///
/// The account owns exactly one ingress submitter and one delivery consumer;
/// submission never waits for Agent replies and delivery never blocks ingress.
pub async fn run_account(
    cred_path: PathBuf,
    url: String,
    token: String,
    timeout: u64,
) -> Result<()> {
    let name = cred_path
        .file_name()
        .unwrap_or_default()
        .to_string_lossy()
        .to_string();
    info!("[{}] starting bot...", name);

    let mut opts = terminal_qr_options();
    opts.cred_path = Some(cred_path.to_string_lossy().to_string());
    let bot = WeChatBot::new(opts);

    let creds = match bot.login(false).await {
        Ok(creds) => creds,
        Err(e) => {
            error!("[{}] login failed: {}", name, e);
            return Ok(());
        }
    };
    let wechat_account_id = creds.user_id.clone();
    println!("✅ [{}] WeChat connected as {}!", name, wechat_account_id);

    let (tx, mut rx) = mpsc::channel::<IncomingMessage>(100);

    let name_for_closure = name.clone();
    bot.on_message(Box::new(move |msg| {
        let has_media = !msg.images.is_empty()
            || !msg.files.is_empty()
            || !msg.videos.is_empty()
            || !msg.voices.is_empty();
        if msg.text.trim().is_empty() && !has_media {
            return;
        }
        println!("\n[{}] {}: {}", name_for_closure, msg.user_id, msg.text);
        let _ = tx.try_send(msg.clone());
    }))
    .await;

    let bot = Arc::new(bot);
    let bridge = MorphzBridge::new(&url, &token, timeout, &wechat_account_id);
    let typing_ctrl = TypingController::new(bot.clone());

    // One authoritative event consumer owns every Morphz Session cursor for this
    // WeChat account. It runs independently from message submission, so an Agent
    // reply never blocks the next inbound message.
    let bot_for_delivery = bot.clone();
    let bridge_for_delivery = bridge.clone();
    let account_for_delivery = wechat_account_id.clone();
    let typing_for_delivery = typing_ctrl.clone();
    tokio::spawn(async move {
        loop {
            match bridge_for_delivery.poll_deliveries().await {
                Ok(deliveries) => {
                    for delivery in deliveries {
                        deliver_to_wechat(
                            &bot_for_delivery,
                            &account_for_delivery,
                            delivery,
                            &typing_for_delivery,
                        )
                        .await;
                    }
                }
                Err(e) => warn!("morphz event poll error: {}", e),
            }
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        }
    });

    // Preserve inbound ordering, but wait only for attachment download and the
    // short HTTP acceptance response. Never wait for model execution here.
    let bot_for_submit = bot.clone();
    let typing_for_submit = typing_ctrl.clone();
    tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            typing_for_submit.start_typing(&msg.user_id).await;

            // Download any media attachments (images, files, videos, voices)
            let mut attachments: Vec<MessageAttachment> = Vec::new();
            let mut push_if_ok = |data: Vec<u8>, name: String, mime: String| {
                if data.len() > 20 * 1024 * 1024 {
                    warn!(
                        "skipping oversized attachment {} ({} bytes)",
                        name,
                        data.len()
                    );
                    return;
                }
                if attachments.len() >= 8 {
                    warn!("skipping attachment {} (max 8 per message)", name);
                    return;
                }
                attachments.push(MessageAttachment {
                    name,
                    media_type: mime,
                    data_base64: base64::engine::general_purpose::STANDARD.encode(&data),
                });
            };

            for (i, img) in msg.images.iter().enumerate() {
                if let Some(ref media) = img.media {
                    match bot_for_submit
                        .download_raw(media, img.aes_key.as_deref())
                        .await
                    {
                        Ok(data) => {
                            let name = if msg.images.len() == 1 {
                                "image.jpg".to_string()
                            } else {
                                format!("image_{}.jpg", i + 1)
                            };
                            push_if_ok(data, name, "image/jpeg".to_string());
                        }
                        Err(e) => warn!("failed to download image {}: {}", i + 1, e),
                    }
                }
            }
            for file in &msg.files {
                if let Some(ref media) = file.media {
                    match bot_for_submit.download_raw(media, None).await {
                        Ok(data) => {
                            let name = file.file_name.clone().unwrap_or_else(|| "file.bin".into());
                            push_if_ok(data, name, "application/octet-stream".to_string());
                        }
                        Err(e) => warn!("failed to download file: {}", e),
                    }
                }
            }
            for (i, video) in msg.videos.iter().enumerate() {
                if let Some(ref media) = video.media {
                    match bot_for_submit.download_raw(media, None).await {
                        Ok(data) => {
                            let name = if msg.videos.len() == 1 {
                                "video.mp4".to_string()
                            } else {
                                format!("video_{}.mp4", i + 1)
                            };
                            push_if_ok(data, name, "video/mp4".to_string());
                        }
                        Err(e) => warn!("failed to download video {}: {}", i + 1, e),
                    }
                }
            }
            for (i, voice) in msg.voices.iter().enumerate() {
                if let Some(ref media) = voice.media {
                    match bot_for_submit.download_raw(media, None).await {
                        Ok(data) => {
                            let name = if msg.voices.len() == 1 {
                                "voice.silk".to_string()
                            } else {
                                format!("voice_{}.silk", i + 1)
                            };
                            push_if_ok(data, name, "audio/silk".to_string());
                        }
                        Err(e) => warn!("failed to download voice {}: {}", i + 1, e),
                    }
                }
            }

            match bridge
                .submit_message(&msg.user_id, &msg.text, attachments)
                .await
            {
                Ok(receipt) => info!(
                    "submitted {} for {} (event={:?})",
                    receipt.client_message_id, msg.user_id, receipt.event_id
                ),
                Err(e) => {
                    error!("morphz submit error for {}: {}", msg.user_id, e);
                    typing_for_submit.stop_typing(&msg.user_id).await;
                    let _ = bot_for_submit
                        .send(&msg.user_id, &format!("消息提交失败：{}", e))
                        .await;
                }
            }
        }
    });

    if let Err(e) = bot.run().await {
        error!("[{}] bot stopped: {}", name, e);
    }
    Ok(())
}

/// Deliver a terminal Morphz event to the WeChat user identified by the Session's Principal.
///
/// Delivery is intentionally Session/Principal-scoped rather than FIFO-matched to one inbound
/// WeChat message: Morphz may batch several consecutive inputs into one DialogueTurn, and
/// independently completed turns may finish out of submission order.
async fn deliver_to_wechat(
    bot: &WeChatBot,
    wechat_account_id: &str,
    delivery: BridgeDelivery,
    typing_ctrl: &TypingController,
) {
    let target_user_id = match &delivery {
        BridgeDelivery::Reply { user_id, .. } => user_id.clone(),
        BridgeDelivery::NoReply { user_id } => user_id.clone(),
        BridgeDelivery::RuntimeError { user_id, .. } => user_id.clone(),
    };

    match delivery {
        BridgeDelivery::Reply {
            user_id,
            text,
            attachments,
        } => {
            if !text.is_empty() {
                for chunk in safe_split_text(&text, 3500) {
                    let mut retries = 3;
                    while retries > 0 {
                        match bot.send(&user_id, &chunk).await {
                            Ok(_) => {
                                println!(
                                    "[wechat-delivered] account={} user={} text={}",
                                    wechat_account_id, user_id, chunk
                                );
                                break;
                            }
                            Err(e) => {
                                retries -= 1;
                                warn!(
                                    "wechat send chunk error for account {} user {} (remaining retries {}): {}",
                                    wechat_account_id, user_id, retries, e
                                );
                                tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                            }
                        }
                    }
                }
            }

            for path in attachments {
                match tokio::fs::read(&path).await {
                    Ok(data) => {
                        let file_name = std::path::Path::new(&path)
                            .file_name()
                            .unwrap_or_default()
                            .to_string_lossy()
                            .to_string();
                        let content = SendContent::File {
                            data,
                            file_name: file_name.clone(),
                            caption: None,
                        };
                        match bot.send_media(&user_id, content).await {
                            Ok(_) => println!(
                                "[wechat-media-delivered] account={} user={} file={}",
                                wechat_account_id, user_id, file_name
                            ),
                            Err(e) => error!(
                                "wechat media send error for account {} user {}: {}",
                                wechat_account_id, user_id, e
                            ),
                        }
                    }
                    Err(e) => warn!("failed to read attachment {}: {}", path, e),
                }
            }
        }
        BridgeDelivery::NoReply { user_id } => {
            info!("Morphz intentionally produced no reply for {}", user_id);
        }
        BridgeDelivery::RuntimeError { user_id, error } => {
            error!("Morphz runtime error for {}: {}", user_id, error);
            let _ = bot
                .send(&user_id, &format!("Runtime 处理消息时发生错误：{}", error))
                .await;
        }
    }

    typing_ctrl.stop_typing(&target_user_id).await;
}

/// BotOptions with terminal QR code display callback.
fn terminal_qr_options() -> BotOptions {
    let mut opts = BotOptions::default();
    opts.on_qr_url = Some(Box::new(|qr_url: &str| match QrCode::new(qr_url) {
        Ok(code) => {
            let image = code
                .render::<unicode::Dense1x2>()
                .dark_color(unicode::Dense1x2::Light)
                .light_color(unicode::Dense1x2::Dark)
                .build();
            eprintln!("\n{}\n", image);
            eprintln!("Scan the QR code above with WeChat.\n");
        }
        Err(_) => {
            eprintln!("[wechatbot] Scan: {}", qr_url);
        }
    }));
    opts
}

/// Safely split text into UTF-8 chunk boundaries (max_bytes per chunk) to avoid WeChat API limits and char boundary panics.
fn safe_split_text(text: &str, max_bytes: usize) -> Vec<String> {
    let mut chunks = Vec::new();
    let mut current = String::new();
    for ch in text.chars() {
        if current.len() + ch.len_utf8() > max_bytes {
            if !current.is_empty() {
                chunks.push(current);
                current = String::new();
            }
        }
        current.push(ch);
    }
    if !current.is_empty() {
        chunks.push(current);
    }
    chunks
}

/// Generate a unique credential path for a new account.
fn new_account_cred_path() -> PathBuf {
    let dir = dirs::home_dir()
        .map(|h| h.join(".wechatbot"))
        .unwrap_or_else(|| PathBuf::from(".wechatbot"));
    std::fs::create_dir_all(&dir).ok();
    let ts = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    dir.join(format!("credentials_{}.json", ts))
}

/// List all account credential files in ~/.wechatbot/
pub fn list_accounts() -> Vec<PathBuf> {
    let dir = dirs::home_dir()
        .map(|h| h.join(".wechatbot"))
        .unwrap_or_else(|| PathBuf::from(".wechatbot"));
    let mut accounts: Vec<PathBuf> = Vec::new();
    if let Ok(entries) = std::fs::read_dir(&dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.extension().map(|e| e == "json").unwrap_or(false) {
                if let Some(name) = path.file_name().and_then(|n| n.to_str()) {
                    if name.starts_with("credentials") {
                        accounts.push(path);
                    }
                }
            }
        }
    }
    accounts.sort();
    accounts
}

/// Read user_id from a credential file (best-effort).
pub async fn read_user_id(path: &PathBuf) -> Option<String> {
    let data = tokio::fs::read_to_string(path).await.ok()?;
    let v: serde_json::Value = serde_json::from_str(&data).ok()?;
    v.get("user_id")
        .and_then(|u| u.as_str())
        .map(|s| s.to_string())
}

/// Active typing heartbeats per user to maintain the WeChat "typing..." indicator
/// across asynchronous agent tool executions and multi-step background turns.
#[derive(Clone)]
struct TypingController {
    bot: Arc<WeChatBot>,
    state: Arc<Mutex<HashMap<String, TypingState>>>,
}

struct TypingState {
    handle: JoinHandle<()>,
    count: usize,
}

impl TypingController {
    fn new(bot: Arc<WeChatBot>) -> Self {
        Self {
            bot,
            state: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    async fn start_typing(&self, user_id: &str) {
        let mut state = self.state.lock().await;
        if let Some(entry) = state.get_mut(user_id) {
            entry.count += 1;
            if entry.handle.is_finished() {
                entry.handle = self.spawn_typing_task(user_id);
            }
            return;
        }

        let handle = self.spawn_typing_task(user_id);
        state.insert(user_id.to_string(), TypingState { handle, count: 1 });
    }

    fn spawn_typing_task(&self, user_id: &str) -> JoinHandle<()> {
        let bot = self.bot.clone();
        let user_id_str = user_id.to_string();
        tokio::spawn(async move {
            let _ = bot.send_typing(&user_id_str).await;
            let start = tokio::time::Instant::now();
            let max_duration = std::time::Duration::from_secs(180);
            let interval = std::time::Duration::from_secs(4);

            loop {
                tokio::time::sleep(interval).await;
                if start.elapsed() >= max_duration {
                    break;
                }
                let _ = bot.send_typing(&user_id_str).await;
            }
        })
    }

    async fn stop_typing(&self, user_id: &str) {
        let mut state = self.state.lock().await;
        if let Some(entry) = state.get_mut(user_id) {
            entry.count = entry.count.saturating_sub(1);
            if entry.count == 0 {
                entry.handle.abort();
                state.remove(user_id);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::safe_split_text;

    #[test]
    fn splits_on_utf8_boundaries() {
        let text = "你好".repeat(2000);
        let chunks = safe_split_text(&text, 3500);
        assert!(chunks.len() > 1);
        assert!(chunks.iter().all(|c| c.len() <= 3500));
        assert_eq!(chunks.concat(), text);
    }
}

// Keep morphz_bridge referenced for docs readability.
#[allow(unused_imports)]
use morphz_bridge as _bridge_docs;
