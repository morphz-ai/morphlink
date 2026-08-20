//! WeChat channel adapter. Everything in this file is WeChat-specific:
//! QR login, account discovery under `~/.morphlink/wechat/` (legacy
//! `~/.wechatbot/` is copied forward on first use), bot event wiring,
//! text/media sending, and the typing-indicator controller.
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

/// Login a WeChat account by scanning a QR code in the terminal.
///
/// A second scan of the same WeChat `user_id` replaces the previous credential
/// file. Leaving both copies around starts two bots that kick each other and
/// reprint a QR forever.
pub async fn login() -> Result<()> {
    let cred_path = crate::paths::new_wechat_cred_path();
    info!("login new account -> {}", cred_path.display());

    let mut opts = terminal_qr_options();
    opts.cred_path = Some(cred_path.to_string_lossy().to_string());
    let bot = WeChatBot::new(opts);

    println!("Login WeChat account (scan QR in terminal)...");
    let creds = bot.login(true).await?;
    let cred_path = crate::paths::promote_wechat_creds_for_user(&cred_path, &creds.user_id);
    let replaced = crate::paths::replace_wechat_creds_for_user(&cred_path, &creds.user_id);
    println!("\n✅ Logged in as: {}", creds.user_id);
    println!("   Credentials: {}", cred_path.display());
    if !replaced.is_empty() {
        info!(
            "replaced {} previous credential file(s) for {}",
            replaced.len(),
            creds.user_id
        );
        println!("   Replaced previous login for the same WeChat account:");
        for path in replaced {
            if let Some(name) = path.file_name() {
                println!("     - {}", name.to_string_lossy());
            }
        }
    }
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
    let bridge = MorphzBridge::new(&url, &token, timeout, &wechat_account_id, "wechat");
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
                        let (user_id, session_id, sequence) = delivery.ack_target();
                        if deliver_to_wechat(
                            &bot_for_delivery,
                            &account_for_delivery,
                            delivery,
                            &typing_for_delivery,
                        )
                        .await
                        {
                            bridge_for_delivery
                                .ack_delivered(&user_id, &session_id, sequence)
                                .await;
                        } else {
                            bridge_for_delivery
                                .retry_delivery(&user_id, &session_id, sequence)
                                .await;
                        }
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
                } else {
                    warn!(
                        "image {} has no CDN media reference; it cannot be attached (url={:?})",
                        i + 1,
                        img.url
                    );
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

            let attachment_count = attachments.len();
            match bridge
                .submit_message(&msg.user_id, &msg.text, attachments)
                .await
            {
                Ok(receipt) => info!(
                    "submitted {} for {} ({} attachment(s), event={:?})",
                    receipt.client_message_id, msg.user_id, attachment_count, receipt.event_id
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
) -> bool {
    // Progress is plain restrained text on WeChat and must not stop the typing
    // indicator, so it returns before the terminal-delivery path.
    if let BridgeDelivery::Progress { user_id, text, .. } = &delivery {
        let mut ok = true;
        for chunk in safe_split_text(text, 3500) {
            match bot.send(user_id, &chunk).await {
                Ok(_) => println!(
                    "[wechat-delivered] account={} user={} progress={}",
                    wechat_account_id, user_id, chunk
                ),
                Err(e) => {
                    warn!(
                        "wechat progress send error for account {} user {}: {}",
                        wechat_account_id, user_id, e
                    );
                    ok = false;
                }
            }
        }
        return ok;
    }

    let target_user_id = match &delivery {
        BridgeDelivery::Reply { user_id, .. } => user_id.clone(),
        BridgeDelivery::NoReply { user_id, .. } => user_id.clone(),
        BridgeDelivery::RuntimeError { user_id, .. } => user_id.clone(),
        BridgeDelivery::Progress { user_id, .. } => user_id.clone(),
    };

    let delivered = match delivery {
        BridgeDelivery::Reply {
            user_id,
            text,
            attachments,
            ..
        } => {
            let mut ok = true;
            if !text.is_empty() {
                for chunk in safe_split_text(&text, 3500) {
                    let mut retries = 3;
                    let mut sent = false;
                    while retries > 0 {
                        match bot.send(&user_id, &chunk).await {
                            Ok(_) => {
                                println!(
                                    "[wechat-delivered] account={} user={} text={}",
                                    wechat_account_id, user_id, chunk
                                );
                                sent = true;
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
                    if !sent {
                        ok = false;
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
            ok
        }
        BridgeDelivery::NoReply { user_id, .. } => {
            info!("Morphz intentionally produced no reply for {}", user_id);
            true
        }
        BridgeDelivery::RuntimeError { user_id, error, .. } => {
            error!("Morphz runtime error for {}: {}", user_id, error);
            bot.send(&user_id, &format!("Runtime 处理消息时发生错误：{}", error))
                .await
                .is_ok()
        }
        BridgeDelivery::Progress { .. } => {
            unreachable!("progress deliveries return before the terminal match")
        }
    };

    typing_ctrl.stop_typing(&target_user_id).await;
    delivered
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

/// List MorphLink WeChat credential files under `~/.morphlink/wechat/`.
/// Leftover `~/.wechatbot/` files are copied forward once, then ignored.
pub fn list_accounts() -> Vec<PathBuf> {
    crate::paths::list_wechat_accounts()
}

/// Read user_id from a credential file (best-effort).
pub async fn read_user_id(path: &PathBuf) -> Option<String> {
    crate::paths::peek_user_id(path)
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
            // Safety net only: stop_typing() is the normal way out. A hard cap of
            // 180s made the indicator vanish whenever a background turn ran longer
            // than 3 minutes (regression); keep it alive for long turns and cap at
            // 1 hour purely to avoid a leaked task on a missed stop.
            let max_duration = std::time::Duration::from_secs(3600);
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
