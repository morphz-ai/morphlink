//! WeChat channel adapter. Everything in this file is WeChat-specific:
//! QR login, account discovery under `~/.morphlink/wechat/` (legacy
//! `~/.wechatbot/` is copied forward on first use), bot event wiring,
//! text/media sending, and the typing-indicator controller.
//!
//! The Morphz-facing delivery contract stays in `crate::morphz_bridge`.

use anyhow::{anyhow, Context, Result};
use base64::Engine as _;
use qrcode::{render::unicode, QrCode};
use serde_json::json;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::{mpsc, Mutex};
use tokio::task::{JoinHandle, JoinSet};
use tracing::{error, info, warn};
use wechatbot::protocol::{build_text_message, ILinkClient};
use wechatbot::{BotOptions, Credentials, IncomingMessage, WeChatBot, WeChatBotError};

use crate::backend::Backend;
use crate::morphz_bridge::{self, BridgeDelivery, MessageAttachment, ReplyContext};

/// Carry quote context separately from the author's new text and attachments.
/// Never submit the raw wire message: media descriptors can contain keys.
fn wechat_quote_attachment(msg: &IncomingMessage) -> Option<MessageAttachment> {
    let quote = msg.quoted.as_ref()?;
    let voice = msg.raw.item_list.iter().rev().find(|item| item.ref_msg.is_some())
        .and_then(|item| item.ref_msg.as_ref())
        .and_then(|reference| reference.message_item.as_deref())
        .and_then(|item| item.voice_item.as_ref());
    let clip = |s: &str| s.chars().take(2048).collect::<String>();
    let content = json!({
        "kind": "wechat_quote_preview",
        "message_id": quote.message_id.as_deref().map(clip),
        "title": quote.title.as_deref().map(clip),
        "text": quote.text.as_deref().map(clip),
        "voice": voice.map(|v| json!({
            "preview_text": v.text.as_deref().map(clip),
            "duration_ms": v.playtime,
        })),
    });
    Some(MessageAttachment {
        name: "wechat-quote-preview.txt".into(),
        media_type: "text/plain".into(),
        data_base64: base64::engine::general_purpose::STANDARD.encode(content.to_string()),
    })
}

/// WeChat typing is enabled by default. Set `MORPHLINK_WECHAT_TYPING=0`
/// (or false/off/no) for a reversible single-variable delivery test.
fn wechat_typing_enabled() -> bool {
    let Ok(value) = std::env::var("MORPHLINK_WECHAT_TYPING") else {
        return true;
    };
    !matches!(
        value.trim().to_ascii_lowercase().as_str(),
        "0" | "false" | "off" | "no"
    )
}

/// Login a WeChat account by scanning a QR code in the terminal.
///
/// A second scan of the same WeChat `user_id` replaces the previous credential
/// file. Leaving both copies around starts two bots that kick each other and
/// reprint a QR forever.
pub async fn login() -> Result<()> {
    let cred_path = crate::paths::new_wechat_cred_path();
    info!("login new account -> {}", cred_path.display());

    let bot = WeChatBot::new(interactive_login_options(&cred_path));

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

    let bot = WeChatBot::new(saved_account_options(&cred_path));

    let creds = match bot.login(false).await {
        Ok(creds) => creds,
        Err(e) => {
            error!("[{}] login failed: {}", name, e);
            return Ok(());
        }
    };
    let wechat_account_id = creds.user_id.clone();
    println!("✅ [{}] WeChat connected as {}!", name, wechat_account_id);

    let tokens = ContextTokenStore::load(&wechat_account_id);
    let sender = DirectSender::new(cred_path.clone(), &creds);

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
    let bridge = Backend::for_account(&url, &token, timeout, &wechat_account_id, "wechat")?;
    let typing_enabled = wechat_typing_enabled();
    if !typing_enabled {
        info!(
            "[{}] WeChat typing disabled by MORPHLINK_WECHAT_TYPING",
            name
        );
    }
    let typing_ctrl = TypingController::new(sender.clone(), typing_enabled);
    let root_turn_binding_barrier = RootTurnBindingBarrier::default();

    // One authoritative event consumer owns every Morphz Session cursor for this
    // WeChat account. It runs independently from message submission, so an Agent
    // reply never blocks the next inbound message.
    let bridge_for_delivery = bridge.clone();
    let account_for_delivery = wechat_account_id.clone();
    let typing_for_delivery = typing_ctrl.clone();
    let tokens_for_delivery = tokens.clone();
    let sender_for_delivery = sender.clone();
    let binding_barrier_for_delivery = root_turn_binding_barrier.clone();
    // All per-account loops belong to this account generation. Dropping
    // `run_account` (for example when hot-reload aborts the generation) drops
    // the JoinSet and aborts every child instead of leaving stale consumers.
    let mut account_tasks = JoinSet::new();
    account_tasks.spawn(async move {
        loop {
            let polled = {
                // A Runtime terminal may become visible as soon as submit_message is
                // accepted. Never fetch it until the submission task has persisted the
                // corresponding root-turn context binding.
                let _binding_guard = binding_barrier_for_delivery.enter().await;
                bridge_for_delivery.poll_deliveries().await
            };
            match polled {
                Ok(deliveries) => {
                    for delivery in deliveries {
                        let (user_id, session_id, sequence) = delivery.ack_target();
                        let reply_context = delivery.reply_context().cloned();
                        let outcome = deliver_to_wechat(
                            &account_for_delivery,
                            delivery,
                            &tokens_for_delivery,
                            &sender_for_delivery,
                        )
                        .await;
                        match outcome {
                            WeChatDeliveryOutcome::Confirmed => {
                                let ack_result = bridge_for_delivery
                                    .ack_delivered(&user_id, &session_id, sequence)
                                    .await;
                                if let Some(reply_context) = reply_context.as_ref() {
                                    typing_for_delivery.finish(reply_context).await;
                                    // Forget the reply ticket only after the settlement is
                                    // durable; otherwise a crash would lose both the ticket
                                    // and the ledger entry, making replay impossible.
                                    match ack_result {
                                        Ok(()) => {
                                            if let Err(e) = tokens_for_delivery
                                                .forget(reply_context)
                                                .await
                                            {
                                                error!(
                                                    "delivery {} settlement persisted but reply-ticket cleanup failed: {}",
                                                    sequence, e
                                                );
                                            }
                                        }
                                        Err(e) => error!(
                                            "delivery {} confirmed but settlement persistence failed ({}); keeping reply ticket for replay",
                                            sequence, e
                                        ),
                                    }
                                } else if let Err(e) = ack_result {
                                    error!(
                                        "delivery {} confirmed but settlement persistence failed: {}",
                                        sequence, e
                                    );
                                }
                            }
                            WeChatDeliveryOutcome::Quarantined { reason_class } => {
                                warn!(
                                    "quarantining WeChat delivery sequence {} ({})",
                                    sequence, reason_class
                                );
                                let quarantine_result = bridge_for_delivery
                                    .quarantine_delivery(
                                        &user_id,
                                        &session_id,
                                        sequence,
                                        reason_class,
                                    )
                                    .await;
                                if let Some(reply_context) = reply_context.as_ref() {
                                    typing_for_delivery.finish(reply_context).await;
                                    match quarantine_result {
                                        Ok(()) => {
                                            if let Err(e) = tokens_for_delivery
                                                .forget(reply_context)
                                                .await
                                            {
                                                error!(
                                                    "delivery {} settlement persisted but reply-ticket cleanup failed: {}",
                                                    sequence, e
                                                );
                                            }
                                        }
                                        Err(e) => error!(
                                            "delivery {} quarantined but settlement persistence failed ({}); keeping reply ticket for replay",
                                            sequence, e
                                        ),
                                    }
                                } else if let Err(e) = quarantine_result {
                                    error!(
                                        "delivery {} quarantined but settlement persistence failed: {}",
                                        sequence, e
                                    );
                                }
                            }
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
    let tokens_for_submit = tokens.clone();
    let sender_for_submit = sender.clone();
    let binding_barrier_for_submit = root_turn_binding_barrier.clone();
    account_tasks.spawn(async move {
        while let Some(msg) = rx.recv().await {
            let inbound_context_token = msg.context_token().to_string();
            if let Err(e) = tokens_for_submit
                .remember(&msg.user_id, &inbound_context_token)
                .await
            {
                warn!("failed to persist latest WeChat context token: {}", e);
            }
            let typing_lease = typing_for_submit
                .start_typing(&msg.user_id, &inbound_context_token)
                .await;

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

            if attachments.len() < 8 {
                if let Some(quote) = wechat_quote_attachment(&msg) {
                    attachments.push(quote);
                }
            }
            let attachment_count = attachments.len();
            let binding_guard = binding_barrier_for_submit.enter().await;
            match bridge
                .submit_message(&msg.user_id, &msg.text, attachments)
                .await
            {
                Ok(receipt) => {
                    match receipt.event_id.as_deref() {
                        Some(root_turn_id) => {
                            let context_bound = match tokens_for_submit
                                .bind_root_turn(
                                    &msg.user_id,
                                    root_turn_id,
                                    &inbound_context_token,
                                )
                                .await
                            {
                                Ok(true) => true,
                                Ok(false) => {
                                    warn!(
                                        "cannot bind inbound WeChat context to accepted Runtime event"
                                    );
                                    false
                                }
                                Err(e) => {
                                    error!(
                                        "failed to persist accepted WeChat root-turn context: {}",
                                        e
                                    );
                                    false
                                }
                            };
                            if let Some(lease) = typing_lease {
                                if !context_bound
                                    || !typing_for_submit
                                        .bind_root_turn(&msg.user_id, root_turn_id, lease)
                                        .await
                                {
                                    warn!(
                                        "cannot bind WeChat typing lease to accepted Runtime event"
                                    );
                                    typing_for_submit.stop_lease(&msg.user_id, lease).await;
                                }
                            }
                        }
                        None => {
                            warn!(
                                "accepted Runtime message did not return an event_id; terminal reply will fail closed"
                            );
                            if let Some(lease) = typing_lease {
                                typing_for_submit.stop_lease(&msg.user_id, lease).await;
                            }
                        }
                    }
                    drop(binding_guard);
                    info!(
                        "submitted {} for {} ({} attachment(s), event={:?})",
                        receipt.client_message_id,
                        msg.user_id,
                        attachment_count,
                        receipt.event_id
                    );
                }
                Err(e) => {
                    drop(binding_guard);
                    error!("morphz submit error for {}: {}", msg.user_id, e);
                    if let Some(lease) = typing_lease {
                        typing_for_submit.stop_lease(&msg.user_id, lease).await;
                    }
                    if !inbound_context_token.is_empty() {
                        let _ = sender_for_submit
                            .send(
                                &msg.user_id,
                                &inbound_context_token,
                                &format!("消息提交失败：{}", e),
                            )
                            .await;
                    }
                }
            }
        }
    });

    let bot_result = bot.run().await;
    account_tasks.abort_all();
    while account_tasks.join_next().await.is_some() {}
    if let Err(e) = bot_result {
        error!("[{}] bot stopped: {}", name, e);
    }
    Ok(())
}

fn suppress_wechat_progress(delivery: &BridgeDelivery) -> bool {
    matches!(delivery, BridgeDelivery::Progress { .. })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WeChatDeliveryOutcome {
    Confirmed,
    Quarantined { reason_class: &'static str },
}

/// Deliver a terminal Morphz event to the WeChat user identified by the Session's Principal.
///
/// A WeChat send has no channel-side idempotency key. Any error after dispatch may therefore
/// mean either "not sent" or "accepted but the response was lost". Such deliveries are attempted
/// once and durably quarantined by the caller instead of being replayed every poll or restart.
async fn deliver_to_wechat(
    wechat_account_id: &str,
    delivery: BridgeDelivery,
    tokens: &ContextTokenStore,
    sender: &DirectSender,
) -> WeChatDeliveryOutcome {
    // An iLink context_token is a bounded reply ticket/window. WeChat has no
    // edit-in-place or native streaming, so separate progress texts consume the
    // same outbound allowance needed by the terminal answer. Acknowledge the
    // progress event without sending it; typing (when enabled) remains the only
    // in-progress signal and the final reply keeps the message budget.
    if suppress_wechat_progress(&delivery) {
        let BridgeDelivery::Progress {
            user_id,
            kind,
            thread_id,
            ..
        } = &delivery
        else {
            unreachable!("only progress deliveries are suppressed")
        };
        info!(
            "[wechat-progress-suppressed] account={} user={} kind={} thread={}",
            wechat_account_id,
            user_id,
            kind.as_deref().unwrap_or("progress"),
            thread_id.as_deref().unwrap_or("-")
        );
        return WeChatDeliveryOutcome::Confirmed;
    }

    match delivery {
        BridgeDelivery::Reply {
            user_id,
            text,
            attachments,
            reply_context,
            ..
        } => match tokens.resolve(&user_id, &reply_context).await {
            Err(e) => {
                warn!(
                    "cannot resolve WeChat reply context for account {} user {}: {}",
                    wechat_account_id, user_id, e
                );
                WeChatDeliveryOutcome::Quarantined {
                    reason_class: "reply-context-unavailable",
                }
            }
            Ok(context_token) => {
                if !text.is_empty() {
                    for chunk in safe_split_text(&text, 3500) {
                        match send_text(sender, &user_id, &context_token, &chunk).await {
                            Ok(()) => println!(
                                "[wechat-submitted] account={} user={} text={}",
                                wechat_account_id, user_id, chunk
                            ),
                            Err(e) => {
                                warn!(
                                    "wechat send chunk outcome is uncertain for account {} user {}: {}",
                                    wechat_account_id, user_id, e
                                );
                                return WeChatDeliveryOutcome::Quarantined {
                                    reason_class: "send-outcome-uncertain",
                                };
                            }
                        }
                    }
                }

                for path in attachments {
                    let data = match tokio::fs::read(&path).await {
                        Ok(data) => data,
                        Err(e) => {
                            warn!("failed to read attachment {}: {}", path, e);
                            return WeChatDeliveryOutcome::Quarantined {
                                reason_class: "attachment-read-failed",
                            };
                        }
                    };
                    let file_name = std::path::Path::new(&path)
                        .file_name()
                        .unwrap_or_default()
                        .to_string_lossy()
                        .to_string();
                    match send_media(sender, &user_id, &context_token, &data, &file_name).await {
                        Ok(()) => println!(
                            "[wechat-media-submitted] account={} user={} file={}",
                            wechat_account_id, user_id, file_name
                        ),
                        Err(e) => {
                            warn!(
                                "wechat media send outcome is uncertain for account {} user {}: {}",
                                wechat_account_id, user_id, e
                            );
                            return WeChatDeliveryOutcome::Quarantined {
                                reason_class: "send-outcome-uncertain",
                            };
                        }
                    }
                }
                WeChatDeliveryOutcome::Confirmed
            }
        },
        BridgeDelivery::NoReply { user_id, .. } => {
            info!("Morphz intentionally produced no reply for {}", user_id);
            WeChatDeliveryOutcome::Confirmed
        }
        BridgeDelivery::RuntimeError {
            user_id,
            error,
            reply_context,
            ..
        } => {
            error!("Morphz runtime error for {}: {}", user_id, error);
            match tokens.resolve(&user_id, &reply_context).await {
                Ok(context_token) => match send_text(
                    sender,
                    &user_id,
                    &context_token,
                    &format!("Runtime 处理消息时发生错误：{}", error),
                )
                .await
                {
                    Ok(()) => WeChatDeliveryOutcome::Confirmed,
                    Err(e) => {
                        warn!("WeChat runtime-error send outcome is uncertain: {}", e);
                        WeChatDeliveryOutcome::Quarantined {
                            reason_class: "send-outcome-uncertain",
                        }
                    }
                },
                Err(e) => {
                    warn!(
                        "cannot resolve WeChat runtime-error context for account {} user {}: {}",
                        wechat_account_id, user_id, e
                    );
                    WeChatDeliveryOutcome::Quarantined {
                        reason_class: "reply-context-unavailable",
                    }
                }
            }
        }
        BridgeDelivery::Progress { .. } => {
            unreachable!("progress deliveries return before the terminal match")
        }
    }
}

/// Bot options for explicit interactive onboarding.
fn interactive_login_options(cred_path: &std::path::Path) -> BotOptions {
    let mut opts = terminal_qr_options();
    opts.cred_path = Some(cred_path.to_string_lossy().to_string());
    opts
}

/// Bot options for restoring an already saved account.
///
/// This path deliberately has no QR callback: normal `start` must never turn a
/// failed or incomplete credential restore into interactive onboarding.
fn saved_account_options(cred_path: &std::path::Path) -> BotOptions {
    let mut opts = BotOptions::default();
    opts.cred_path = Some(cred_path.to_string_lossy().to_string());
    opts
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

/// Prevent the delivery poller from observing a Runtime terminal in the short
/// window after submit acceptance but before its root-turn ticket is durable.
#[derive(Clone, Default)]
struct RootTurnBindingBarrier {
    inner: Arc<Mutex<()>>,
}

impl RootTurnBindingBarrier {
    async fn enter(&self) -> tokio::sync::OwnedMutexGuard<()> {
        self.inner.clone().lock_owned().await
    }
}

/// Disk mirror of the WeChat reply tickets for one account.
///
/// `latest` remains available only for explicitly proactive delivery. Runtime
/// terminal replies are bound to the immutable inbound `root_turn_id`, so two
/// overlapping turns from the same user cannot overwrite each other's ticket.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct ContextTokenState {
    #[serde(default)]
    latest: HashMap<String, String>,
    #[serde(default)]
    root_turns: HashMap<String, BoundContextToken>,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct BoundContextToken {
    user_id: String,
    context_token: String,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct ContextTokenFile {
    version: u8,
    #[serde(default)]
    latest: HashMap<String, String>,
    #[serde(default)]
    root_turns: HashMap<String, BoundContextToken>,
}

#[derive(Clone)]
struct ContextTokenStore {
    path: PathBuf,
    state: Arc<Mutex<ContextTokenState>>,
    save_lock: Arc<Mutex<()>>,
}

impl ContextTokenStore {
    fn load(account_id: &str) -> Self {
        Self::at(crate::paths::wechat_context_token_file(account_id))
    }

    fn at(path: PathBuf) -> Self {
        let state = std::fs::read_to_string(&path)
            .ok()
            .and_then(|data| {
                serde_json::from_str::<ContextTokenFile>(&data)
                    .ok()
                    .filter(|file| file.version == 2)
                    .map(|file| ContextTokenState {
                        latest: file.latest,
                        root_turns: file.root_turns,
                    })
                    .or_else(|| {
                        // Backward compatibility with the original
                        // `{user_id: context_token}` file shape.
                        serde_json::from_str::<HashMap<String, String>>(&data)
                            .ok()
                            .map(|latest| ContextTokenState {
                                latest,
                                root_turns: HashMap::new(),
                            })
                    })
            })
            .unwrap_or_default();
        Self {
            path,
            state: Arc::new(Mutex::new(state)),
            save_lock: Arc::new(Mutex::new(())),
        }
    }

    fn persist_snapshot(&self, snapshot: &ContextTokenState) -> Result<()> {
        if let Some(dir) = self.path.parent() {
            std::fs::create_dir_all(dir).with_context(|| {
                format!("create WeChat context-token directory {}", dir.display())
            })?;
        }
        let file = ContextTokenFile {
            version: 2,
            latest: snapshot.latest.clone(),
            root_turns: snapshot.root_turns.clone(),
        };
        let data = serde_json::to_vec(&file).context("encode WeChat context-token state")?;
        let file_name = self
            .path
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("context-tokens.json");
        let temp_path = self
            .path
            .with_file_name(format!(".{file_name}.{}.tmp", uuid::Uuid::new_v4()));
        let result =
            std::fs::write(&temp_path, data).and_then(|_| std::fs::rename(&temp_path, &self.path));
        if let Err(e) = result {
            let _ = std::fs::remove_file(&temp_path);
            return Err(anyhow!(
                "atomically persist WeChat context tokens {}: {}",
                self.path.display(),
                e
            ));
        }
        Ok(())
    }

    async fn remember(&self, user_id: &str, context_token: &str) -> Result<()> {
        if context_token.is_empty() {
            return Ok(());
        }
        let _save_guard = self.save_lock.lock().await;
        let mut state = self.state.lock().await;
        if state.latest.get(user_id).map(String::as_str) == Some(context_token) {
            return Ok(());
        }
        let previous = state.clone();
        state
            .latest
            .insert(user_id.to_string(), context_token.to_string());
        if let Err(e) = self.persist_snapshot(&state) {
            *state = previous;
            return Err(e);
        }
        Ok(())
    }

    async fn bind_root_turn(
        &self,
        user_id: &str,
        root_turn_id: &str,
        context_token: &str,
    ) -> Result<bool> {
        if root_turn_id.is_empty() || context_token.is_empty() {
            return Ok(false);
        }
        let bound = BoundContextToken {
            user_id: user_id.to_string(),
            context_token: context_token.to_string(),
        };
        let _save_guard = self.save_lock.lock().await;
        let mut state = self.state.lock().await;
        if let Some(existing) = state.root_turns.get(root_turn_id) {
            return Ok(existing == &bound);
        }
        let previous = state.clone();
        state.root_turns.insert(root_turn_id.to_string(), bound);
        if let Err(e) = self.persist_snapshot(&state) {
            *state = previous;
            return Err(e);
        }
        Ok(true)
    }

    async fn resolve(&self, user_id: &str, reply_context: &ReplyContext) -> Result<String> {
        let state = self.state.lock().await;
        match reply_context {
            ReplyContext::RootTurn(root_turn_id) => {
                let bound = state.root_turns.get(root_turn_id).ok_or_else(|| {
                    anyhow!("no WeChat context_token bound to terminal root turn")
                })?;
                if bound.user_id != user_id {
                    return Err(anyhow!(
                        "WeChat root-turn context belongs to a different user"
                    ));
                }
                Ok(bound.context_token.clone())
            }
            ReplyContext::Latest => state
                .latest
                .get(user_id)
                .cloned()
                .ok_or_else(|| anyhow!("no mirrored context_token for proactive delivery")),
            ReplyContext::MissingRootTurn => Err(anyhow!(
                "Runtime terminal delivery is missing root_turn_id; refusing latest-token fallback"
            )),
        }
    }

    async fn forget(&self, reply_context: &ReplyContext) -> Result<()> {
        let ReplyContext::RootTurn(root_turn_id) = reply_context else {
            return Ok(());
        };
        let _save_guard = self.save_lock.lock().await;
        let mut state = self.state.lock().await;
        if !state.root_turns.contains_key(root_turn_id) {
            return Ok(());
        }
        let previous = state.clone();
        state.root_turns.remove(root_turn_id);
        if let Err(e) = self.persist_snapshot(&state) {
            *state = previous;
            return Err(e);
        }
        Ok(())
    }
}

/// Sends through the iLink API with a mirrored `context_token`.
///
/// Credentials are re-read for every outbound operation. A successful SDK
/// mid-poll re-login rewrites this file, so an account generation must never
/// keep sending with the token captured before that rotation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TypingSendFailure {
    MissingContext,
    Credentials,
    GetConfig { api_code: Option<i32> },
    MissingTicket,
    SendTyping { api_code: Option<i32> },
}

impl TypingSendFailure {
    fn stage(self) -> &'static str {
        match self {
            Self::MissingContext => "missing_context",
            Self::Credentials => "credentials",
            Self::GetConfig { .. } => "get_config",
            Self::MissingTicket => "missing_ticket",
            Self::SendTyping { .. } => "send_typing",
        }
    }

    fn api_code(self) -> Option<i32> {
        match self {
            Self::GetConfig { api_code } | Self::SendTyping { api_code } => api_code,
            _ => None,
        }
    }
}

fn wechat_api_code(error: &WeChatBotError) -> Option<i32> {
    match error {
        WeChatBotError::Api { errcode, .. } => Some(*errcode),
        _ => None,
    }
}

/// iLink sendtyping status values: 1 starts or refreshes typing, 2 cancels it.
/// This matches the protocol contract the reference client uses for its typing
/// start/stop callbacks.
const TYPING_STATUS_START: i32 = 1;
const TYPING_STATUS_CANCEL: i32 = 2;

#[derive(Clone)]
struct DirectSender {
    client: Arc<ILinkClient>,
    cred_path: PathBuf,
    expected_user_id: String,
}

impl DirectSender {
    fn new(cred_path: PathBuf, creds: &Credentials) -> Self {
        Self {
            client: Arc::new(ILinkClient::new()),
            cred_path,
            expected_user_id: creds.user_id.clone(),
        }
    }

    async fn load_credentials(&self) -> Result<Credentials> {
        let data = tokio::fs::read_to_string(&self.cred_path)
            .await
            .with_context(|| format!("read WeChat credentials {}", self.cred_path.display()))?;
        let creds: Credentials = serde_json::from_str(&data)
            .with_context(|| format!("parse WeChat credentials {}", self.cred_path.display()))?;
        if creds.user_id != self.expected_user_id {
            return Err(anyhow!(
                "WeChat credential identity changed from {} to {}; refusing cross-generation send",
                self.expected_user_id,
                creds.user_id
            ));
        }
        if creds.token.is_empty() || creds.base_url.is_empty() {
            return Err(anyhow!("WeChat credentials are incomplete"));
        }
        Ok(creds)
    }

    async fn send(&self, user_id: &str, context_token: &str, text: &str) -> Result<()> {
        let creds = self.load_credentials().await?;
        let msg = build_text_message(user_id, context_token, text);
        self.client
            .send_message(&creds.base_url, &creds.token, &msg)
            .await
            .map_err(|e| anyhow!("WeChat sendmessage failed: {e}"))
    }

    async fn send_typing(
        &self,
        user_id: &str,
        context_token: &str,
    ) -> std::result::Result<(), TypingSendFailure> {
        self.send_typing_with_status(user_id, context_token, TYPING_STATUS_START)
            .await
    }

    /// Best-effort explicit stop for the server-side typing indicator. iLink's
    /// sendtyping contract uses status=2 to cancel (status=1 starts typing); the
    /// reference client sends it when a reply finishes, and without it the
    /// indicator can linger after the final reply is already delivered.
    async fn cancel_typing(
        &self,
        user_id: &str,
        context_token: &str,
    ) -> std::result::Result<(), TypingSendFailure> {
        self.send_typing_with_status(user_id, context_token, TYPING_STATUS_CANCEL)
            .await
    }

    async fn send_typing_with_status(
        &self,
        user_id: &str,
        context_token: &str,
        status: i32,
    ) -> std::result::Result<(), TypingSendFailure> {
        if context_token.is_empty() {
            return Err(TypingSendFailure::MissingContext);
        }
        let creds = self
            .load_credentials()
            .await
            .map_err(|_| TypingSendFailure::Credentials)?;
        let config = self
            .client
            .get_config(&creds.base_url, &creds.token, user_id, context_token)
            .await
            .map_err(|error| TypingSendFailure::GetConfig {
                api_code: wechat_api_code(&error),
            })?;
        let ticket = config
            .typing_ticket
            .filter(|ticket| !ticket.is_empty())
            .ok_or(TypingSendFailure::MissingTicket)?;
        self.client
            .send_typing(&creds.base_url, &creds.token, user_id, &ticket, status)
            .await
            .map_err(|error| TypingSendFailure::SendTyping {
                api_code: wechat_api_code(&error),
            })
    }

    /// Upload a file to the WeChat CDN and send it with the mirrored
    /// `context_token`, replicating the SDK's private `send_content` file
    /// path from public building blocks. Media type and item shape follow
    /// the same extension categorization as the SDK so images and videos
    /// keep rendering natively.
    async fn send_media(
        &self,
        user_id: &str,
        context_token: &str,
        data: &[u8],
        file_name: &str,
    ) -> Result<()> {
        use md5::Digest as _;
        use rand::RngCore as _;
        use wechatbot::crypto;
        use wechatbot::protocol::{
            build_cdn_upload_url, build_media_message, GetUploadUrlParams, CDN_BASE_URL,
        };

        let creds = self.load_credentials().await?;
        let (media_type, item_key, size_key) = match categorize_by_extension(file_name) {
            "image" => (1, "image_item", "mid_size"),
            "video" => (2, "video_item", "video_size"),
            _ => (3, "file_item", "len"),
        };

        let aes_key = crypto::generate_aes_key();
        let ciphertext = crypto::encrypt_aes_ecb(data, &aes_key);
        let mut filekey_buf = [0u8; 16];
        rand::rng().fill_bytes(&mut filekey_buf);
        let filekey = hex::encode(filekey_buf);
        let params = GetUploadUrlParams {
            filekey: filekey.clone(),
            media_type,
            to_user_id: user_id.to_string(),
            rawsize: data.len(),
            rawfilemd5: hex::encode(md5::Md5::digest(data)),
            filesize: ciphertext.len(),
            no_need_thumb: true,
            aeskey: crypto::encode_aes_key_hex(&aes_key),
        };
        let upload_resp = self
            .client
            .get_upload_url(&creds.base_url, &creds.token, &params)
            .await?;
        let upload_param = upload_resp
            .upload_param
            .ok_or_else(|| anyhow!("getuploadurl did not return upload_param"))?;
        let upload_url = build_cdn_upload_url(CDN_BASE_URL, &upload_param, &filekey);
        let encrypt_query_param = self.client.upload_to_cdn(&upload_url, &ciphertext).await?;
        let media = json!({
            "encrypt_query_param": encrypt_query_param,
            "aes_key": crypto::encode_aes_key_base64(&aes_key),
            "encrypt_type": 1,
        });
        let size_value = if media_type == 3 {
            data.len().to_string()
        } else {
            ciphertext.len().to_string()
        };
        let mut item = json!({"media": media, size_key: size_value});
        if media_type == 3 {
            item["file_name"] = json!(file_name);
        }
        let items = vec![
            json!({"type": if media_type == 1 { 2 } else if media_type == 2 { 5 } else { 4 }, item_key: item}),
        ];
        let msg = build_media_message(user_id, context_token, items);
        self.client
            .send_message(&creds.base_url, &creds.token, &msg)
            .await
            .map_err(|e| anyhow!("WeChat sendmessage failed: {e}"))
    }
}

/// Same mapping as the SDK's private `categorize_by_extension`.
fn categorize_by_extension(filename: &str) -> &'static str {
    let ext = std::path::Path::new(filename)
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or("")
        .to_lowercase();
    match ext.as_str() {
        "png" | "jpg" | "jpeg" | "gif" | "webp" | "bmp" | "svg" => "image",
        "mp4" | "mov" | "webm" | "mkv" | "avi" => "video",
        _ => "file",
    }
}

/// Send text with the reply ticket already resolved for this exact delivery.
async fn send_text(
    sender: &DirectSender,
    user_id: &str,
    context_token: &str,
    text: &str,
) -> Result<()> {
    sender.send(user_id, context_token, text).await?;
    info!("sent to {} with checked current credentials", user_id);
    Ok(())
}

/// Send media with the same reply ticket used by every chunk of this delivery.
async fn send_media(
    sender: &DirectSender,
    user_id: &str,
    context_token: &str,
    data: &[u8],
    file_name: &str,
) -> Result<()> {
    sender
        .send_media(user_id, context_token, data, file_name)
        .await?;
    info!("sent media to {} with checked current credentials", user_id);
    Ok(())
}

/// Active typing heartbeats are leased per accepted inbound event. A terminal may stop only the
/// lease bound to its own root turn, so a replayed old terminal cannot clear a newer heartbeat.
/// Removing the user's final lease posts one explicit typing cancel; otherwise the server-side
/// indicator would linger after the last reply has already been delivered.
/// Each attempt reloads the current credential file and exchanges the newest still-active inbound
/// context token for a fresh typing ticket; no credential, context, ticket, or raw response is logged.
#[derive(Clone)]
struct TypingController {
    sender: DirectSender,
    state: Arc<Mutex<TypingRegistry>>,
    enabled: bool,
    lease_lifetime: std::time::Duration,
}

#[derive(Default)]
struct TypingRegistry {
    next_lease: u64,
    next_generation: u64,
    users: HashMap<String, TypingState>,
    root_turns: HashMap<String, TypingBinding>,
}

struct TypingState {
    generation: u64,
    handle: JoinHandle<()>,
    leases: HashMap<u64, String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TypingLeaseRemoval {
    Missing,
    SelectionUnchanged,
    SelectionChanged,
    UserRemoved,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct TypingBinding {
    user_id: String,
    lease: u64,
}

fn next_typing_generation(state: &mut TypingRegistry) -> u64 {
    state.next_generation = state.next_generation.wrapping_add(1);
    if state.next_generation == 0 {
        state.next_generation = 1;
    }
    state.next_generation
}

fn expire_typing_generation(
    state: &mut TypingRegistry,
    user_id: &str,
    generation: u64,
) -> Option<JoinHandle<()>> {
    if !state
        .users
        .get(user_id)
        .is_some_and(|entry| entry.generation == generation)
    {
        return None;
    }
    state
        .root_turns
        .retain(|_, binding| binding.user_id != user_id);
    state.users.remove(user_id).map(|entry| entry.handle)
}

/// Removes one typing lease. The third tuple element carries the removed lease's
/// context token only when the removal deleted the user's final lease: that is
/// the one case where the caller must explicitly cancel the server-side typing
/// indicator. A selection change keeps typing alive for an older active turn.
fn remove_typing_lease(
    state: &mut TypingRegistry,
    user_id: &str,
    lease: u64,
) -> (
    TypingLeaseRemoval,
    Option<JoinHandle<()>>,
    Option<(u64, String)>,
) {
    let selected_before = state
        .users
        .get(user_id)
        .and_then(latest_typing_context)
        .map(|(selected_lease, _)| selected_lease);
    state
        .root_turns
        .retain(|_, binding| !(binding.user_id == user_id && binding.lease == lease));

    let (removed_and_empty, removed_context) = {
        let Some(entry) = state.users.get_mut(user_id) else {
            return (TypingLeaseRemoval::Missing, None, None);
        };
        let Some(removed_context) = entry.leases.remove(&lease) else {
            return (TypingLeaseRemoval::Missing, None, None);
        };
        (entry.leases.is_empty(), removed_context)
    };
    if removed_and_empty {
        let handle = state.users.remove(user_id).map(|entry| entry.handle);
        // The removed lease was the only one, hence the selected one: nothing
        // remains to keep typing, so the caller must cancel the indicator.
        return (
            TypingLeaseRemoval::UserRemoved,
            handle,
            Some((lease, removed_context)),
        );
    }

    let selected_after = state
        .users
        .get(user_id)
        .and_then(latest_typing_context)
        .map(|(selected_lease, _)| selected_lease);
    let removal = if selected_before != selected_after {
        TypingLeaseRemoval::SelectionChanged
    } else {
        TypingLeaseRemoval::SelectionUnchanged
    };
    (removal, None, None)
}

fn latest_typing_context(entry: &TypingState) -> Option<(u64, String)> {
    entry
        .leases
        .iter()
        .max_by_key(|(lease, _)| *lease)
        .map(|(lease, context_token)| (*lease, context_token.clone()))
}

fn log_typing_failure(lease: u64, failure: TypingSendFailure) {
    if let Some(api_code) = failure.api_code() {
        warn!(
            "WeChat typing failed (lease={}, stage={}, api_code={})",
            lease,
            failure.stage(),
            api_code
        );
    } else {
        warn!(
            "WeChat typing failed (lease={}, stage={})",
            lease,
            failure.stage()
        );
    }
}

fn typing_failure_timing(
    failure: TypingSendFailure,
    current_failure_interval: std::time::Duration,
    normal_interval: std::time::Duration,
    max_failure_interval: std::time::Duration,
) -> (std::time::Duration, std::time::Duration) {
    if failure == TypingSendFailure::MissingTicket {
        // The SDK historically treated a missing ticket as a successful no-op and the
        // next four-second heartbeat tried again. Preserve that cadence, but surface the
        // condition once per selected lease instead of silently swallowing it.
        return (normal_interval, normal_interval);
    }
    (
        current_failure_interval,
        std::cmp::min(
            current_failure_interval.saturating_mul(2),
            max_failure_interval,
        ),
    )
}

impl TypingController {
    fn new(sender: DirectSender, enabled: bool) -> Self {
        Self {
            sender,
            state: Arc::new(Mutex::new(TypingRegistry::default())),
            enabled,
            lease_lifetime: std::time::Duration::from_secs(600),
        }
    }

    /// Returns the cancel target (lease, context token) only when the removal
    /// deleted the user's final lease, meaning the server-side indicator must be
    /// cancelled explicitly. Selection changes keep typing for the older active
    /// turn, so they return None.
    fn apply_lease_removal(
        &self,
        state: &mut TypingRegistry,
        user_id: &str,
        lease: u64,
    ) -> Option<(u64, String)> {
        let (removal, removed_handle, cancel) = remove_typing_lease(state, user_id, lease);
        if let Some(handle) = removed_handle {
            handle.abort();
        }
        if removal == TypingLeaseRemoval::SelectionChanged && state.users.contains_key(user_id) {
            let generation = next_typing_generation(state);
            let handle = self.spawn_typing_task(user_id, generation);
            let entry = state.users.get_mut(user_id).expect("checked typing user");
            // Wake immediately when the newest turn finishes or is rejected. Otherwise
            // an older still-active turn can remain silent for the prior task's backoff.
            entry.handle.abort();
            entry.generation = generation;
            entry.handle = handle;
        }
        cancel
    }

    async fn start_typing(&self, user_id: &str, context_token: &str) -> Option<u64> {
        if !self.enabled {
            return None;
        }
        if context_token.is_empty() {
            warn!("not starting WeChat typing without an inbound context token");
            return None;
        }
        let mut state = self.state.lock().await;
        if state
            .users
            .get(user_id)
            .is_some_and(|entry| entry.handle.is_finished())
        {
            if let Some(entry) = state.users.remove(user_id) {
                entry.handle.abort();
            }
            state
                .root_turns
                .retain(|_, binding| binding.user_id != user_id);
        }

        state.next_lease = state.next_lease.wrapping_add(1);
        if state.next_lease == 0 {
            state.next_lease = 1;
        }
        let lease = state.next_lease;
        let generation = next_typing_generation(&mut state);
        if let Some(entry) = state.users.get_mut(user_id) {
            entry.leases.insert(lease, context_token.to_string());
            // Wake a task that may be in failure backoff so the new inbound turn gets an
            // immediate typing attempt while preserving every older lease binding.
            entry.handle.abort();
            entry.generation = generation;
            entry.handle = self.spawn_typing_task(user_id, generation);
        } else {
            let handle = self.spawn_typing_task(user_id, generation);
            state.users.insert(
                user_id.to_string(),
                TypingState {
                    generation,
                    handle,
                    leases: HashMap::from([(lease, context_token.to_string())]),
                },
            );
        }
        drop(state);
        // Fixed deadline belongs to this inbound lease, not the replaceable heartbeat.
        // A later message cannot extend it; an already-finished lease is a no-op.
        let controller = self.clone();
        let user = user_id.to_owned();
        let deadline = tokio::time::Instant::now() + self.lease_lifetime;
        tokio::spawn(async move {
            tokio::time::sleep_until(deadline).await;
            controller.stop_lease(&user, lease).await;
        });
        Some(lease)
    }

    async fn bind_root_turn(&self, user_id: &str, root_turn_id: &str, lease: u64) -> bool {
        if root_turn_id.is_empty() {
            return false;
        }
        let mut state = self.state.lock().await;
        if !state
            .users
            .get(user_id)
            .is_some_and(|entry| entry.leases.contains_key(&lease))
        {
            return false;
        }
        let binding = TypingBinding {
            user_id: user_id.to_string(),
            lease,
        };
        match state.root_turns.get(root_turn_id) {
            Some(existing) => existing == &binding,
            None => {
                state.root_turns.insert(root_turn_id.to_string(), binding);
                true
            }
        }
    }

    async fn stop_lease(&self, user_id: &str, lease: u64) {
        let cancel = {
            let mut state = self.state.lock().await;
            self.apply_lease_removal(&mut state, user_id, lease)
        };
        self.cancel_after_removal(user_id, cancel).await;
    }

    async fn finish(&self, reply_context: &ReplyContext) {
        let ReplyContext::RootTurn(root_turn_id) = reply_context else {
            return;
        };
        let (user_id, cancel) = {
            let mut state = self.state.lock().await;
            let Some(binding) = state.root_turns.remove(root_turn_id) else {
                return;
            };
            let cancel = self.apply_lease_removal(&mut state, &binding.user_id, binding.lease);
            (binding.user_id, cancel)
        };
        self.cancel_after_removal(&user_id, cancel).await;
    }

    /// After the last lease for a user is removed, the heartbeat is aborted and
    /// nothing would ever tell iLink to hide the typing indicator again. Mirror
    /// the reference client's stop callback with one best-effort cancel send.
    /// A failure only degrades to the previous linger-until-expiry behavior, so
    /// it is logged with the usual stage/API-code-only shape and never retried.
    async fn cancel_after_removal(&self, user_id: &str, cancel: Option<(u64, String)>) {
        if !self.enabled {
            return;
        }
        let Some((lease, context_token)) = cancel else {
            return;
        };
        // Serialize the final cancel with a new inbound start. A stale cancel must
        // never hide a newer active lease's indicator.
        let state = self.state.lock().await;
        if state.users.contains_key(user_id) {
            return;
        }
        if let Err(failure) = self.sender.cancel_typing(user_id, &context_token).await {
            log_typing_failure(lease, failure);
        }
    }

    fn spawn_typing_task(&self, user_id: &str, generation: u64) -> JoinHandle<()> {
        let sender = self.sender.clone();
        let state = self.state.clone();
        let user_id_str = user_id.to_string();
        tokio::spawn(async move {
            // Independent fixed lease deadlines own expiry and explicit cancellation.
            let normal_interval = std::time::Duration::from_secs(4);
            let max_failure_interval = std::time::Duration::from_secs(60);
            let mut failure_interval = normal_interval;
            let mut selected_lease: Option<u64> = None;
            let mut last_failure: Option<(u64, TypingSendFailure)> = None;

            loop {
                let active = {
                    let state = state.lock().await;
                    state
                        .users
                        .get(&user_id_str)
                        .and_then(latest_typing_context)
                };
                let Some((lease, context_token)) = active else {
                    break;
                };
                if selected_lease != Some(lease) {
                    selected_lease = Some(lease);
                    last_failure = None;
                    failure_interval = normal_interval;
                }

                let sleep_for = match sender.send_typing(&user_id_str, &context_token).await {
                    Ok(()) => {
                        if last_failure.take().is_some() {
                            info!("WeChat typing recovered (lease={})", lease);
                        }
                        failure_interval = normal_interval;
                        normal_interval
                    }
                    Err(failure) => {
                        let failure_key = (lease, failure);
                        if last_failure != Some(failure_key) {
                            log_typing_failure(lease, failure);
                        }
                        last_failure = Some(failure_key);
                        let (sleep_for, next_failure_interval) = typing_failure_timing(
                            failure,
                            failure_interval,
                            normal_interval,
                            max_failure_interval,
                        );
                        failure_interval = next_failure_interval;
                        sleep_for
                    }
                };
                tokio::time::sleep(sleep_for).await;
            }

            // A replaced task must never clear the newer generation. The current task owns
            // cleanup only while its generation is still the one registered for this user.
            let expired_handle = {
                let mut registry = state.lock().await;
                expire_typing_generation(&mut registry, &user_id_str, generation)
            };
            drop(expired_handle);
        })
    }
}

#[cfg(test)]
#[path = "wechat_completion_tests.rs"]
mod completion_delivery_tests;

#[cfg(test)]
mod tests {
    use super::{
        expire_typing_generation, interactive_login_options, latest_typing_context,
        remove_typing_lease, safe_split_text, saved_account_options, suppress_wechat_progress,
        typing_failure_timing, ContextTokenStore, DirectSender, RootTurnBindingBarrier,
        TypingBinding, TypingController, TypingLeaseRemoval, TypingRegistry, TypingSendFailure,
        TypingState,
    };
    use crate::morphz_bridge::{BridgeDelivery, ReplyContext};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use wechatbot::Credentials;

    #[test]
    fn saved_account_restore_never_installs_a_qr_callback() {
        let path = std::path::Path::new("/tmp/saved-wechat-credentials.json");
        let opts = saved_account_options(path);

        assert_eq!(opts.cred_path.as_deref(), path.to_str());
        assert!(opts.on_qr_url.is_none());
    }

    #[test]
    fn explicit_login_keeps_terminal_qr_onboarding() {
        let path = std::path::Path::new("/tmp/new-wechat-credentials.json");
        let opts = interactive_login_options(path);

        assert_eq!(opts.cred_path.as_deref(), path.to_str());
        assert!(opts.on_qr_url.is_some());
    }

    #[derive(Debug)]
    struct CapturedHttpRequest {
        path: String,
        authorization: Option<String>,
        body: serde_json::Value,
    }

    fn http_header_end(bytes: &[u8]) -> Option<usize> {
        bytes
            .windows(4)
            .position(|window| window == b"\r\n\r\n")
            .map(|offset| offset + 4)
    }

    async fn read_http_request(stream: &mut TcpStream) -> CapturedHttpRequest {
        let mut bytes = Vec::new();
        let header_end = loop {
            if let Some(header_end) = http_header_end(&bytes) {
                break header_end;
            }
            let mut chunk = [0_u8; 4096];
            let read = stream.read(&mut chunk).await.unwrap();
            assert!(read > 0, "HTTP client closed before sending headers");
            bytes.extend_from_slice(&chunk[..read]);
            assert!(
                bytes.len() < 64 * 1024,
                "HTTP request headers are too large"
            );
        };

        let header_text = std::str::from_utf8(&bytes[..header_end - 4]).unwrap();
        let mut lines = header_text.split("\r\n");
        let request_line = lines.next().unwrap();
        let path = request_line.split_whitespace().nth(1).unwrap().to_string();
        let mut authorization = None;
        let mut content_length = None;
        for line in lines {
            let Some((name, value)) = line.split_once(':') else {
                continue;
            };
            if name.eq_ignore_ascii_case("authorization") {
                authorization = Some(value.trim().to_string());
            }
            if name.eq_ignore_ascii_case("content-length") {
                content_length = Some(value.trim().parse::<usize>().unwrap());
            }
        }

        let content_length = content_length.expect("JSON request has Content-Length");
        while bytes.len() < header_end + content_length {
            let mut chunk = [0_u8; 4096];
            let read = stream.read(&mut chunk).await.unwrap();
            assert!(read > 0, "HTTP client closed before sending its JSON body");
            bytes.extend_from_slice(&chunk[..read]);
        }
        let body = serde_json::from_slice(&bytes[header_end..header_end + content_length]).unwrap();

        CapturedHttpRequest {
            path,
            authorization,
            body,
        }
    }

    #[tokio::test]
    async fn legal_voice_quote_is_forwarded_without_changing_reply_text() {
        use base64::{engine::general_purpose::STANDARD, Engine as _};
        use serde_json::{json, Value};
        use wechatbot::IncomingMessage;

        let wire = serde_json::from_value(json!({
            "from_user_id": "fixture-user", "to_user_id": "fixture-bot",
            "client_id": "reply-one", "create_time_ms": 1, "message_type": 1,
            "message_state": 2, "context_token": "fixture-context",
            "item_list": [{"type": 1, "text_item": {"text": "new reply"}, "ref_msg": {
                "title": "voice", "svr_id": "9007199254740993",
                "message_item": {"type": 3, "voice_item": {"text": "preview", "playtime": 1200}}
            }}]
        })).unwrap();
        let msg = IncomingMessage::from_wire(&wire).unwrap();
        let attachment = super::wechat_quote_attachment(&msg).expect("quote attachment");
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let bridge = crate::morphz_bridge::MorphzBridge::test_session(
            &format!("http://{}", listener.local_addr().unwrap()),
            std::env::temp_dir().join(format!("morphlink-quote-test-{}.json", uuid::Uuid::new_v4())),
            &msg.user_id,
            "fixture-session",
        );
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let request = read_http_request(&mut stream).await;
            let body = r#"{"event_id":"fixture-event"}"#;
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(), body
            );
            stream.write_all(response.as_bytes()).await.unwrap();
            request
        });
        let receipt = bridge.submit_message(&msg.user_id, &msg.text, vec![attachment]).await.unwrap();
        assert_eq!(receipt.event_id.as_deref(), Some("fixture-event"));
        let request = server.await.unwrap();
        assert_eq!(request.path, "/api/sessions/fixture-session/messages");
        assert_eq!(request.body["text"], "new reply");
        let attachments = request.body["attachments"].as_array().unwrap();
        assert_eq!(attachments.len(), 1);
        assert_eq!(attachments[0]["media_type"], "text/plain");
        let bytes = STANDARD.decode(attachments[0]["data_base64"].as_str().unwrap()).unwrap();
        let preview: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(preview, json!({
            "kind": "wechat_quote_preview", "message_id": "9007199254740993",
            "title": "voice", "text": preview["text"],
            "voice": {"preview_text": "preview", "duration_ms": 1200}
        }));
    }

    async fn serve_typing_requests(listener: TcpListener) -> Vec<CapturedHttpRequest> {
        let mut requests = Vec::new();
        let mut ticket_sequence = 0_u8;
        for _ in 0..4 {
            let (mut stream, _) = listener.accept().await.unwrap();
            let request = read_http_request(&mut stream).await;
            let response_body = match request.path.as_str() {
                "/ilink/bot/getconfig" => {
                    ticket_sequence += 1;
                    format!(r#"{{"typing_ticket":"ticket-{ticket_sequence}"}}"#)
                }
                "/ilink/bot/sendtyping" => "{}".to_string(),
                unexpected => panic!("unexpected local HTTP path: {unexpected}"),
            };
            requests.push(request);

            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                response_body.len(),
                response_body
            );
            stream.write_all(response.as_bytes()).await.unwrap();
            stream.shutdown().await.unwrap();
        }
        requests
    }

    /// Variant of the typing fake server that streams every captured request to
    /// the test, so tests can assert request ordering and status values without
    /// a fixed request count.
    async fn serve_captured_typing_requests(
        listener: TcpListener,
        tx: tokio::sync::mpsc::UnboundedSender<CapturedHttpRequest>,
    ) {
        let mut ticket_sequence = 0_u64;
        while let Ok((mut stream, _)) = listener.accept().await {
            let request = read_http_request(&mut stream).await;
            let response_body = match request.path.as_str() {
                "/ilink/bot/getconfig" => {
                    ticket_sequence += 1;
                    format!(r#"{{"typing_ticket":"ticket-{ticket_sequence}"}}"#)
                }
                "/ilink/bot/sendtyping" => "{}".to_string(),
                unexpected => panic!("unexpected local HTTP path: {unexpected}"),
            };
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                response_body.len(),
                response_body
            );
            if stream.write_all(response.as_bytes()).await.is_err() {
                break;
            }
            let _ = stream.shutdown().await;
            if tx.send(request).is_err() {
                break;
            }
        }
    }

    async fn next_sendtyping_request(
        rx: &mut tokio::sync::mpsc::UnboundedReceiver<CapturedHttpRequest>,
    ) -> CapturedHttpRequest {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let request = rx.recv().await.expect("typing fake server stopped");
                if request.path == "/ilink/bot/sendtyping" {
                    break request;
                }
            }
        })
        .await
        .expect("timed out waiting for a sendtyping request")
    }

    #[test]
    fn splits_on_utf8_boundaries() {
        let text = "你好".repeat(2000);
        let chunks = safe_split_text(&text, 3500);
        assert!(chunks.len() > 1);
        assert!(chunks.iter().all(|c| c.len() <= 3500));
        assert_eq!(chunks.concat(), text);
    }

    #[test]
    fn progress_is_suppressed_to_preserve_the_terminal_reply_budget() {
        let progress = BridgeDelivery::Progress {
            user_id: "user-a".to_string(),
            session_id: "session-a".to_string(),
            sequence: 1,
            text: "working".to_string(),
            kind: Some("detail".to_string()),
            thread_id: Some("thread-a".to_string()),
            terminal: false,
        };
        let reply = BridgeDelivery::Reply {
            user_id: "user-a".to_string(),
            session_id: "session-a".to_string(),
            sequence: 2,
            text: "done".to_string(),
            attachments: Vec::new(),
            reply_context: ReplyContext::Latest,
        };

        assert!(suppress_wechat_progress(&progress));
        assert!(!suppress_wechat_progress(&reply));
    }

    #[tokio::test]
    async fn old_root_turn_cannot_remove_a_newer_typing_lease() {
        let handle = tokio::spawn(std::future::pending::<()>());
        let mut registry = TypingRegistry::default();
        registry.users.insert(
            "user-a".into(),
            TypingState {
                generation: 1,
                handle,
                leases: std::collections::HashMap::from([
                    (1, "ctx-old".to_string()),
                    (2, "ctx-new".to_string()),
                ]),
            },
        );
        registry.root_turns.insert(
            "old-turn".into(),
            TypingBinding {
                user_id: "user-a".into(),
                lease: 1,
            },
        );
        registry.root_turns.insert(
            "new-turn".into(),
            TypingBinding {
                user_id: "user-a".into(),
                lease: 2,
            },
        );

        let old = registry.root_turns.remove("old-turn").unwrap();
        let (removal, handle, cancel) = remove_typing_lease(&mut registry, &old.user_id, old.lease);
        assert_eq!(removal, TypingLeaseRemoval::SelectionUnchanged);
        assert!(handle.is_none());
        assert!(cancel.is_none());
        assert!(registry.users.get("user-a").is_some_and(|entry| {
            entry.leases == std::collections::HashMap::from([(2, "ctx-new".to_string())])
        }));
        assert_eq!(
            registry
                .root_turns
                .get("new-turn")
                .map(|binding| binding.lease),
            Some(2)
        );

        if let Some(entry) = registry.users.remove("user-a") {
            entry.handle.abort();
        }
    }

    #[tokio::test]
    async fn removing_latest_typing_lease_immediately_selects_the_older_context() {
        let handle = tokio::spawn(std::future::pending::<()>());
        let mut registry = TypingRegistry::default();
        registry.users.insert(
            "user-a".into(),
            TypingState {
                generation: 1,
                handle,
                leases: std::collections::HashMap::from([
                    (1, "ctx-old".to_string()),
                    (2, "ctx-new".to_string()),
                ]),
            },
        );

        let (removal, removed_handle, cancel) = remove_typing_lease(&mut registry, "user-a", 2);
        assert_eq!(removal, TypingLeaseRemoval::SelectionChanged);
        assert!(removed_handle.is_none());
        assert!(cancel.is_none());
        assert_eq!(
            registry.users.get("user-a").and_then(latest_typing_context),
            Some((1, "ctx-old".to_string()))
        );

        if let Some(entry) = registry.users.remove("user-a") {
            entry.handle.abort();
        }
    }

    #[tokio::test]
    async fn typing_expiry_cleanup_is_generation_safe() {
        let handle = tokio::spawn(std::future::pending::<()>());
        let mut registry = TypingRegistry::default();
        registry.users.insert(
            "user-a".into(),
            TypingState {
                generation: 2,
                handle,
                leases: std::collections::HashMap::from([(7, "ctx-current".to_string())]),
            },
        );
        registry.root_turns.insert(
            "turn-a".into(),
            TypingBinding {
                user_id: "user-a".into(),
                lease: 7,
            },
        );

        assert!(expire_typing_generation(&mut registry, "user-a", 1).is_none());
        assert!(registry.users.contains_key("user-a"));
        assert!(registry.root_turns.contains_key("turn-a"));

        let expired_handle = expire_typing_generation(&mut registry, "user-a", 2).unwrap();
        expired_handle.abort();
        assert!(!registry.users.contains_key("user-a"));
        assert!(!registry.root_turns.contains_key("turn-a"));
    }

    #[test]
    fn missing_typing_ticket_keeps_normal_cadence_while_failures_back_off() {
        let normal = std::time::Duration::from_secs(4);
        let max = std::time::Duration::from_secs(60);
        assert_eq!(
            typing_failure_timing(
                TypingSendFailure::MissingTicket,
                std::time::Duration::from_secs(32),
                normal,
                max,
            ),
            (normal, normal)
        );
        assert_eq!(
            typing_failure_timing(TypingSendFailure::Credentials, normal, normal, max),
            (normal, std::time::Duration::from_secs(8))
        );
        assert_eq!(
            typing_failure_timing(
                TypingSendFailure::Credentials,
                std::time::Duration::from_secs(60),
                normal,
                max,
            ),
            (max, max)
        );
    }

    #[tokio::test]
    async fn direct_sender_typing_uses_context_ticket_and_rotated_credentials() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(serve_typing_requests(listener));
        let path = std::env::temp_dir().join(format!(
            "morphlink-wechat-creds-{}.json",
            uuid::Uuid::new_v4()
        ));
        let first = Credentials {
            token: "test-token-1".to_string(),
            base_url,
            account_id: "bot-account".to_string(),
            user_id: "bot-self".to_string(),
            saved_at: None,
        };
        tokio::fs::write(&path, serde_json::to_vec(&first).unwrap())
            .await
            .unwrap();
        let sender = DirectSender::new(path.clone(), &first);

        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            sender.send_typing("peer-user", "context-one"),
        )
        .await
        .unwrap()
        .unwrap();

        let mut rotated = first.clone();
        rotated.token = "test-token-2".to_string();
        tokio::fs::write(&path, serde_json::to_vec(&rotated).unwrap())
            .await
            .unwrap();
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            sender.send_typing("peer-user", "context-two"),
        )
        .await
        .unwrap()
        .unwrap();

        let requests = tokio::time::timeout(std::time::Duration::from_secs(5), server)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(requests.len(), 4);

        assert_eq!(requests[0].path, "/ilink/bot/getconfig");
        assert_eq!(
            requests[0].authorization.as_deref(),
            Some("Bearer test-token-1")
        );
        assert_eq!(
            requests[0].body["ilink_user_id"].as_str(),
            Some("peer-user")
        );
        assert_eq!(
            requests[0].body["context_token"].as_str(),
            Some("context-one")
        );

        assert_eq!(requests[1].path, "/ilink/bot/sendtyping");
        assert_eq!(
            requests[1].authorization.as_deref(),
            Some("Bearer test-token-1")
        );
        assert_eq!(requests[1].body["typing_ticket"].as_str(), Some("ticket-1"));
        assert_eq!(requests[1].body["status"].as_i64(), Some(1));
        assert!(requests[1].body.get("context_token").is_none());

        assert_eq!(requests[2].path, "/ilink/bot/getconfig");
        assert_eq!(
            requests[2].authorization.as_deref(),
            Some("Bearer test-token-2")
        );
        assert_eq!(
            requests[2].body["context_token"].as_str(),
            Some("context-two")
        );

        assert_eq!(requests[3].path, "/ilink/bot/sendtyping");
        assert_eq!(
            requests[3].authorization.as_deref(),
            Some("Bearer test-token-2")
        );
        assert_eq!(requests[3].body["typing_ticket"].as_str(), Some("ticket-2"));
        assert_eq!(requests[3].body["status"].as_i64(), Some(1));

        rotated.user_id = "other-bot".to_string();
        tokio::fs::write(&path, serde_json::to_vec(&rotated).unwrap())
            .await
            .unwrap();
        assert_eq!(
            sender.send_typing("peer-user", "context-three").await,
            Err(TypingSendFailure::Credentials)
        );

        let _ = tokio::fs::remove_file(&path).await;
    }

    #[tokio::test]
    async fn typing_finish_posts_cancel_only_after_the_last_turn() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let server = tokio::spawn(serve_captured_typing_requests(listener, tx));
        let path = std::env::temp_dir().join(format!(
            "morphlink-wechat-creds-{}.json",
            uuid::Uuid::new_v4()
        ));
        let creds = Credentials {
            token: "test-token".to_string(),
            base_url,
            account_id: "bot-account".to_string(),
            user_id: "bot-self".to_string(),
            saved_at: None,
        };
        tokio::fs::write(&path, serde_json::to_vec(&creds).unwrap())
            .await
            .unwrap();
        let controller = TypingController::new(DirectSender::new(path.clone(), &creds), true);

        // Two inbound turns for one user share a single heartbeat.
        let old_lease = controller
            .start_typing("peer-user", "context-old")
            .await
            .unwrap();
        assert!(
            controller
                .bind_root_turn("peer-user", "turn-old", old_lease)
                .await
        );
        assert_eq!(
            next_sendtyping_request(&mut rx).await.body["status"].as_i64(),
            Some(1)
        );
        let new_lease = controller
            .start_typing("peer-user", "context-new")
            .await
            .unwrap();
        assert!(
            controller
                .bind_root_turn("peer-user", "turn-new", new_lease)
                .await
        );
        assert_eq!(
            next_sendtyping_request(&mut rx).await.body["status"].as_i64(),
            Some(1)
        );

        // The newest turn finishing first only changes the selected context: an
        // older turn still needs typing, which must resume immediately without
        // any cancel in between.
        controller
            .finish(&ReplyContext::RootTurn("turn-new".into()))
            .await;
        let resumed = next_sendtyping_request(&mut rx).await;
        assert_eq!(resumed.body["status"].as_i64(), Some(1));
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(750), async {
                let request = next_sendtyping_request(&mut rx).await;
                panic!("unexpected sendtyping after a partial finish: {request:?}");
            })
            .await
            .is_err(),
            "no sendtyping may follow a partial finish before the next heartbeat"
        );

        // Finishing the final active turn must explicitly cancel the
        // server-side indicator; otherwise it lingers after the last reply.
        controller
            .finish(&ReplyContext::RootTurn("turn-old".into()))
            .await;
        let cancel = next_sendtyping_request(&mut rx).await;
        assert_eq!(cancel.body["status"].as_i64(), Some(2));

        // A cancelled old root and duplicate terminals must preserve newer work.
        let a = controller.start_typing("peer-user", "a").await.unwrap();
        controller.bind_root_turn("peer-user", "a", a).await;
        next_sendtyping_request(&mut rx).await;
        let b = controller.start_typing("peer-user", "b").await.unwrap();
        controller.bind_root_turn("peer-user", "b", b).await;
        next_sendtyping_request(&mut rx).await;
        controller.finish(&ReplyContext::RootTurn("a".into())).await;
        controller.finish(&ReplyContext::RootTurn("a".into())).await;
        controller.finish(&ReplyContext::Latest).await;
        assert!(controller.state.lock().await.users["peer-user"].leases.contains_key(&b));
        assert!(tokio::time::timeout(std::time::Duration::from_millis(100), rx.recv()).await.is_err());
        controller.finish(&ReplyContext::RootTurn("b".into())).await;
        assert_eq!(next_sendtyping_request(&mut rx).await.body["status"], 2);

        // New input cannot postpone an older lease's fixed deadline.
        let mut short = TypingController::new(DirectSender::new(path.clone(), &creds), true);
        short.lease_lifetime = std::time::Duration::from_millis(150);
        let old = short.start_typing("peer-user", "expiry-old").await.unwrap();
        short.bind_root_turn("peer-user", "expiry-old", old).await;
        next_sendtyping_request(&mut rx).await;
        short.lease_lifetime = std::time::Duration::from_millis(500);
        let new = short.start_typing("peer-user", "expiry-new").await.unwrap();
        short.bind_root_turn("peer-user", "expiry-new", new).await;
        next_sendtyping_request(&mut rx).await;
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        {
            let state = short.state.lock().await;
            assert!(!state.users["peer-user"].leases.contains_key(&old));
            assert!(state.users["peer-user"].leases.contains_key(&new));
        }
        assert_eq!(next_sendtyping_request(&mut rx).await.body["status"], 2);
        assert!(short.state.lock().await.users.is_empty());

        server.abort();
        let _ = tokio::fs::remove_file(&path).await;
    }

    #[tokio::test]
    async fn delivery_poll_waits_until_root_turn_binding_is_durable() {
        let path = std::env::temp_dir().join(format!(
            "morphlink-context-tokens-{}.json",
            uuid::Uuid::new_v4()
        ));
        let store = ContextTokenStore::at(path.clone());
        let barrier = RootTurnBindingBarrier::default();
        let binding_guard = barrier.enter().await;
        let poll_barrier = barrier.clone();
        let poll_store = store.clone();
        let poll = tokio::spawn(async move {
            let _poll_guard = poll_barrier.enter().await;
            poll_store
                .resolve("user-a", &ReplyContext::RootTurn("turn-a".into()))
                .await
        });

        tokio::task::yield_now().await;
        assert!(!poll.is_finished());
        assert!(store
            .bind_root_turn("user-a", "turn-a", "ctx-a")
            .await
            .unwrap());
        drop(binding_guard);
        assert_eq!(
            tokio::time::timeout(std::time::Duration::from_secs(1), poll)
                .await
                .unwrap()
                .unwrap()
                .unwrap(),
            "ctx-a"
        );

        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn concurrent_context_token_updates_reload_to_final_memory_state() {
        let path = std::env::temp_dir().join(format!(
            "morphlink-context-tokens-{}.json",
            uuid::Uuid::new_v4()
        ));
        let store = ContextTokenStore::at(path.clone());
        let mut updates = Vec::new();
        for index in 0..24 {
            let update_store = store.clone();
            updates.push(tokio::spawn(async move {
                let token = format!("ctx-{index}");
                let turn = format!("turn-{index}");
                update_store.remember("user-a", &token).await.unwrap();
                assert!(update_store
                    .bind_root_turn("user-a", &turn, &token)
                    .await
                    .unwrap());
            }));
        }
        for update in updates {
            update.await.unwrap();
        }
        store.remember("user-a", "ctx-final").await.unwrap();
        assert!(store
            .bind_root_turn("user-a", "turn-final", "ctx-final")
            .await
            .unwrap());

        let expected = store.state.lock().await.clone();
        let reloaded = ContextTokenStore::at(path.clone());
        let actual = reloaded.state.lock().await.clone();
        assert_eq!(actual, expected);

        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn root_turn_tokens_survive_restart_and_out_of_order_completion() {
        let path = std::env::temp_dir().join(format!(
            "morphlink-context-tokens-{}.json",
            uuid::Uuid::new_v4()
        ));
        let store = ContextTokenStore::at(path.clone());

        store.remember("user-a", "ctx-a").await.unwrap();
        assert!(store
            .bind_root_turn("user-a", "turn-a", "ctx-a")
            .await
            .unwrap());
        store.remember("user-a", "ctx-b").await.unwrap();
        assert!(store
            .bind_root_turn("user-a", "turn-b", "ctx-b")
            .await
            .unwrap());

        // Proactive delivery may use the mutable latest ticket, but Runtime
        // terminal turns retain their immutable per-turn tickets.
        assert_eq!(
            store
                .resolve("user-a", &ReplyContext::Latest)
                .await
                .unwrap(),
            "ctx-b"
        );

        let reloaded = ContextTokenStore::at(path.clone());
        assert_eq!(
            reloaded
                .resolve("user-a", &ReplyContext::RootTurn("turn-b".into()))
                .await
                .unwrap(),
            "ctx-b"
        );
        assert_eq!(
            reloaded
                .resolve("user-a", &ReplyContext::RootTurn("turn-a".into()))
                .await
                .unwrap(),
            "ctx-a"
        );
        // Every chunk of one terminal delivery resolves to the same ticket.
        assert_eq!(
            reloaded
                .resolve("user-a", &ReplyContext::RootTurn("turn-a".into()))
                .await
                .unwrap(),
            "ctx-a"
        );

        // Simulate B completing before A. Cleaning B must not disturb A.
        reloaded
            .forget(&ReplyContext::RootTurn("turn-b".into()))
            .await
            .unwrap();
        assert!(reloaded
            .resolve("user-a", &ReplyContext::RootTurn("turn-b".into()))
            .await
            .is_err());
        assert_eq!(
            reloaded
                .resolve("user-a", &ReplyContext::RootTurn("turn-a".into()))
                .await
                .unwrap(),
            "ctx-a"
        );

        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn conflicting_root_turn_rebinding_is_rejected() {
        let path = std::env::temp_dir().join(format!(
            "morphlink-context-tokens-{}.json",
            uuid::Uuid::new_v4()
        ));
        let store = ContextTokenStore::at(path.clone());

        assert!(store
            .bind_root_turn("user-a", "turn-a", "ctx-a")
            .await
            .unwrap());
        assert!(store
            .bind_root_turn("user-a", "turn-a", "ctx-a")
            .await
            .unwrap());
        assert!(!store
            .bind_root_turn("user-a", "turn-a", "ctx-b")
            .await
            .unwrap());
        assert!(!store
            .bind_root_turn("user-b", "turn-a", "ctx-a")
            .await
            .unwrap());
        assert_eq!(
            store
                .resolve("user-a", &ReplyContext::RootTurn("turn-a".into()))
                .await
                .unwrap(),
            "ctx-a"
        );

        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn runtime_delivery_never_falls_back_to_latest_without_a_root_turn() {
        let path = std::env::temp_dir().join(format!(
            "morphlink-context-tokens-{}.json",
            uuid::Uuid::new_v4()
        ));
        let store = ContextTokenStore::at(path.clone());
        store.remember("user-a", "latest-token").await.unwrap();

        assert_eq!(
            store
                .resolve("user-a", &ReplyContext::Latest)
                .await
                .unwrap(),
            "latest-token"
        );
        assert!(store
            .resolve("user-a", &ReplyContext::MissingRootTurn)
            .await
            .is_err());
        assert!(store
            .resolve("user-a", &ReplyContext::RootTurn("unknown-turn".into()))
            .await
            .is_err());

        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn legacy_latest_token_file_is_loaded_and_upgraded() {
        let path = std::env::temp_dir().join(format!(
            "morphlink-context-tokens-{}.json",
            uuid::Uuid::new_v4()
        ));
        std::fs::write(&path, r#"{"user-a":"legacy-token"}"#).unwrap();

        let store = ContextTokenStore::at(path.clone());
        assert_eq!(
            store
                .resolve("user-a", &ReplyContext::Latest)
                .await
                .unwrap(),
            "legacy-token"
        );
        assert!(store
            .bind_root_turn("user-a", "turn-a", "legacy-token")
            .await
            .unwrap());

        let upgraded: super::ContextTokenFile =
            serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        assert_eq!(upgraded.version, 2);
        assert_eq!(
            upgraded.latest.get("user-a").map(String::as_str),
            Some("legacy-token")
        );
        assert_eq!(
            upgraded
                .root_turns
                .get("turn-a")
                .map(|bound| bound.context_token.as_str()),
            Some("legacy-token")
        );

        let _ = std::fs::remove_file(&path);
    }
}

// Keep morphz_bridge referenced for docs readability.
#[allow(unused_imports)]
use morphz_bridge as _bridge_docs;
