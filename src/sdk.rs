//! Public SDK surface for MorphLink.
//!
//! This module is the stable entry point for desktop or third-party
//! applications: account management, login, channel start/stop, and the
//! message bridge configuration live here. The `morphlink` binary is a thin
//! CLI shell over these functions; channel internals stay in
//! [`crate::channels`].

use crate::channels;
use crate::hotload;
use anyhow::{anyhow, Result};
use std::path::PathBuf;

/// A messaging channel MorphLink can bridge to Morphz.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Channel {
    WeChat,
    WeCom,
    Telegram,
    Discord,
    Feishu,
    DingTalk,
}

impl Channel {
    /// Every supported channel, in display order.
    pub const ALL: [Channel; 6] = [
        Channel::WeChat,
        Channel::WeCom,
        Channel::Telegram,
        Channel::Discord,
        Channel::Feishu,
        Channel::DingTalk,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Channel::WeChat => "wechat",
            Channel::WeCom => "wecom",
            Channel::Telegram => "telegram",
            Channel::Discord => "discord",
            Channel::Feishu => "feishu",
            Channel::DingTalk => "dingtalk",
        }
    }

    /// Parse a CLI/API channel name (`wechat | wecom | telegram | discord |
    /// feishu | dingtalk`).
    pub fn parse(name: &str) -> Option<Self> {
        match name {
            "wechat" => Some(Channel::WeChat),
            "wecom" => Some(Channel::WeCom),
            "telegram" => Some(Channel::Telegram),
            "discord" => Some(Channel::Discord),
            "feishu" => Some(Channel::Feishu),
            "dingtalk" => Some(Channel::DingTalk),
            _ => None,
        }
    }

    /// Heading used when listing this channel's accounts.
    pub fn accounts_title(self) -> &'static str {
        match self {
            Channel::WeChat => "Logged-in WeChat accounts:",
            Channel::WeCom => "Logged-in WeCom accounts:",
            Channel::Telegram => "Logged-in Telegram bots:",
            Channel::Discord => "Logged-in Discord bots:",
            Channel::Feishu => "Logged-in Feishu apps:",
            Channel::DingTalk => "Logged-in DingTalk apps:",
        }
    }

    /// Noun used in `status` summaries (`account`, `bot`, `app`).
    pub fn status_noun(self) -> &'static str {
        match self {
            Channel::WeChat | Channel::WeCom => "account",
            Channel::Telegram | Channel::Discord => "bot",
            Channel::Feishu | Channel::DingTalk => "app",
        }
    }
}

/// Connection parameters for the Morphz gateway.
#[derive(Clone, Debug)]
pub struct GatewayConfig {
    pub url: String,
    pub token: String,
    /// AI reply timeout in seconds.
    pub timeout: u64,
}

impl Default for GatewayConfig {
    fn default() -> Self {
        GatewayConfig {
            url: "http://127.0.0.1:8808".to_string(),
            token: "wechat".to_string(),
            timeout: 600,
        }
    }
}

/// One configured account visible through the SDK.
#[derive(Clone, Debug)]
pub struct AccountInfo {
    pub channel: Channel,
    /// Credential file name (not the full path).
    pub file: String,
    /// Account identity (user_id / bot_id / app_id / client_id) when readable.
    pub identity: Option<String>,
}

/// Run the interactive login flow for one channel (QR scan or credential
/// prompt, depending on the channel).
pub async fn login(channel: Channel) -> Result<()> {
    match channel {
        Channel::WeChat => channels::wechat::login().await,
        Channel::WeCom => channels::wecom::login().await,
        Channel::Telegram => channels::telegram::login().await,
        Channel::Discord => channels::discord::login().await,
        Channel::Feishu => channels::feishu::login().await,
        Channel::DingTalk => channels::dingtalk::login().await,
    }
}

fn credential_files(channel: Channel) -> Vec<PathBuf> {
    match channel {
        Channel::WeChat => channels::wechat::list_accounts(),
        Channel::WeCom => channels::wecom::list_accounts(),
        Channel::Telegram => channels::telegram::list_accounts(),
        Channel::Discord => channels::discord::list_accounts(),
        Channel::Feishu => channels::feishu::list_accounts(),
        Channel::DingTalk => channels::dingtalk::list_accounts(),
    }
}

async fn identity_of(channel: Channel, path: &PathBuf) -> Option<String> {
    match channel {
        Channel::WeChat => channels::wechat::read_user_id(path).await,
        Channel::WeCom => channels::wecom::read_bot_id(path),
        Channel::Telegram => channels::telegram::read_bot_id(path),
        Channel::Discord => channels::discord::read_bot_id(path),
        Channel::Feishu => channels::feishu::read_app_id(path),
        Channel::DingTalk => channels::dingtalk::read_client_id(path),
    }
}

/// List the configured accounts of one channel.
pub async fn list_accounts(channel: Channel) -> Vec<AccountInfo> {
    let mut out = Vec::new();
    for path in credential_files(channel) {
        let file = path
            .file_name()
            .unwrap_or_default()
            .to_string_lossy()
            .to_string();
        let identity = identity_of(channel, &path).await;
        out.push(AccountInfo {
            channel,
            file,
            identity,
        });
    }
    out
}

/// Whether this channel also has environment-variable credentials.
pub fn has_env_creds(channel: Channel) -> bool {
    match channel {
        Channel::WeChat => false,
        Channel::WeCom => channels::wecom::has_env_creds(),
        Channel::Telegram => channels::telegram::has_env_creds(),
        Channel::Discord => channels::discord::has_env_creds(),
        Channel::Feishu => channels::feishu::has_env_creds(),
        Channel::DingTalk => channels::dingtalk::has_env_creds(),
    }
}

/// Short environment status line; WeChat has no env credentials and returns
/// `None`.
pub fn env_status_line(channel: Channel) -> Option<String> {
    match channel {
        Channel::WeChat => None,
        Channel::WeCom => Some(channels::wecom::status_line()),
        Channel::Telegram => Some(channels::telegram::status_line()),
        Channel::Discord => Some(channels::discord::status_line()),
        Channel::Feishu => Some(channels::feishu::status_line()),
        Channel::DingTalk => Some(channels::dingtalk::status_line()),
    }
}

/// Explanation shown when `logout` finds no file credentials.
pub fn logout_empty_hint(channel: Channel) -> String {
    match channel {
        Channel::WeChat => "No WeChat accounts to logout.".to_string(),
        Channel::WeCom => "No MorphLink WeCom file credentials.\nIf a bot still starts, it is using environment variables.".to_string(),
        Channel::Telegram => "No MorphLink Telegram file credentials.\nIf a bot still starts, TELEGRAM_BOT_TOKEN is set.".to_string(),
        Channel::Discord => "No MorphLink Discord file credentials.\nIf a bot still starts, DISCORD_BOT_TOKEN is set.".to_string(),
        Channel::Feishu => "No MorphLink Feishu file credentials.\nIf an app still starts, FEISHU_APP_ID/FEISHU_APP_SECRET are set.".to_string(),
        Channel::DingTalk => "No MorphLink DingTalk file credentials.\nIf an app still starts, DINGTALK_CLIENT_ID/DINGTALK_CLIENT_SECRET are set.".to_string(),
    }
}

/// Extra note printed after a successful logout (e.g. stores left untouched).
pub fn logout_note(channel: Channel) -> Option<&'static str> {
    match channel {
        Channel::WeCom => Some("wecom-cli store (~/.config/wecom) was left untouched."),
        _ => None,
    }
}

/// Remove the credential file at 1-based `index` in [`list_accounts`] order.
/// Out-of-range indexes clamp to the nearest valid entry, matching the
/// historical CLI behavior. Returns the removed path.
pub async fn logout(channel: Channel, index: usize) -> Result<PathBuf> {
    let files = credential_files(channel);
    if files.is_empty() {
        return Err(anyhow!("no {} accounts to logout", channel.name()));
    }
    let index = index.max(1).min(files.len());
    let path = files[index - 1].clone();
    if channel == Channel::WeChat {
        tokio::fs::remove_file(&path).await?;
    } else {
        std::fs::remove_file(&path)?;
    }
    Ok(path)
}

/// Handle over the running channel tasks.
pub struct RunningBridge {
    handles: Vec<tokio::task::JoinHandle<()>>,
}

impl RunningBridge {
    pub fn task_count(&self) -> usize {
        self.handles.len()
    }

    /// Wait until every channel task exits (normally Ctrl+C).
    pub async fn wait(self) {
        for handle in self.handles {
            let _ = handle.await;
        }
    }
}

fn not_configured_hint(channel: Option<Channel>) -> String {
    match channel {
        Some(Channel::WeChat) => {
            "No WeChat accounts found. Run `morphlink login` first.".to_string()
        }
        Some(Channel::WeCom) => {
            if channels::wecom::has_wecom_cli_store() {
                "WeCom is not configured. A wecom-cli account was detected but is not used unless you import it during `morphlink login --channel wecom`.".to_string()
            } else {
                "WeCom is not configured. Run `morphlink login --channel wecom`.".to_string()
            }
        }
        Some(Channel::Telegram) => {
            "Telegram is not configured. Run `morphlink login --channel telegram`.".to_string()
        }
        Some(Channel::Discord) => {
            "Discord is not configured. Run `morphlink login --channel discord`.".to_string()
        }
        Some(Channel::Feishu) => {
            "Feishu is not configured. Run `morphlink login --channel feishu`.".to_string()
        }
        Some(Channel::DingTalk) => {
            "DingTalk is not configured. Run `morphlink login --channel dingtalk`.".to_string()
        }
        None => "No channels configured. Run `morphlink login` (WeChat), `morphlink login --channel wecom`, `morphlink login --channel telegram`, `morphlink login --channel discord`, or `morphlink login --channel feishu`.".to_string(),
    }
}

/// Start every configured account of the requested channels and bridge them
/// to the Morphz gateway. `channel: None` starts every configured channel.
///
/// Each wanted channel's credential directory is watched while running: a
/// `login` that drops a new credential file starts that account within a few
/// seconds, a same-identity re-login restarts it, and a removed file stops
/// it — all without restarting the service.
pub async fn start(config: &GatewayConfig, channel: Option<Channel>) -> RunningBridge {
    let want = |c: Channel| channel.map_or(true, |s| s == c);

    let url = &config.url;
    let token = &config.token;
    let timeout = config.timeout;

    let wechat_accounts = if want(Channel::WeChat) {
        channels::wechat::list_accounts()
    } else {
        Vec::new()
    };
    let wecom_accounts = if want(Channel::WeCom) {
        channels::wecom::list_accounts()
    } else {
        Vec::new()
    };
    let wecom_env = want(Channel::WeCom) && channels::wecom::has_env_creds();
    let wecom_ready = want(Channel::WeCom) && channels::wecom::is_configured();
    let telegram_accounts = if want(Channel::Telegram) {
        channels::telegram::list_accounts()
    } else {
        Vec::new()
    };
    let telegram_env = want(Channel::Telegram) && channels::telegram::has_env_creds();
    let telegram_ready = want(Channel::Telegram) && channels::telegram::is_configured();
    let discord_accounts = if want(Channel::Discord) {
        channels::discord::list_accounts()
    } else {
        Vec::new()
    };
    let discord_env = want(Channel::Discord) && channels::discord::has_env_creds();
    let discord_ready = want(Channel::Discord) && channels::discord::is_configured();
    let feishu_accounts = if want(Channel::Feishu) {
        channels::feishu::list_accounts()
    } else {
        Vec::new()
    };
    let feishu_env = want(Channel::Feishu) && channels::feishu::has_env_creds();
    let feishu_ready = want(Channel::Feishu) && channels::feishu::is_configured();
    let dingtalk_accounts = if want(Channel::DingTalk) {
        channels::dingtalk::list_accounts()
    } else {
        Vec::new()
    };
    let dingtalk_env = want(Channel::DingTalk) && channels::dingtalk::has_env_creds();
    let dingtalk_ready = want(Channel::DingTalk) && channels::dingtalk::is_configured();

    if wechat_accounts.is_empty()
        && !wecom_ready
        && !telegram_ready
        && !discord_ready
        && !feishu_ready
        && !dingtalk_ready
    {
        println!("{}", not_configured_hint(channel));
        println!("No accounts yet; watching credential directories for new logins.");
    }

    let mut handles = Vec::new();

    if want(Channel::WeChat) {
        if wechat_accounts.is_empty() {
            println!("WeChat: no accounts yet; watching for new logins.");
        }
        let url = url.clone();
        let token = token.clone();
        handles.push(tokio::spawn(async move {
            hotload::watch_accounts(
                "wechat",
                None,
                channels::wechat::list_accounts,
                |p| async move { channels::wechat::read_user_id(&p).await },
                move |path| {
                    let url = url.clone();
                    let token = token.clone();
                    async move {
                        let _ = channels::wechat::run_account(path, url, token, timeout).await;
                    }
                },
            )
            .await;
        }));
    }

    if wecom_env {
        println!("Starting WeCom from environment...");
        let url = url.clone();
        let token = token.clone();
        handles.push(tokio::spawn(async move {
            if let Err(e) = channels::wecom::run(url, token, timeout).await {
                tracing::error!("wecom env channel stopped: {e}");
            }
        }));
    }

    if want(Channel::WeCom) {
        if wecom_accounts.is_empty() && !wecom_env {
            if channels::wecom::has_wecom_cli_store() {
                println!(
                    "WeCom: no accounts yet (wecom-cli store detected, unused; import during `morphlink login --channel wecom` if you want it). Watching for new logins."
                );
            } else {
                println!("WeCom: no accounts yet; watching for new logins.");
            }
        }
        let skip = channels::wecom::env_bot_id();
        let url = url.clone();
        let token = token.clone();
        handles.push(tokio::spawn(async move {
            hotload::watch_accounts(
                "wecom",
                skip,
                channels::wecom::list_accounts,
                |p| async move { channels::wecom::read_bot_id(&p) },
                move |path| {
                    let url = url.clone();
                    let token = token.clone();
                    async move {
                        if let Err(e) =
                            channels::wecom::run_account(path, url, token, timeout).await
                        {
                            tracing::error!("wecom channel stopped: {e}");
                        }
                    }
                },
            )
            .await;
        }));
    }

    if telegram_env {
        println!("Starting Telegram from environment...");
        let url = url.clone();
        let token = token.clone();
        handles.push(tokio::spawn(async move {
            if let Err(e) = channels::telegram::run(url, token, timeout).await {
                tracing::error!("telegram env channel stopped: {e}");
            }
        }));
    }

    if want(Channel::Telegram) {
        if telegram_accounts.is_empty() && !telegram_env {
            println!("Telegram: no accounts yet; watching for new logins.");
        }
        let skip = channels::telegram::env_bot_id();
        let url = url.clone();
        let token = token.clone();
        handles.push(tokio::spawn(async move {
            hotload::watch_accounts(
                "telegram",
                skip,
                channels::telegram::list_accounts,
                |p| async move { channels::telegram::read_bot_id(&p) },
                move |path| {
                    let url = url.clone();
                    let token = token.clone();
                    async move {
                        if let Err(e) =
                            channels::telegram::run_account(path, url, token, timeout).await
                        {
                            tracing::error!("telegram channel stopped: {e}");
                        }
                    }
                },
            )
            .await;
        }));
    }

    if discord_env {
        println!("Starting Discord from environment...");
        let url = url.clone();
        let token = token.clone();
        handles.push(tokio::spawn(async move {
            if let Err(e) = channels::discord::run(url, token, timeout).await {
                tracing::error!("discord env channel stopped: {e}");
            }
        }));
    }

    if want(Channel::Discord) {
        if discord_accounts.is_empty() && !discord_env {
            println!("Discord: no accounts yet; watching for new logins.");
        }
        let skip = channels::discord::env_bot_id();
        let url = url.clone();
        let token = token.clone();
        handles.push(tokio::spawn(async move {
            hotload::watch_accounts(
                "discord",
                skip,
                channels::discord::list_accounts,
                |p| async move { channels::discord::read_bot_id(&p) },
                move |path| {
                    let url = url.clone();
                    let token = token.clone();
                    async move {
                        if let Err(e) =
                            channels::discord::run_account(path, url, token, timeout).await
                        {
                            tracing::error!("discord channel stopped: {e}");
                        }
                    }
                },
            )
            .await;
        }));
    }

    if feishu_env {
        println!("Starting Feishu from environment...");
        let url = url.clone();
        let token = token.clone();
        handles.push(tokio::spawn(async move {
            if let Err(e) = channels::feishu::run(url, token, timeout).await {
                tracing::error!("feishu env channel stopped: {e}");
            }
        }));
    }

    if want(Channel::Feishu) {
        if feishu_accounts.is_empty() && !feishu_env {
            println!("Feishu: no accounts yet; watching for new logins.");
        }
        let skip = channels::feishu::env_app_id();
        let url = url.clone();
        let token = token.clone();
        handles.push(tokio::spawn(async move {
            hotload::watch_accounts(
                "feishu",
                skip,
                channels::feishu::list_accounts,
                |p| async move { channels::feishu::read_app_id(&p) },
                move |path| {
                    let url = url.clone();
                    let token = token.clone();
                    async move {
                        if let Err(e) =
                            channels::feishu::run_account(path, url, token, timeout).await
                        {
                            tracing::error!("feishu channel stopped: {e}");
                        }
                    }
                },
            )
            .await;
        }));
    }

    if dingtalk_env {
        println!("Starting DingTalk from environment...");
        let url = url.clone();
        let token = token.clone();
        handles.push(tokio::spawn(async move {
            if let Err(e) = channels::dingtalk::run(url, token, timeout).await {
                tracing::error!("dingtalk env channel stopped: {e}");
            }
        }));
    }

    if want(Channel::DingTalk) {
        if dingtalk_accounts.is_empty() && !dingtalk_env {
            println!("DingTalk: no accounts yet; watching for new logins.");
        }
        let skip = channels::dingtalk::env_client_id();
        let url = url.clone();
        let token = token.clone();
        handles.push(tokio::spawn(async move {
            hotload::watch_accounts(
                "dingtalk",
                skip,
                channels::dingtalk::list_accounts,
                |p| async move { channels::dingtalk::read_client_id(&p) },
                move |path| {
                    let url = url.clone();
                    let token = token.clone();
                    async move {
                        if let Err(e) =
                            channels::dingtalk::run_account(path, url, token, timeout).await
                        {
                            tracing::error!("dingtalk channel stopped: {e}");
                        }
                    }
                },
            )
            .await;
        }));
    }

    RunningBridge { handles }
}
