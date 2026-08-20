//! Thin CLI shell over the MorphLink SDK (`morphlink::sdk`).
//!
//! All channel behavior — login, account listing, logout, and the running
//! bridge — lives in the library; this binary only parses arguments, prompts,
//! and prints.

use anyhow::{anyhow, Result};
use clap::{Parser, Subcommand};
use morphlink::sdk::{self, Channel, GatewayConfig};
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(
    name = "morphlink",
    about = "MorphLink - multi-channel bridge from messaging apps to Morphz"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Login a channel account (WeChat QR, WeCom QR, Telegram/Discord bot token, Feishu/DingTalk app credentials)
    Login {
        /// Channel to login: wechat | wecom | telegram | discord | feishu | dingtalk
        #[arg(long, default_value = "wechat")]
        channel: String,
    },
    /// Start configured channel adapters
    Start {
        #[arg(long, default_value = "http://127.0.0.1:8808")]
        url: String,
        #[arg(long, default_value = "wechat")]
        token: String,
        /// AI reply timeout in seconds
        #[arg(long, default_value_t = 600)]
        timeout: u64,
        /// wechat | wecom | telegram | discord | feishu | dingtalk | all (default: every configured channel)
        #[arg(long)]
        channel: Option<String>,
    },
    /// List logged-in / configured accounts
    Accounts,
    /// Logout (remove a specific WeChat account, or WeCom/Telegram/Discord/Feishu/DingTalk file credentials)
    Logout {
        #[arg(long, default_value = "wechat")]
        channel: String,
    },
    /// Status
    Status,
}

fn parse_channel(name: &str) -> Result<Channel> {
    Channel::parse(name).ok_or_else(|| {
        anyhow!("unknown channel `{name}` (wechat|wecom|telegram|discord|feishu|dingtalk)")
    })
}

#[tokio::main]
async fn main() -> Result<()> {
    // With RUST_LOG unset, EnvFilter defaults to ERROR only, which silently
    // discarded every delivery-failure warning in the channels.
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("morphlink=info")),
        )
        .init();

    let cli = Cli::parse();

    match cli.command {
        Commands::Login { channel } => {
            sdk::login(parse_channel(&channel)?).await?;
        }
        Commands::Start {
            url,
            token,
            timeout,
            channel,
        } => {
            let channel = match channel.as_deref() {
                None | Some("all") => None,
                Some(name) => Some(parse_channel(name).map_err(|_| {
                    anyhow!(
                        "unknown channel `{name}` (wechat|wecom|telegram|discord|feishu|dingtalk|all)"
                    )
                })?),
            };
            let config = GatewayConfig {
                url,
                token,
                timeout,
            };
            let bridge = sdk::start(&config, channel).await;
            println!(
                "\nmorphlink running with {} task(s) (ctrl+c to quit)\n",
                bridge.task_count()
            );
            bridge.wait().await;
        }
        Commands::Accounts => {
            for channel in Channel::ALL {
                let accounts = sdk::list_accounts(channel).await;
                if accounts.is_empty() {
                    match sdk::env_status_line(channel) {
                        Some(line) => println!("{line}"),
                        None => {
                            println!("wechat: no accounts. Run `morphlink login` to add one.")
                        }
                    }
                    continue;
                }
                println!("{}", channel.accounts_title());
                for (i, a) in accounts.iter().enumerate() {
                    match &a.identity {
                        Some(id) => println!("  [{}] {} ({})", i + 1, a.file, id),
                        None => println!("  [{}] {}", i + 1, a.file),
                    }
                }
                if sdk::has_env_creds(channel) {
                    if let Some(line) = sdk::env_status_line(channel) {
                        println!("{line}");
                    }
                }
            }
        }
        Commands::Logout { channel } => {
            let channel = parse_channel(&channel)?;
            let accounts = sdk::list_accounts(channel).await;
            if accounts.is_empty() {
                println!("{}", sdk::logout_empty_hint(channel));
                return Ok(());
            }
            let index = if accounts.len() == 1 {
                1
            } else {
                println!("Accounts:");
                for (i, a) in accounts.iter().enumerate() {
                    match &a.identity {
                        Some(id) => println!("  [{}] {} ({})", i + 1, a.file, id),
                        None => println!("  [{}] {}", i + 1, a.file),
                    }
                }
                print!("Remove account [1-{}]: ", accounts.len());
                use std::io::Write;
                std::io::stdout().flush().ok();
                let mut input = String::new();
                std::io::stdin().read_line(&mut input)?;
                input.trim().parse().unwrap_or(1)
            };
            let removed = sdk::logout(channel, index).await?;
            println!("Logged out (removed {})", removed.display());
            if let Some(note) = sdk::logout_note(channel) {
                println!("{note}");
            }
        }
        Commands::Status => {
            for channel in Channel::ALL {
                let accounts = sdk::list_accounts(channel).await;
                let noun = channel.status_noun();
                if accounts.is_empty() {
                    match sdk::env_status_line(channel) {
                        Some(line) => println!("{line}"),
                        None => println!("wechat: no accounts (run `morphlink login`)"),
                    }
                    continue;
                }
                println!("{}: {} {}(s)", channel.name(), accounts.len(), noun);
                for a in &accounts {
                    match &a.identity {
                        Some(id) => println!("  - {} ({})", a.file, id),
                        None => println!("  - {}", a.file),
                    }
                }
                if sdk::has_env_creds(channel) {
                    if let Some(line) = sdk::env_status_line(channel) {
                        println!("{line}");
                    }
                }
            }
            println!("default: http://127.0.0.1:8808 (token: wechat)");
            println!("wecom login: `morphlink login --channel wecom` (terminal QR)");
            println!("telegram login: `morphlink login --channel telegram` (BotFather token)");
            println!("discord login: `morphlink login --channel discord` (Developer Portal token)");
            println!("feishu login: `morphlink login --channel feishu` (app_id + app_secret)");
            println!("dingtalk login: `morphlink login --channel dingtalk` (AppKey + AppSecret)");
            println!("wecom only: `morphlink start --channel wecom --token <TOKEN>`");
        }
    }

    Ok(())
}
