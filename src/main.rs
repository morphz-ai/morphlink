mod channels;
mod morphz_bridge;
mod paths;

use anyhow::{anyhow, Result};
use clap::{Parser, Subcommand};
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
    /// Login a channel account (WeChat QR, WeCom QR, or Telegram bot token)
    Login {
        /// Channel to login: wechat | wecom | telegram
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
        /// wechat | wecom | telegram | all (default: every configured channel)
        #[arg(long)]
        channel: Option<String>,
    },
    /// List logged-in / configured accounts
    Accounts,
    /// Logout (remove a specific WeChat account, or WeCom/Telegram file credentials)
    Logout {
        #[arg(long, default_value = "wechat")]
        channel: String,
    },
    /// Status
    Status,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .init();

    let cli = Cli::parse();

    match cli.command {
        Commands::Login { channel } => match channel.as_str() {
            "wechat" => channels::wechat::login().await?,
            "wecom" => channels::wecom::login().await?,
            "telegram" => channels::telegram::login().await?,
            other => return Err(anyhow!("unknown channel `{other}` (wechat|wecom|telegram)")),
        },
        Commands::Start {
            url,
            token,
            timeout,
            channel,
        } => {
            let want_wechat = match channel.as_deref() {
                None | Some("all") => true,
                Some("wechat") => true,
                Some("wecom") | Some("telegram") => false,
                Some(other) => {
                    return Err(anyhow!(
                        "unknown channel `{other}` (wechat|wecom|telegram|all)"
                    ));
                }
            };
            let want_wecom = match channel.as_deref() {
                None | Some("all") => true,
                Some("wecom") => true,
                Some("wechat") | Some("telegram") => false,
                Some(_) => false,
            };
            let want_telegram = match channel.as_deref() {
                None | Some("all") => true,
                Some("telegram") => true,
                Some("wechat") | Some("wecom") => false,
                Some(_) => false,
            };

            let wechat_accounts = if want_wechat {
                channels::wechat::list_accounts()
            } else {
                Vec::new()
            };
            let wecom_accounts = if want_wecom {
                channels::wecom::list_accounts()
            } else {
                Vec::new()
            };
            let wecom_env = want_wecom && channels::wecom::has_env_creds();
            let wecom_ready = want_wecom && channels::wecom::is_configured();
            let telegram_accounts = if want_telegram {
                channels::telegram::list_accounts()
            } else {
                Vec::new()
            };
            let telegram_env = want_telegram && channels::telegram::has_env_creds();
            let telegram_ready = want_telegram && channels::telegram::is_configured();

            if wechat_accounts.is_empty() && !wecom_ready && !telegram_ready {
                match channel.as_deref() {
                    Some("wechat") => {
                        println!("No WeChat accounts found. Run `morphlink login` first.");
                    }
                    Some("wecom") => {
                        if channels::wecom::has_wecom_cli_store() {
                            println!(
                                "WeCom is not configured. A wecom-cli account was detected but is not used unless you import it during `morphlink login --channel wecom`."
                            );
                        } else {
                            println!(
                                "WeCom is not configured. Run `morphlink login --channel wecom`."
                            );
                        }
                    }
                    Some("telegram") => {
                        println!(
                            "Telegram is not configured. Run `morphlink login --channel telegram`."
                        );
                    }
                    _ => {
                        println!(
                            "No channels configured. Run `morphlink login` (WeChat), `morphlink login --channel wecom`, or `morphlink login --channel telegram`."
                        );
                    }
                }
                return Ok(());
            }

            let mut handles = Vec::new();

            if !wechat_accounts.is_empty() {
                println!("Starting {} WeChat account(s)...", wechat_accounts.len());
                for cred_path in wechat_accounts {
                    let url = url.clone();
                    let token = token.clone();
                    handles.push(tokio::spawn(async move {
                        let _ = channels::wechat::run_account(cred_path, url, token, timeout).await;
                    }));
                }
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

            if !wecom_accounts.is_empty() {
                let env_id = channels::wecom::env_bot_id();
                let files: Vec<_> = wecom_accounts
                    .into_iter()
                    .filter(
                        |p| match (env_id.as_ref(), channels::wecom::read_bot_id(p)) {
                            (Some(env), Some(id)) if env == &id => false,
                            _ => true,
                        },
                    )
                    .collect();
                if !files.is_empty() {
                    println!("Starting {} WeCom account(s)...", files.len());
                    for cred_path in files {
                        let url = url.clone();
                        let token = token.clone();
                        handles.push(tokio::spawn(async move {
                            if let Err(e) =
                                channels::wecom::run_account(cred_path, url, token, timeout).await
                            {
                                tracing::error!("wecom channel stopped: {e}");
                            }
                        }));
                    }
                }
            } else if want_wecom && !wecom_env {
                if channels::wecom::has_wecom_cli_store() {
                    println!(
                        "Skipping WeCom (wecom-cli store detected, unused. Import during `morphlink login --channel wecom` if you want it)."
                    );
                } else {
                    println!("Skipping WeCom (not configured).");
                }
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

            if !telegram_accounts.is_empty() {
                let env_id = channels::telegram::env_bot_id();
                let files: Vec<_> = telegram_accounts
                    .into_iter()
                    .filter(
                        |p| match (env_id.as_ref(), channels::telegram::read_bot_id(p)) {
                            (Some(env), Some(id)) if env == &id => false,
                            _ => true,
                        },
                    )
                    .collect();
                if !files.is_empty() {
                    println!("Starting {} Telegram bot(s)...", files.len());
                    for cred_path in files {
                        let url = url.clone();
                        let token = token.clone();
                        handles.push(tokio::spawn(async move {
                            if let Err(e) =
                                channels::telegram::run_account(cred_path, url, token, timeout)
                                    .await
                            {
                                tracing::error!("telegram channel stopped: {e}");
                            }
                        }));
                    }
                }
            } else if want_telegram && !telegram_env {
                println!("Skipping Telegram (not configured).");
            }

            println!(
                "\nmorphlink running with {} task(s) (ctrl+c to quit)\n",
                handles.len()
            );

            for handle in handles {
                let _ = handle.await;
            }
        }
        Commands::Accounts => {
            let accounts = channels::wechat::list_accounts();
            if accounts.is_empty() {
                println!("wechat: no accounts. Run `morphlink login` to add one.");
            } else {
                println!("Logged-in WeChat accounts:");
                for (i, p) in accounts.iter().enumerate() {
                    let name = p.file_name().unwrap_or_default().to_string_lossy();
                    let user_id = channels::wechat::read_user_id(p).await;
                    match user_id {
                        Some(uid) => println!("  [{}] {} ({})", i + 1, name, uid),
                        None => println!("  [{}] {}", i + 1, name),
                    }
                }
            }
            let wecom_accounts = channels::wecom::list_accounts();
            if wecom_accounts.is_empty() {
                println!("{}", channels::wecom::status_line());
            } else {
                println!("Logged-in WeCom accounts:");
                for (i, p) in wecom_accounts.iter().enumerate() {
                    let name = p.file_name().unwrap_or_default().to_string_lossy();
                    match channels::wecom::read_bot_id(p) {
                        Some(id) => println!("  [{}] {} ({})", i + 1, name, id),
                        None => println!("  [{}] {}", i + 1, name),
                    }
                }
                if channels::wecom::has_env_creds() {
                    println!("{}", channels::wecom::status_line());
                }
            }
            let telegram_accounts = channels::telegram::list_accounts();
            if telegram_accounts.is_empty() {
                println!("{}", channels::telegram::status_line());
            } else {
                println!("Logged-in Telegram bots:");
                for (i, p) in telegram_accounts.iter().enumerate() {
                    let name = p.file_name().unwrap_or_default().to_string_lossy();
                    match channels::telegram::read_bot_id(p) {
                        Some(id) => println!("  [{}] {} ({})", i + 1, name, id),
                        None => println!("  [{}] {}", i + 1, name),
                    }
                }
                if channels::telegram::has_env_creds() {
                    println!("{}", channels::telegram::status_line());
                }
            }
        }
        Commands::Logout { channel } => match channel.as_str() {
            "wechat" => logout_wechat().await?,
            "wecom" => logout_wecom()?,
            "telegram" => logout_telegram()?,
            other => return Err(anyhow!("unknown channel `{other}` (wechat|wecom|telegram)")),
        },
        Commands::Status => {
            let accounts = channels::wechat::list_accounts();
            if accounts.is_empty() {
                println!("wechat: no accounts (run `morphlink login`)");
            } else {
                println!("wechat: {} account(s)", accounts.len());
                for p in &accounts {
                    let name = p.file_name().unwrap_or_default().to_string_lossy();
                    let user_id = channels::wechat::read_user_id(p).await;
                    match user_id {
                        Some(uid) => println!("  - {} ({})", name, uid),
                        None => println!("  - {}", name),
                    }
                }
            }
            let wecom_accounts = channels::wecom::list_accounts();
            if wecom_accounts.is_empty() {
                println!("{}", channels::wecom::status_line());
            } else {
                println!("wecom: {} account(s)", wecom_accounts.len());
                for p in &wecom_accounts {
                    let name = p.file_name().unwrap_or_default().to_string_lossy();
                    match channels::wecom::read_bot_id(p) {
                        Some(id) => println!("  - {} ({})", name, id),
                        None => println!("  - {}", name),
                    }
                }
                if channels::wecom::has_env_creds() {
                    println!("{}", channels::wecom::status_line());
                }
            }
            let telegram_accounts = channels::telegram::list_accounts();
            if telegram_accounts.is_empty() {
                println!("{}", channels::telegram::status_line());
            } else {
                println!("telegram: {} bot(s)", telegram_accounts.len());
                for p in &telegram_accounts {
                    let name = p.file_name().unwrap_or_default().to_string_lossy();
                    match channels::telegram::read_bot_id(p) {
                        Some(id) => println!("  - {} ({})", name, id),
                        None => println!("  - {}", name),
                    }
                }
                if channels::telegram::has_env_creds() {
                    println!("{}", channels::telegram::status_line());
                }
            }
            println!("default: http://127.0.0.1:8808 (token: wechat)");
            println!("wecom login: `morphlink login --channel wecom` (terminal QR)");
            println!("telegram login: `morphlink login --channel telegram` (BotFather token)");
            println!("wecom only: `morphlink start --channel wecom --token <TOKEN>`");
        }
    }

    Ok(())
}

async fn logout_wechat() -> Result<()> {
    let accounts = channels::wechat::list_accounts();
    if accounts.is_empty() {
        println!("No WeChat accounts to logout.");
        return Ok(());
    }
    if accounts.len() == 1 {
        tokio::fs::remove_file(&accounts[0]).await?;
        println!("Logged out (removed {})", accounts[0].display());
        return Ok(());
    }
    println!("Accounts:");
    for (i, p) in accounts.iter().enumerate() {
        let name = p.file_name().unwrap_or_default().to_string_lossy();
        let user_id = channels::wechat::read_user_id(p).await;
        match user_id {
            Some(uid) => println!("  [{}] {} ({})", i + 1, name, uid),
            None => println!("  [{}] {}", i + 1, name),
        }
    }
    print!("Remove account [1-{}]: ", accounts.len());
    use std::io::Write;
    std::io::stdout().flush().ok();
    let mut input = String::new();
    std::io::stdin().read_line(&mut input)?;
    let idx: usize = input.trim().parse().unwrap_or(1);
    let idx = idx.max(1).min(accounts.len());
    tokio::fs::remove_file(&accounts[idx - 1]).await?;
    println!("Logged out (removed {})", accounts[idx - 1].display());
    Ok(())
}

fn logout_wecom() -> Result<()> {
    let accounts = channels::wecom::list_accounts();
    if accounts.is_empty() {
        println!(
            "No MorphLink WeCom file credentials.\nIf a bot still starts, it is using environment variables."
        );
        return Ok(());
    }
    if accounts.len() == 1 {
        std::fs::remove_file(&accounts[0])?;
        println!("Logged out (removed {})", accounts[0].display());
        println!("wecom-cli store (~/.config/wecom) was left untouched.");
        return Ok(());
    }
    println!("Accounts:");
    for (i, p) in accounts.iter().enumerate() {
        let name = p.file_name().unwrap_or_default().to_string_lossy();
        match channels::wecom::read_bot_id(p) {
            Some(id) => println!("  [{}] {} ({})", i + 1, name, id),
            None => println!("  [{}] {}", i + 1, name),
        }
    }
    print!("Remove account [1-{}]: ", accounts.len());
    use std::io::Write;
    std::io::stdout().flush().ok();
    let mut input = String::new();
    std::io::stdin().read_line(&mut input)?;
    let idx: usize = input.trim().parse().unwrap_or(1);
    let idx = idx.max(1).min(accounts.len());
    std::fs::remove_file(&accounts[idx - 1])?;
    println!("Logged out (removed {})", accounts[idx - 1].display());
    println!("wecom-cli store (~/.config/wecom) was left untouched.");
    Ok(())
}

fn logout_telegram() -> Result<()> {
    let accounts = channels::telegram::list_accounts();
    if accounts.is_empty() {
        println!(
            "No MorphLink Telegram file credentials.\nIf a bot still starts, TELEGRAM_BOT_TOKEN is set."
        );
        return Ok(());
    }
    if accounts.len() == 1 {
        std::fs::remove_file(&accounts[0])?;
        println!("Logged out (removed {})", accounts[0].display());
        return Ok(());
    }
    println!("Accounts:");
    for (i, p) in accounts.iter().enumerate() {
        let name = p.file_name().unwrap_or_default().to_string_lossy();
        match channels::telegram::read_bot_id(p) {
            Some(id) => println!("  [{}] {} ({})", i + 1, name, id),
            None => println!("  [{}] {}", i + 1, name),
        }
    }
    print!("Remove account [1-{}]: ", accounts.len());
    use std::io::Write;
    std::io::stdout().flush().ok();
    let mut input = String::new();
    std::io::stdin().read_line(&mut input)?;
    let idx: usize = input.trim().parse().unwrap_or(1);
    let idx = idx.max(1).min(accounts.len());
    std::fs::remove_file(&accounts[idx - 1])?;
    println!("Logged out (removed {})", accounts[idx - 1].display());
    Ok(())
}
