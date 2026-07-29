mod morphz_bridge;

use anyhow::Result;
use clap::{Parser, Subcommand};
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::mpsc;
use tracing::{error, info, warn};
use tracing_subscriber::EnvFilter;
use qrcode::{render::unicode, QrCode};
use wechatbot::{BotOptions, IncomingMessage, SendContent, WeChatBot};

#[derive(Parser)]
#[command(name = "morphlink", about = "MorphLink - WeChat to Morphz bridge")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Login a new WeChat account (scan QR in terminal)
    Login,
    /// Start bot (auto-selects if one account, prompts if multiple)
    Start {
        #[arg(long, default_value = "http://127.0.0.1:8808")]
        url: String,
        #[arg(long, default_value = "wechat")]
        token: String,
        /// AI reply timeout in seconds
        #[arg(long, default_value_t = 600)]
        timeout: u64,
    },
    /// List logged-in accounts
    Accounts,
    /// Logout (remove a specific account)
    Logout,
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
        Commands::Login => {
            let cred_path = new_account_cred_path();
            info!("login new account -> {}", cred_path.display());

            let mut opts = terminal_qr_options();
            opts.cred_path = Some(cred_path.to_string_lossy().to_string());
            let bot = WeChatBot::new(opts);

            println!("Login new WeChat account (scan QR in terminal)...");
            let creds = bot.login(true).await?;
            println!("\n✅ Logged in as: {}", creds.user_id);
            println!("   Credentials: {}", cred_path.display());
        }
        Commands::Start { url, token, timeout } => {
            let accounts = list_accounts();
            if accounts.is_empty() {
                println!("No accounts found. Run `morphlink login` first.");
                return Ok(());
            }

            println!("Starting {} account(s)...", accounts.len());
            let mut handles = Vec::new();

            for cred_path in accounts {
                let name = cred_path.file_name().unwrap_or_default().to_string_lossy().to_string();
                let url = url.clone();
                let token = token.clone();

                let handle = tokio::spawn(async move {
                    info!("[{}] starting bot...", name);

                    let mut opts = terminal_qr_options();
                    opts.cred_path = Some(cred_path.to_string_lossy().to_string());
                    let bot = WeChatBot::new(opts);

                    if let Err(e) = bot.login(false).await {
                        error!("[{}] login failed: {}", name, e);
                        return;
                    }
                    println!("✅ [{}] WeChat connected!", name);

                    let (tx, mut rx) = mpsc::channel::<IncomingMessage>(100);

                    let name_for_closure = name.clone();
                    bot.on_message(Box::new(move |msg| {
                        if msg.text.trim().is_empty() {
                            return;
                        }
                        println!("\n[{}] {}: {}", name_for_closure, msg.user_id, msg.text);
                        let _ = tx.try_send(msg.clone());
                    }))
                    .await;

                    let bot = Arc::new(bot);
                    let bot2 = bot.clone();

                    tokio::spawn(async move {
                        let mut bridge = morphz_bridge::MorphzBridge::new(&url, &token, timeout);
                        while let Some(msg) = rx.recv().await {
                            // Send typing indicator periodically while AI processes.
                            let bot_typing = bot2.clone();
                            let uid = msg.user_id.clone();
                            let typing_task = tokio::spawn(async move {
                                loop {
                                    if bot_typing.send_typing(&uid).await.is_err() {
                                        break;
                                    }
                                    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                                }
                            });

                            let reply = match bridge.ask(&msg.user_id, &msg.text).await {
                                Ok(r) => r,
                                Err(e) => {
                                    error!("morphz api error: {}", e);
                                    morphz_bridge::BridgeReply {
                                        text: format!("error: {}", e),
                                        attachments: vec![],
                                    }
                                }
                            };

                            typing_task.abort();

                            // Send text reply
                            if !reply.text.is_empty() {
                                println!("[reply] {}: {}", msg.user_id, reply.text);
                                if let Err(e) = bot2.reply(&msg, &reply.text).await {
                                    error!("wechat reply error: {}", e);
                                }
                            }

                            // Send file attachments via media channel
                            for path in &reply.attachments {
                                match tokio::fs::read(path).await {
                                    Ok(data) => {
                                        let file_name = std::path::Path::new(path)
                                            .file_name()
                                            .unwrap_or_default()
                                            .to_string_lossy()
                                            .to_string();
                                        println!("[media] {}: {}", msg.user_id, file_name);
                                        let content = SendContent::File {
                                            data,
                                            file_name,
                                            caption: None,
                                        };
                                        if let Err(e) = bot2.reply_media(&msg, content).await {
                                            error!("wechat media reply error: {}", e);
                                        }
                                    }
                                    Err(e) => {
                                        warn!("failed to read attachment {}: {}", path, e);
                                    }
                                }
                            }
                        }
                    });

                    if let Err(e) = bot.run().await {
                        error!("[{}] bot stopped: {}", name, e);
                    }
                });

                handles.push(handle);
            }

            println!("\nmorphlink running with {} account(s) (ctrl+c to quit)\n", handles.len());

            // Wait for all bot tasks (they run until stopped)
            for handle in handles {
                let _ = handle.await;
            }
        }
        Commands::Accounts => {
            let accounts = list_accounts();
            if accounts.is_empty() {
                println!("No accounts. Run `morphlink login` to add one.");
            } else {
                println!("Logged-in accounts:");
                for (i, p) in accounts.iter().enumerate() {
                    let name = p.file_name().unwrap_or_default().to_string_lossy();
                    let user_id = read_user_id(p).await;
                    match user_id {
                        Some(uid) => println!("  [{}] {} ({})", i + 1, name, uid),
                        None => println!("  [{}] {}", i + 1, name),
                    }
                }
            }
        }
        Commands::Logout => {
            let accounts = list_accounts();
            if accounts.is_empty() {
                println!("No accounts to logout.");
                return Ok(());
            }
            if accounts.len() == 1 {
                tokio::fs::remove_file(&accounts[0]).await?;
                println!("Logged out (removed {})", accounts[0].display());
            } else {
                println!("Accounts:");
                for (i, p) in accounts.iter().enumerate() {
                    let name = p.file_name().unwrap_or_default().to_string_lossy();
                    let user_id = read_user_id(p).await;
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
            }
        }
        Commands::Status => {
            let accounts = list_accounts();
            if accounts.is_empty() {
                println!("wechat: no accounts (run `morphlink login`)");
            } else {
                println!("wechat: {} account(s)", accounts.len());
                for p in &accounts {
                    let name = p.file_name().unwrap_or_default().to_string_lossy();
                    let user_id = read_user_id(p).await;
                    match user_id {
                        Some(uid) => println!("  - {} ({})", name, uid),
                        None => println!("  - {}", name),
                    }
                }
            }
            println!("morphz api: `morphlink start --url <URL> --token <TOKEN>`");
            println!("default: http://127.0.0.1:8808 (token: wechat)");
        }
    }

    Ok(())
}

/// BotOptions with terminal QR code display callback.
fn terminal_qr_options() -> BotOptions {
    let mut opts = BotOptions::default();
    opts.on_qr_url = Some(Box::new(|qr_url: &str| {
        match QrCode::new(qr_url) {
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
        }
    }));
    opts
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
fn list_accounts() -> Vec<PathBuf> {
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
async fn read_user_id(path: &PathBuf) -> Option<String> {
    let data = tokio::fs::read_to_string(path).await.ok()?;
    let v: serde_json::Value = serde_json::from_str(&data).ok()?;
    v.get("user_id").and_then(|u| u.as_str()).map(|s| s.to_string())
}
