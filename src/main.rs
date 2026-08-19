mod channels;
mod morphz_bridge;

use anyhow::Result;
use clap::{Parser, Subcommand};
use tracing_subscriber::EnvFilter;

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
        Commands::Login => channels::wechat::login().await?,
        Commands::Start {
            url,
            token,
            timeout,
        } => {
            let accounts = channels::wechat::list_accounts();
            if accounts.is_empty() {
                println!("No accounts found. Run `morphlink login` first.");
                return Ok(());
            }

            println!("Starting {} account(s)...", accounts.len());
            let mut handles = Vec::new();

            for cred_path in accounts {
                let url = url.clone();
                let token = token.clone();
                handles.push(tokio::spawn(async move {
                    let _ = channels::wechat::run_account(cred_path, url, token, timeout).await;
                }));
            }

            println!(
                "\nmorphlink running with {} account(s) (ctrl+c to quit)\n",
                handles.len()
            );

            // Wait for all bot tasks (they run until stopped)
            for handle in handles {
                let _ = handle.await;
            }
        }
        Commands::Accounts => {
            let accounts = channels::wechat::list_accounts();
            if accounts.is_empty() {
                println!("No accounts. Run `morphlink login` to add one.");
            } else {
                println!("Logged-in accounts:");
                for (i, p) in accounts.iter().enumerate() {
                    let name = p.file_name().unwrap_or_default().to_string_lossy();
                    let user_id = channels::wechat::read_user_id(p).await;
                    match user_id {
                        Some(uid) => println!("  [{}] {} ({})", i + 1, name, uid),
                        None => println!("  [{}] {}", i + 1, name),
                    }
                }
            }
        }
        Commands::Logout => {
            let accounts = channels::wechat::list_accounts();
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
            }
        }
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
            println!("morphz api: `morphlink start --url <URL> --token <TOKEN>`");
            println!("default: http://127.0.0.1:8808 (token: wechat)");
        }
    }

    Ok(())
}
