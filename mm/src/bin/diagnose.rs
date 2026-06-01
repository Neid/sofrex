//! CLI wrapper around mm::diag::generate_report.
//!
//! Usage:
//!   cargo run -p mm --bin diagnose                     # latest strategy
//!   cargo run -p mm --bin diagnose -- --strategy-id 3
//!   cargo run -p mm --bin diagnose -- --output /tmp

use anyhow::{Context, Result};
use clap::Parser;
use sea_orm::Database;

#[derive(Parser)]
#[command(about = "Diagnose CVM P&L: adverse selection vs fill rate")]
struct Args {
    #[arg(long)]
    strategy_id: Option<i32>,
    #[arg(long, default_value = ".")]
    output: String,
}

#[tokio::main]
async fn main() -> Result<()> {
    dotenv::dotenv().ok();
    let args = Args::parse();
    let db_url = std::env::var("DATABASE_URL").context("DATABASE_URL not set")?;
    let db = Database::connect(&db_url).await?;

    let strategy_id: i32 = match args.strategy_id {
        Some(id) => id,
        None => {
            let strategies = mm::diag::list_recent_strategies(&db).await?;
            if strategies.is_empty() {
                anyhow::bail!("No strategies found in database.");
            }
            println!("Available strategies:");
            for s in &strategies {
                println!("  id={}  {}", s.id, s.name);
            }
            let id = strategies[0].id;
            println!("Using most recent: id={id}\n");
            id
        }
    };

    let html = mm::diag::generate_report(strategy_id, &db).await?;
    let path = format!("{}/report.html", args.output);
    std::fs::write(&path, &html)?;
    println!("→ {path}");
    Ok(())
}
