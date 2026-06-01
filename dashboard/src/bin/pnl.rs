use std::path::PathBuf;

use anyhow::{Context, Result};
use clap::Parser;
use dashboard::pnl::{fetch_pnl, fetch_pnl_by_strategy, pnl_all_markets_from_csv, print_report};
use dotenvy::dotenv;

#[derive(Parser)]
#[command(name = "pnl", about = "Print PnL report from the database or a CSV dump")]
struct Args {
    /// Read from a CSV file produced by dump_mm_orders.sh instead of the database
    #[arg(long, value_name = "FILE")]
    csv: Option<PathBuf>,

    /// Market name to analyse — ignored when --csv covers a single market
    #[arg(short, long, default_value = "SOLUSDT")]
    market: String,

    /// Filter by strategy name (partial match, case-insensitive); DB mode only
    #[arg(short, long, value_name = "PATTERN")]
    strategy: Option<String>,

    /// Output as JSON instead of the human-readable table
    #[arg(long)]
    json: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    let _ = dotenv();
    let args = Args::parse();

    if let Some(csv_path) = &args.csv {
        // ── CSV mode ─────────────────────────────────────────────────────────
        let reports = pnl_all_markets_from_csv(csv_path)?;

        if reports.is_empty() {
            println!("No filled orders found in {}", csv_path.display());
            return Ok(());
        }

        if args.json {
            println!("{}", serde_json::to_string_pretty(&reports)?);
        } else {
            for report in &reports {
                print_report(report);
            }
        }
    } else {
        // ── Database mode ─────────────────────────────────────────────────────
        let database_url = std::env::var("DATABASE_URL")
            .context("DATABASE_URL not set — add it to .env or export it")?;
        let pool = dashboard::db::connect(&database_url).await?;

        if let Some(pattern) = &args.strategy {
            let reports = fetch_pnl_by_strategy(&pool, pattern).await?;
            if args.json {
                println!("{}", serde_json::to_string_pretty(&reports)?);
            } else {
                for report in &reports {
                    print_report(report);
                }
            }
        } else {
            let report = fetch_pnl(&pool, &args.market).await?;
            if args.json {
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                print_report(&report);
            }
        }
    }

    Ok(())
}
