use std::sync::Arc;
use std::sync::atomic::Ordering;
use sea_orm::Database as SeaOrmDatabase;
use dashboard::model::DashboardState;
use toml;
use std::time::Duration;

use clap::Parser;
use dotenvy::dotenv;
use tracing::info;
use tracing_subscriber::{EnvFilter, layer::SubscriberExt, util::SubscriberInitExt};

use dashboard::{
    ConnectionRegistry, DashboardConfig, fetch_pnl_all, fetch_pnl_for_strategy_id, grpc_client, serve,
};

#[derive(Parser)]
#[command(about = "Sofreo dashboard")]
struct Cli {
    /// gRPC server: "Label=http://host:port" (repeatable)
    #[arg(long, value_name = "LABEL=ADDR")]
    grpc: Vec<String>,

    #[arg(long, default_value_t = 3000)]
    port: u16,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _ = dotenv();
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

    let file_appender = tracing_appender::rolling::daily("logs/", "dashboard.log");
    let (non_blocking, _guard) = tracing_appender::non_blocking(file_appender);
    let filter = EnvFilter::new("dashboard=trace,axum=debug,tower_http=debug");
    tracing_subscriber::registry()
        .with(filter)
        .with(tracing_subscriber::fmt::layer()
            .with_writer(non_blocking)
            .with_file(true).with_line_number(true)
            .with_thread_ids(true).with_thread_names(true))
        .with(tracing_subscriber::fmt::layer()
            .with_file(true).with_line_number(true)
            .with_thread_ids(true).with_thread_names(true))
        .init();

    let cli = Cli::parse();
    let auth_token = rpc::grpc_token();
    let registry   = ConnectionRegistry::new();

    // Parse --grpc args; fall back to MICROALPHA_GRPC env var.
    let mut connections: Vec<(String, String)> = cli.grpc.iter()
        .filter_map(|s| {
            let (label, addr) = s.split_once('=')?;
            Some((label.to_string(), addr.to_string()))
        })
        .collect();

    if connections.is_empty() {
        let addr = std::env::var("MICROALPHA_GRPC")
            .unwrap_or_else(|_| "http://127.0.0.1:50051".into());
        connections.push(("default".to_string(), addr));
    }

    // Connect to DB (optional — dashboard works without it)
    let db_url = std::env::var("DATABASE_URL").ok();
    let db_pool = match db_url.as_deref() {
        Some(url) => match dashboard::db::connect(url).await {
            Ok(pool) => {
                info!("Connected to database (sqlx)");
                Some(pool)
            }
            Err(e) => {
                tracing::warn!("DB connect failed (no strategy list): {e}");
                None
            }
        },
        None => None,
    };
    let sea_orm_db = match db_url.as_deref() {
        Some(url) => match SeaOrmDatabase::connect(url).await {
            Ok(db) => {
                info!("Connected to database (sea_orm)");
                Some(Arc::new(db))
            }
            Err(e) => {
                tracing::warn!("sea_orm DB connect failed: {e}");
                None
            }
        },
        None => None,
    };

    for (label, addr) in &connections {
        // Match strategy by name first (label == strategy name), then by grpc_addr.
        let (strategy_name, strategy_db_id) = match &db_pool {
            Some(pool) => match dashboard::db::find_strategy_for_connection(pool, label, addr).await {
                Ok(Some(s)) => (Some(s.name), Some(s.id)),
                _ => (None, None),
            },
            None => (None, None),
        };

        let entry = registry.add(label.clone(), addr.clone(), strategy_name, strategy_db_id).await;

        if !entry.grpc_started.swap(true, Ordering::SeqCst) {
            let state   = entry.state.clone();
            let token   = auth_token.clone();
            let a       = entry.addr.clone();
            let removed = entry.removed.clone();
            tokio::spawn(async move {
                grpc_client::run_grpc_client(state, a, token, removed).await;
            });
        }

        // PnL refresh task per connection
        if let Some(pool) = db_pool.clone() {
            let pnl_state      = entry.state.clone();
            let strategy_db_id = entry.strategy_db_id;
            let strategy_name  = entry.strategy_name.clone().unwrap_or_default();
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(Duration::from_secs(10));
                loop {
                    ticker.tick().await;
                    let result = if let Some(id) = strategy_db_id {
                        fetch_pnl_for_strategy_id(&pool, id, &strategy_name).await
                    } else {
                        fetch_pnl_all(&pool).await
                    };
                    match result {
                        Ok(report) => pnl_state.set_pnl_report(report).await,
                        Err(e)     => tracing::warn!("PnL fetch error: {e}"),
                    }
                }
            });
        }
    }

    let session_secret = std::env::var("SESSION_SECRET")
        .map(|s| s.into_bytes())
        .ok();

    // Start direct exchange subscriptions for the /charts pages (optional).
    // Reads dashboard/charts.toml — if absent, charts still render but show no data.
    let market_state = DashboardState::new();
    // Look for charts.toml next to the binary first, then in the working directory.
    let charts_toml_raw = std::fs::read_to_string("dashboard/charts.toml")
        .or_else(|_| std::fs::read_to_string("charts.toml"));
    if let Ok(raw) = charts_toml_raw {
        match toml::from_str::<dashboard::market_stream::ChartsConfig>(&raw) {
            Ok(cfg) => {
                info!("Starting market streams for {} market(s)", cfg.markets.len());
                dashboard::market_stream::start(market_state.clone(), cfg);
            }
            Err(e) => tracing::warn!("charts.toml parse error: {e}"),
        }
    } else {
        info!("No charts.toml found — /charts will show no live data");
    }

    info!("Starting dashboard");
    serve(DashboardConfig {
        port: cli.port,
        auth_token,
        session_secret,
        db_pool,
        sea_orm_db,
        market_state,
        tls_cert: Some("certs/cert.pem".into()),
        tls_key:  Some("certs/key.pem".into()),
        ..Default::default()
    }, registry).await
}
