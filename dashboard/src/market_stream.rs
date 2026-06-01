/// Direct exchange-WebSocket subscriptions for the dashboard charts.
///
/// Reads `charts.toml` (relative to the working directory), subscribes to
/// the listed markets, and forwards every `BestBook` tick into
/// `DashboardState::push_market_point` so the `/charts/wmid` and
/// `/charts/one` WebSocket feeds have live data.
///
/// Config format:
/// ```toml
/// [[markets]]
/// exchange    = "Binance"
/// market_type = "Perpetual"
/// name        = "SOLUSDT"
///
/// [[markets]]
/// exchange    = "Mexc"
/// market_type = "Spot"
/// name        = "SOLUSDT"
/// ```
use std::sync::Arc;

use mm::model::{ExchangeName, MarketType, MmCommand, StrategyMarket};
use serde::Deserialize;
use tokio::sync::{mpsc, watch};
use tracing::{error, info, warn};

use crate::model::{DashboardState, MarketInfo, MarketPoint};

// ── Config ────────────────────────────────────────────────────────────────────

#[derive(Debug, Deserialize, Clone)]
pub struct ChartsConfig {
    pub markets: Vec<MarketEntry>,
}

#[derive(Debug, Deserialize, Clone)]
pub struct MarketEntry {
    pub exchange:    ExchangeName,
    pub market_type: MarketType,
    pub name:        String,
}

impl MarketEntry {
    pub fn market_id(&self) -> String {
        format!("{} {}", self.exchange, self.name)
    }

    /// Build a `StrategyMarket` directly from config fields.
    /// Does NOT require the global STRATEGY_MARKETS registry (which is only
    /// populated when an mm strategy process actually runs).
    pub fn to_strategy_market(&self) -> StrategyMarket {
        let (base, quote) = split_base_quote(&self.name);
        match self.market_type {
            MarketType::Perpetual =>
                StrategyMarket::new_fut(self.exchange, &self.name, base, quote),
            _ =>
                StrategyMarket::new_spot(base, quote, self.exchange),
        }
    }

    pub fn to_market_info(&self) -> MarketInfo {
        let (base, quote) = split_base_quote(&self.name);
        MarketInfo {
            id:          self.market_id().to_lowercase().replace(' ', "-"),
            name:        self.name.clone(),
            exchange:    format!("{}", self.exchange),
            market_type: format!("{:?}", self.market_type),
            base:        base.to_string(),
            quote:       quote.to_string(),
        }
    }
}

/// Split "SOLUSDT" → ("SOL", "USDT").  Tries common quote currencies in
/// descending length order so "FDUSD" beats "USD" etc.
fn split_base_quote(name: &str) -> (&str, &str) {
    for quote in &["FDUSD", "USDC", "USDT", "TUSD", "BUSD", "BTC", "ETH", "BNB"] {
        if let Some(base) = name.strip_suffix(quote) {
            if !base.is_empty() {
                return (base, quote);
            }
        }
    }
    (name, "")
}

// ── Startup ───────────────────────────────────────────────────────────────────

/// Start exchange subscriptions for all configured markets and push
/// `MarketPoint` ticks into `state`.  Non-blocking — spawns background tasks.
pub fn start(state: Arc<DashboardState>, config: ChartsConfig) {
    if config.markets.is_empty() {
        warn!("market_stream: no markets in config, skipping");
        return;
    }

    // Register market metadata so /charts/markets is populated.
    let infos: Vec<MarketInfo> = config.markets.iter().map(|m| m.to_market_info()).collect();
    {
        let state = state.clone();
        tokio::spawn(async move { state.set_market_infos(infos).await; });
    }

    // Single unified channel: all exchanges share one sender so the dispatcher
    // never sees a closed receiver when an exchange type has no markets.
    let (unified_tx, unified_rx) = mpsc::channel::<MmCommand>(1024);

    // Keep a watch channel alive for the lifetime of the process so stream
    // threads don't receive a shutdown signal.
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    tokio::spawn(async move {
        let _keep = shutdown_tx;
        std::future::pending::<()>().await;
    });

    // ── Binance ───────────────────────────────────────────────────────────────
    {
        use mm::bnc::bnc_streams::BncStreams;
        use mm::model::ExchangeStreams;

        let spot: Vec<StrategyMarket> = config.markets.iter()
            .filter(|m| m.exchange == ExchangeName::Binance && m.market_type == MarketType::Spot)
            .map(|m| m.to_strategy_market()).collect();
        let perp: Vec<StrategyMarket> = config.markets.iter()
            .filter(|m| m.exchange == ExchangeName::Binance && m.market_type == MarketType::Perpetual)
            .map(|m| m.to_strategy_market()).collect();

        if !spot.is_empty() {
            let s = BncStreams::new(shutdown_rx.clone(), unified_tx.clone());
            s.subscribe_to_spots(&spot, false, false);
            info!("market_stream: Binance spot × {}", spot.len());
        }
        if !perp.is_empty() {
            let s = BncStreams::new(shutdown_rx.clone(), unified_tx.clone());
            s.subscribe_to_perpetuals(&perp, false, false);
            info!("market_stream: Binance perp × {}", perp.len());
        }
    }

    // ── MEXC ──────────────────────────────────────────────────────────────────
    {
        let mexc: Vec<StrategyMarket> = config.markets.iter()
            .filter(|m| m.exchange == ExchangeName::Mexc)
            .map(|m| m.to_strategy_market()).collect();

        if !mexc.is_empty() {
            use mm::model::ExchangeStreams;
            let s = mm::mexc::MexcStreams::new(shutdown_rx.clone(), unified_tx.clone());
            s.subscribe_to(&mexc, false, false);
            info!("market_stream: MEXC × {}", mexc.len());
        }
    }

    // ── KuCoin ────────────────────────────────────────────────────────────────
    {
        let kucoin: Vec<StrategyMarket> = config.markets.iter()
            .filter(|m| m.exchange == ExchangeName::Kucoin)
            .map(|m| m.to_strategy_market()).collect();

        if !kucoin.is_empty() {
            use mm::model::ExchangeStreams;
            let s = mm::kucoin::KucoinStreams::new(shutdown_rx.clone(), unified_tx.clone());
            s.subscribe_to(&kucoin, false, false);
            info!("market_stream: KuCoin × {}", kucoin.len());
        }
    }

    // Drop the original sender — the clones moved into each stream task keep
    // the channel alive; the dispatcher exits only when ALL streams close.
    drop(unified_tx);

    // ── Dispatcher ────────────────────────────────────────────────────────────
    tokio::spawn(async move {
        info!("market_stream: dispatcher started");
        let mut rx = unified_rx;
        while let Some(cmd) = rx.recv().await {
            if let MmCommand::BestBook(bb) = cmd {
                state.push_market_point(best_book_to_point(&bb)).await;
            }
        }
        error!("market_stream: all exchange senders closed — no live data");
    });
}

fn best_book_to_point(bb: &mm::model::BestBook) -> MarketPoint {
    MarketPoint {
        ts:        bb.server_time.timestamp_millis(),
        market_id: format!("{} {}", bb.exchange, bb.market_name),
        bid:       bb.bid_price_f64(),
        ask:       bb.ask_price_f64(),
        wmid:      bb.weighted_mid_price_f64(),
    }
}
