use chrono::Utc;
use rpc::{ControlRequest, StrategySnapshot};
use tracing::warn;

use crate::strategy::{StrategyCalc, TradingMetrics};

/// Start the gRPC endpoint on the given port (default 50052 for mm to avoid
/// clashing with microalpha on 50051).  Returns the broadcast sender so the
/// caller can push snapshots.
pub fn start(
    port: u16,
    snapshot_tx: tokio::sync::broadcast::Sender<StrategySnapshot>,
    ctrl_tx:     tokio::sync::mpsc::Sender<ControlRequest>,
) {
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse()
        .expect("invalid gRPC bind address");
    tokio::spawn(rpc::server::start(addr, snapshot_tx, ctrl_tx));
}

/// Build a `StrategySnapshot` from `TradingMetrics` plus a few extra values
/// that only the caller knows (mid price, symbol, exchange, running state).
pub fn snapshot_from_metrics(
    metrics: &TradingMetrics,
    mid_price: f64,
    symbol: &str,
    exchange: &str,
    running: bool,
) -> StrategySnapshot {
    StrategySnapshot {
        realized_pnl:       metrics.realized_pnl,
        pnl_per_min:        metrics.pnl_per_min,
        fees_paid:          metrics.fees_paid,
        sharpe:             metrics.sharpe,
        toxicity_1m:        metrics.toxicity_1m,
        toxicity_5m:        metrics.toxicity_5m,
        toxic_fill_pct:     metrics.toxic_fill_pct,
        adverse_move_100ms: metrics.adverse_move_100ms,
        adverse_move_500ms: metrics.adverse_move_500ms,
        fill_rate:          metrics.fill_rate,
        cancel_rate:        metrics.cancel_rate,
        fill_imbalance:     metrics.fill_imbalance,
        position:           metrics.position,
        gamma:              metrics.gamma,
        kappa:              metrics.kappa,
        half_spread_bps:    metrics.half_spread_bps,
        reservation_price:  metrics.reservation_price,
        mid_price,
        strategy_running:   running,
        symbol:             symbol.to_string(),
        exchange:           exchange.to_string(),
        updated_at_ms:      Utc::now().timestamp_millis(),
        balances:           vec![],
        trades:             metrics.recent_fills.iter().map(|f| rpc::TradeEvent {
            ts_ms:  f.ts_ms,
            price:  f.price,
            qty:    f.qty,
            is_buy: f.is_buy,
        }).collect(),
    }
}

/// Broadcast a snapshot built from the current strategy state.
/// Silently drops if no subscribers are connected.
pub fn broadcast_metrics(
    tx: &tokio::sync::broadcast::Sender<StrategySnapshot>,
    calc: &mut dyn StrategyCalc,
    symbol: &str,
    exchange: &str,
) {
    let metrics   = calc.collect_metrics();
    let mid_price = calc.best_book().mid_price_f64();
    let snap      = snapshot_from_metrics(&metrics, mid_price, symbol, exchange, true);
    if let Err(e) = tx.send(snap) {
        warn!("gRPC broadcast: no subscribers ({e})");
    }
}
