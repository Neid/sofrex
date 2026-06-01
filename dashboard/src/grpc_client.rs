use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use chrono::Utc;
use rpc::{ControlAction, ControlRequest, StrategyStreamClient, SubscribeRequest};
use tokio_stream::StreamExt;
use tonic::{Request, transport::Channel};
use tracing::{error, info, warn};

use crate::model::{ChartPoint, DashboardState, TradePoint};
use mm::strategy::TradingMetrics;

const RECONNECT_DELAY: Duration = Duration::from_secs(5);

pub async fn run_grpc_client(
    state: Arc<DashboardState>,
    grpc_addr: String,
    auth_token: Option<String>,
    removed: Arc<AtomicBool>,
) {
    loop {
        if removed.load(Ordering::Relaxed) {
            info!("gRPC client for {grpc_addr} removed, stopping");
            break;
        }
        info!("Connecting to strategy gRPC at {grpc_addr}");
        match connect_and_stream(&state, &grpc_addr, &auth_token).await {
            Ok(()) => warn!("strategy gRPC stream ended cleanly, reconnecting…"),
            Err(e) => warn!("strategy gRPC error: {e}, reconnecting in {RECONNECT_DELAY:?}"),
        }
        state.connected.store(false, Ordering::Relaxed);
        tokio::time::sleep(RECONNECT_DELAY).await;
    }
}

fn auth_req<T>(inner: T, token: &Option<String>) -> Request<T> {
    let mut req = Request::new(inner);
    if let Some(t) = token {
        if let Ok(val) = format!("Bearer {t}").parse() {
            req.metadata_mut().insert("authorization", val);
        }
    }
    req
}

async fn connect_and_stream(
    state: &Arc<DashboardState>,
    addr: &str,
    auth_token: &Option<String>,
) -> anyhow::Result<()> {
    let channel = Channel::from_shared(addr.to_string())?
        .connect_timeout(Duration::from_secs(5))
        .connect()
        .await?;

    let mut client = StrategyStreamClient::new(channel);
    let mut stream = client
        .subscribe(auth_req(SubscribeRequest {}, auth_token))
        .await?
        .into_inner();

    state.connected.store(true, std::sync::atomic::Ordering::Relaxed);
    info!("strategy gRPC connected");

    while let Some(msg) = stream.next().await {
        match msg {
            Err(e) => {
                error!("gRPC stream error: {e}");
                break;
            }
            Ok(snap) => {
                let ts = snap.updated_at_ms;

                if snap.mid_price > 0.0 {
                    state.push_chart_point(ChartPoint {
                        ts,
                        value: snap.mid_price,
                        label: snap.symbol.clone(),
                    }).await;
                }

                state.set_metrics(TradingMetrics {
                    realized_pnl:       snap.realized_pnl,
                    pnl_per_min:        snap.pnl_per_min,
                    fees_paid:          snap.fees_paid,
                    sharpe:             snap.sharpe,
                    toxicity_1m:        snap.toxicity_1m,
                    toxicity_5m:        snap.toxicity_5m,
                    toxic_fill_pct:     snap.toxic_fill_pct,
                    adverse_move_100ms: snap.adverse_move_100ms,
                    adverse_move_500ms: snap.adverse_move_500ms,
                    fill_rate:          snap.fill_rate,
                    cancel_rate:        snap.cancel_rate,
                    fill_imbalance:     snap.fill_imbalance,
                    position:           snap.position,
                    gamma:              snap.gamma,
                    kappa:              snap.kappa,
                    half_spread_bps:    snap.half_spread_bps,
                    reservation_price:  snap.reservation_price,
                    updated_at:         Utc::now(),
                    ..TradingMetrics::default()
                }).await;

                for t in &snap.trades {
                    state.push_trade_point(TradePoint {
                        ts:     t.ts_ms,
                        price:  t.price,
                        qty:    t.qty,
                        is_buy: t.is_buy,
                    }).await;
                }

                if !snap.balances.is_empty() {
                    let balances = snap.balances.iter()
                        .map(|b| crate::model::BalanceEntry {
                            asset:  b.asset.clone(),
                            free:   b.free,
                            locked: b.locked,
                        })
                        .collect();
                    state.set_balances(balances).await;
                }
            }
        }
    }

    state.connected.store(false, std::sync::atomic::Ordering::Relaxed);
    Ok(())
}

pub async fn send_control(
    grpc_addr: &str,
    action: ControlAction,
    auth_token: Option<&str>,
) -> anyhow::Result<String> {
    let channel = Channel::from_shared(grpc_addr.to_string())?
        .connect_timeout(Duration::from_secs(3))
        .connect()
        .await?;
    let mut client = StrategyStreamClient::new(channel);
    let token = auth_token.map(|t| t.to_string());
    let resp = client
        .control(auth_req(ControlRequest { action: action.into() }, &token))
        .await?;
    Ok(resp.into_inner().message)
}
