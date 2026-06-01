use askama::Template;
use axum::{
    Form, Json,
    extract::{
        Path, State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    http::StatusCode,
    response::{Html, IntoResponse, Redirect, Response},
};
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::json;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use crate::{
    model::{DashboardState, EarningsPoint, MarketPoint, PositionPoint},
    server::AppState,
    templates::{
        ChartsMarketsTemplate, ChartsOneTemplate, ChartsWmidTemplate,
        ConnectionsTemplate, TabSummaryTemplate, TabTemplate,
    },
};

// ── Root ──────────────────────────────────────────────────────────────────────

pub async fn root_redirect(State(app): State<AppState>) -> Response {
    match app.registry.first().await {
        Some(entry) => Redirect::to(&format!("/tab/{}", entry.id)).into_response(),
        None        => Redirect::to("/connections").into_response(),
    }
}

// ── Per-tab routes ────────────────────────────────────────────────────────────

pub async fn tab_index(Path(tab_id): Path<String>, State(app): State<AppState>) -> Response {
    let Some(entry) = app.registry.get(&tab_id).await else {
        return (StatusCode::NOT_FOUND, "tab not found").into_response();
    };
    Html(TabTemplate { tab_id: &entry.id, label: &entry.label }.render().unwrap()).into_response()
}

pub async fn tab_summary(Path(tab_id): Path<String>, State(app): State<AppState>) -> Response {
    let Some(entry) = app.registry.get(&tab_id).await else {
        return (StatusCode::NOT_FOUND, "tab not found").into_response();
    };
    let connected = entry.state.connected.load(Ordering::Relaxed);
    let m = entry.state.metrics.read().await;
    let pos = m.position;
    let pnl = m.realized_pnl;
    drop(m);
    Html(TabSummaryTemplate {
        label:          &entry.label,
        connected,
        position_str:   format!("{:.4}", pos),
        pnl_str:        format!("{}{:.4}", if pnl >= 0.0 { "+" } else { "" }, pnl),
        pnl_positive:   pnl >= 0.0,
        strategy_name:  entry.strategy_name.clone(),
        strategy_db_id: entry.strategy_db_id,
    }.render().unwrap()).into_response()
}

pub async fn tab_ws(
    Path(tab_id): Path<String>,
    ws: WebSocketUpgrade,
    State(app): State<AppState>,
) -> Response {
    let Some(entry) = app.registry.get(&tab_id).await else {
        return (StatusCode::NOT_FOUND, "tab not found").into_response();
    };
    let state = entry.state.clone();
    ws.on_upgrade(move |socket| handle_price_socket(socket, state))
}

async fn handle_price_socket(socket: WebSocket, state: Arc<DashboardState>) {
    let (mut sender, mut receiver) = socket.split();

    {
        let history = state.history.read().await;
        let trades  = state.trade_history.read().await;
        let pts:  Vec<_> = history.iter().collect();
        let tpts: Vec<_> = trades.iter().collect();
        if let Ok(msg) = serde_json::to_string(
            &json!({"type": "history", "data": pts, "trades": tpts})
        ) {
            let _ = sender.send(Message::Text(msg.into())).await;
        }
    }

    let mut price_rx = state.chart_tx.subscribe();
    let mut trade_rx = state.trade_tx.subscribe();

    let mut send_task = tokio::spawn(async move {
        loop {
            tokio::select! {
                result = price_rx.recv() => match result {
                    Ok(point) => {
                        let Ok(msg) = serde_json::to_string(&json!({"type": "point", "data": point}))
                        else { break };
                        if sender.send(Message::Text(msg.into())).await.is_err() { break; }
                    }
                    Err(_) => break,
                },
                result = trade_rx.recv() => match result {
                    Ok(trade) => {
                        let Ok(msg) = serde_json::to_string(&json!({"type": "trade", "data": trade}))
                        else { break };
                        if sender.send(Message::Text(msg.into())).await.is_err() { break; }
                    }
                    Err(_) => break,
                },
            }
        }
    });

    let mut recv_task = tokio::spawn(async move {
        while let Some(Ok(msg)) = receiver.next().await {
            if matches!(msg, Message::Close(_)) { break; }
        }
    });

    tokio::select! {
        _ = &mut send_task => recv_task.abort(),
        _ = &mut recv_task => send_task.abort(),
    }
}

pub async fn tab_metrics(Path(tab_id): Path<String>, State(app): State<AppState>) -> Response {
    let Some(entry) = app.registry.get(&tab_id).await else {
        return (StatusCode::NOT_FOUND, "tab not found").into_response();
    };
    Json(entry.state.metrics.read().await.clone()).into_response()
}

pub async fn tab_exposure(Path(tab_id): Path<String>, State(app): State<AppState>) -> Response {
    let Some(entry) = app.registry.get(&tab_id).await else {
        return (StatusCode::NOT_FOUND, "tab not found").into_response();
    };
    let pts: Vec<PositionPoint> = entry.state.position_history.read().await.iter().cloned().collect();
    Json(pts).into_response()
}

pub async fn tab_pnl(Path(tab_id): Path<String>, State(app): State<AppState>) -> Response {
    let Some(entry) = app.registry.get(&tab_id).await else {
        return (StatusCode::NOT_FOUND, "tab not found").into_response();
    };
    Json(entry.state.pnl_report.read().await.clone()).into_response()
}

pub async fn tab_earnings(Path(tab_id): Path<String>, State(app): State<AppState>) -> Response {
    let Some(entry) = app.registry.get(&tab_id).await else {
        return (StatusCode::NOT_FOUND, "tab not found").into_response();
    };
    let pts: Vec<EarningsPoint> = entry.state.earnings_history.read().await.iter().cloned().collect();
    Json(pts).into_response()
}

pub async fn tab_balances(Path(tab_id): Path<String>, State(app): State<AppState>) -> Response {
    let Some(entry) = app.registry.get(&tab_id).await else {
        return (StatusCode::NOT_FOUND, "tab not found").into_response();
    };
    Json(entry.state.balances.read().await.clone()).into_response()
}

pub async fn tab_stats(Path(tab_id): Path<String>, State(app): State<AppState>) -> Response {
    let Some(entry) = app.registry.get(&tab_id).await else {
        return (StatusCode::NOT_FOUND, "tab not found").into_response();
    };
    Json(entry.state.stats.read().await.clone()).into_response()
}

pub async fn tab_status(Path(tab_id): Path<String>, State(app): State<AppState>) -> Response {
    let Some(entry) = app.registry.get(&tab_id).await else {
        return (StatusCode::NOT_FOUND, "tab not found").into_response();
    };
    let connected = entry.state.connected.load(Ordering::Relaxed);
    Json(json!({ "connected": connected })).into_response()
}

#[derive(Deserialize)]
pub struct ControlBody {
    pub action: String,
}

pub async fn tab_control(
    Path(tab_id): Path<String>,
    State(app): State<AppState>,
    Json(body): Json<ControlBody>,
) -> Response {
    let Some(entry) = app.registry.get(&tab_id).await else {
        return Json(json!({ "ok": false, "message": "tab not found" })).into_response();
    };

    let action = match body.action.as_str() {
        "start"   => rpc::ControlAction::Start,
        "stop"    => rpc::ControlAction::Stop,
        "flatten" => rpc::ControlAction::Flatten,
        other => return Json(json!({ "ok": false, "message": format!("unknown action: {other}") })).into_response(),
    };

    match crate::grpc_client::send_control(&entry.addr, action, app.auth_token.as_deref()).await {
        Ok(msg) => Json(json!({ "ok": true, "message": msg })).into_response(),
        Err(e)  => Json(json!({ "ok": false, "message": e.to_string() })).into_response(),
    }
}

// ── On-the-fly diagnostic report ─────────────────────────────────────────────

pub async fn diag_by_id(
    Path(id): Path<i32>,
    State(app): State<AppState>,
) -> Response {
    let Some(ref db) = app.sea_orm_db else {
        return (StatusCode::SERVICE_UNAVAILABLE, "No database connection").into_response();
    };
    match mm::diag::generate_report(id, db).await {
        Ok(html) => Html(html).into_response(),
        Err(e)   => (StatusCode::INTERNAL_SERVER_ERROR, format!("Diagnose error: {e}")).into_response(),
    }
}

// ── Connections management ─────────────────────────────────────────────────────

pub async fn connections_page(State(app): State<AppState>) -> Html<String> {
    let connections = app.registry.list_info().await;
    let known_strategies = match &app.db_pool {
        Some(pool) => crate::db::fetch_strategies(pool).await.unwrap_or_default(),
        None => vec![],
    };
    Html(ConnectionsTemplate { connections, known_strategies }.render().unwrap())
}

pub async fn connections_list(State(app): State<AppState>) -> impl IntoResponse {
    Json(app.registry.list_info().await)
}

#[derive(Deserialize)]
pub struct AddConnectionForm {
    pub label: String,
    pub addr:  String,
}

pub async fn connections_add(
    State(app): State<AppState>,
    Form(form): Form<AddConnectionForm>,
) -> impl IntoResponse {
    let (strategy_name, strategy_db_id) = match &app.db_pool {
        Some(pool) => match crate::db::find_strategy_for_connection(pool, &form.label, &form.addr).await {
            Ok(Some(s)) => (Some(s.name), Some(s.id)),
            _ => (None, None),
        },
        None => (None, None),
    };
    let entry = app.registry.add(form.label, form.addr, strategy_name, strategy_db_id).await;
    if !entry.grpc_started.swap(true, std::sync::atomic::Ordering::SeqCst) {
        let state   = entry.state.clone();
        let token   = app.auth_token.clone();
        let addr    = entry.addr.clone();
        let removed = entry.removed.clone();
        tokio::spawn(async move {
            crate::grpc_client::run_grpc_client(state, addr, token, removed).await;
        });

        if let Some(pool) = app.db_pool.clone() {
            let pnl_state      = entry.state.clone();
            let strategy_db_id = entry.strategy_db_id;
            let strategy_name  = entry.strategy_name.clone().unwrap_or_default();
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(std::time::Duration::from_secs(10));
                loop {
                    ticker.tick().await;
                    let result = if let Some(id) = strategy_db_id {
                        crate::pnl::fetch_pnl_for_strategy_id(&pool, id, &strategy_name).await
                    } else {
                        crate::pnl::fetch_pnl_all(&pool).await
                    };
                    match result {
                        Ok(report) => pnl_state.set_pnl_report(report).await,
                        Err(e) => tracing::warn!("PnL fetch error: {e}"),
                    }
                }
            });
        }
    }
    Redirect::to(&format!("/tab/{}", entry.id))
}

pub async fn connections_remove(
    State(app): State<AppState>,
    Path(id): Path<String>,
) -> StatusCode {
    app.registry.remove(&id).await;
    StatusCode::NO_CONTENT
}

// ── Charts tab (uses first connection's market state) ─────────────────────────

pub async fn charts_redirect() -> Redirect {
    Redirect::to("/charts/wmid")
}

pub async fn charts_markets(State(app): State<AppState>) -> Html<String> {
    let markets = app.market_state.market_infos.read().await.clone();
    Html(ChartsMarketsTemplate { markets }.render().unwrap())
}

pub async fn charts_wmid() -> Html<String> {
    Html(ChartsWmidTemplate.render().unwrap())
}

pub async fn charts_one() -> Html<String> {
    Html(ChartsOneTemplate.render().unwrap())
}

pub async fn ws_charts(ws: WebSocketUpgrade, State(app): State<AppState>) -> Response {
    let state = app.market_state.clone();
    ws.on_upgrade(move |socket| handle_charts_socket(socket, state))
}

async fn handle_charts_socket(socket: WebSocket, state: Arc<DashboardState>) {
    let (mut sender, mut receiver) = socket.split();

    {
        let histories = state.market_history.read().await;
        let map: HashMap<&String, Vec<&MarketPoint>> =
            histories.iter().map(|(k, v)| (k, v.iter().collect())).collect();
        if let Ok(msg) = serde_json::to_string(&json!({"type": "history", "data": map})) {
            let _ = sender.send(Message::Text(msg.into())).await;
        }
    }

    let mut rx = state.market_tx.subscribe();

    let mut send_task = tokio::spawn(async move {
        loop {
            match rx.recv().await {
                Ok(point) => {
                    let Ok(msg) = serde_json::to_string(&json!({"type": "point", "data": point}))
                    else { break };
                    if sender.send(Message::Text(msg.into())).await.is_err() { break; }
                }
                Err(_) => break,
            }
        }
    });

    let mut recv_task = tokio::spawn(async move {
        while let Some(Ok(msg)) = receiver.next().await {
            if matches!(msg, Message::Close(_)) { break; }
        }
    });

    tokio::select! {
        _ = &mut send_task => recv_task.abort(),
        _ = &mut recv_task => send_task.abort(),
    }
}
