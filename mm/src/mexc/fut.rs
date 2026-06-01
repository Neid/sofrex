//! MEXC Futures (perpetual) WebSocket stream and REST API client.
//!
//! WebSocket: `wss://contract.mexc.com/edge`
//! REST base:  `https://contract.mexc.com`
//!
//! Authentication: HMAC-SHA256(api_key + req_time + body, secret_key).
//! For GET requests `body` is empty; for POST requests it is the JSON body string.
//! Headers: `ApiKey`, `Request-Time`, `Signature`, `Content-Type: application/json`.
//!
//! Symbol format: MEXC futures uses underscores — `ETH_USDT`, `SOL_USDT`.
//! We convert to/from the internal camel form (`ETHUSDT`, `SOLUSDT`) at the boundary.
//!
//! Order sides: 1=open long, 3=open short.
//! Order type: 1=limit, 2=post-only (maker).
//! Open type:  2=cross margin.
//!
//! NOTE: configure your MEXC futures account to **one-way / net** position mode so
//! that opposite-side orders automatically reduce the existing position rather than
//! opening a separate hedge leg.

use std::sync::{Arc, atomic::{AtomicBool, Ordering}};
use std::str::FromStr;

use chrono::Utc;
use crossbeam_channel::Sender as CrossbeamSender;
use hmac::{Hmac, Mac};
use num::ToPrimitive;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use sea_orm::{Database, DatabaseConnection};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use tokio::sync::mpsc;
use tracing::{debug, error};
use tungstenite::{Message as WsMessage, connect as ws_connect};

use crate::model::{
    Balance, BestBook, ExchangeCommunication, ExchangeDatabase, ExchangeName,
    FlowSource, MmCommand, MmOrder, MmOrderCancel, MmOrderCancelResult,
    MmOrderModify, MmPlacingOrderError, MmTrade, OrderId, StrategyMarket,
    StrategyOrderStatus, StrategyOrderType, StrategySide,
};

// ── Settings ──────────────────────────────────────────────────────────────────

#[derive(Debug, Clone)]
pub struct MexcFutSettings {
    pub api_key:       String,
    pub secret_key:    String,
    /// `https://contract.mexc.com`
    pub rest_base:     String,
    /// `wss://contract.mexc.com/edge`
    pub ws_url:        String,
    /// ETH per contract, e.g. 0.01. Fetched from /api/v1/contract/detail at startup.
    pub contract_size: Decimal,
}

impl Default for MexcFutSettings {
    fn default() -> Self {
        let api_key = std::env::var("MEXC_FUT_API_KEY")
            .or_else(|_| std::env::var("MEXC_API_KEY"))
            .expect("MEXC_FUT_API_KEY (or MEXC_API_KEY) not set");
        let secret_key = std::env::var("MEXC_FUT_SECRET_KEY")
            .or_else(|_| std::env::var("MEXC_SECRET_KEY"))
            .expect("MEXC_FUT_SECRET_KEY (or MEXC_SECRET_KEY) not set");
        Self {
            api_key,
            secret_key,
            rest_base:     "https://contract.mexc.com".to_string(),
            ws_url:        "wss://contract.mexc.com/edge".to_string(),
            contract_size: Decimal::ONE, // overwritten by fetch_contract_info
        }
    }
}

// ── Symbol helpers ────────────────────────────────────────────────────────────

/// `ETHUSDT` → `ETH_USDT`  (internal → MEXC futures wire format)
pub fn to_fut_symbol(name: &str) -> String {
    for quote in ["USDT", "USDC", "BTC", "ETH"] {
        if name.ends_with(quote) && name.len() > quote.len() {
            let base = &name[..name.len() - quote.len()];
            return format!("{base}_{quote}");
        }
    }
    name.to_string()
}

/// `ETH_USDT` → `ETHUSDT`  (wire format → internal)
fn to_internal_symbol(name: &str) -> String {
    name.replace('_', "")
}

// ── Authentication ────────────────────────────────────────────────────────────

fn sign(api_key: &str, req_time: &str, body: &str, secret_key: &str) -> String {
    let msg = format!("{api_key}{req_time}{body}");
    let mut mac = Hmac::<Sha256>::new_from_slice(secret_key.as_bytes())
        .expect("HMAC accepts any key length");
    mac.update(msg.as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

// ── REST API ──────────────────────────────────────────────────────────────────

#[derive(Debug, Clone)]
pub struct MexcFutApi {
    pub settings: MexcFutSettings,
    pub client:   reqwest::Client,
    command_sender: mpsc::Sender<MmCommand>,
    db: Arc<DatabaseConnection>,
}

fn serialize_decimal_as_f64<S: serde::Serializer>(d: &Decimal, s: S) -> Result<S::Ok, S::Error> {
    s.serialize_f64(num::ToPrimitive::to_f64(d).unwrap_or(0.0))
}

/// Contract info from GET /api/v1/contract/detail
#[derive(Deserialize, Debug, Clone)]
#[serde(rename_all = "camelCase")]
pub struct ContractDetail {
    pub symbol:        String,
    pub contract_size: Decimal,
    pub price_scale:   u32,
    pub vol_scale:     u32,
    pub price_unit:    Decimal,
    pub min_vol:       Decimal,
    pub max_vol:       Decimal,
    pub maker_fee_rate: Decimal,
    pub taker_fee_rate: Decimal,
}

#[derive(Deserialize, Debug)]
struct ContractDetailResp {
    success: bool,
    data: Option<ContractDetail>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PlaceOrderBody {
    symbol:    String,
    #[serde(serialize_with = "serialize_decimal_as_f64")]
    price:     Decimal,
    vol:       i64,      // integer number of contracts
    side:      i32,      // 1=open long, 2=close short, 3=open short, 4=close long
    r#type:    i32,      // 1=limit, 2=post-only, 3=IOC, 4=FOK, 5=market
    open_type: i32,      // 1=isolated, 2=cross margin
    leverage:  i32,
    position_mode: i32,  // 1=dual-side, 2=one-way
    #[serde(skip_serializing_if = "Option::is_none")]
    external_oid: Option<String>,
}

#[derive(Deserialize, Debug)]
struct PlaceOrderResp {
    success: bool,
    code: i32,
    data: Option<PlaceOrderData>,
    message: Option<String>,
}

#[derive(Deserialize, Debug)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)] // fields mirror the JSON wire shape; not all are consumed
struct PlaceOrderData {
    order_id: serde_json::Value, // may be string or int
}

#[derive(Deserialize, Debug)]
struct CancelOrderResp {
    success: bool,
    code: i32,
    data: Option<Vec<CancelItem>>,
    message: Option<String>,
}

#[derive(Deserialize, Debug)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)] // fields mirror the JSON wire shape; not all are consumed
struct CancelItem {
    order_id: serde_json::Value,
    error_code: Option<i32>,
    error_msg: Option<String>,
}

#[derive(Deserialize, Debug)]
#[allow(dead_code)] // fields mirror the JSON wire shape; not all are consumed
struct AssetsResp {
    success: bool,
    data: Option<Vec<AssetItem>>,
}

#[derive(Deserialize, Debug)]
#[serde(rename_all = "camelCase")]
struct AssetItem {
    currency: String,
    available_balance: Option<serde_json::Value>,
}

#[derive(Deserialize, Debug)]
struct OpenOrdersResp {
    success: bool,
    data: Option<OpenOrdersData>,
}

#[derive(Deserialize, Debug)]
#[serde(rename_all = "camelCase")]
struct OpenOrdersData {
    result_list: Option<Vec<OpenOrderItem>>,
}

#[derive(Deserialize, Debug)]
#[serde(rename_all = "camelCase")]
struct OpenOrderItem {
    order_id: serde_json::Value,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ModifyOrderBody {
    order_id: i64,
    #[serde(serialize_with = "serialize_decimal_as_f64")]
    price: Decimal,
    vol:   i64,   // integer number of contracts
}

#[derive(Deserialize, Debug)]
struct ModifyOrderResp {
    success: bool,
    code: i32,
    data: Option<serde_json::Value>,
    message: Option<String>,
}

// MEXC futures order IDs are large integers; the API requires them as JSON numbers, not strings.
fn order_id_to_json(s: &str) -> serde_json::Value {
    s.parse::<i64>()
        .map(|n| serde_json::Value::Number(serde_json::Number::from(n)))
        .unwrap_or_else(|_| serde_json::Value::String(s.to_string()))
}

impl MexcFutApi {
    pub async fn new(command_sender: mpsc::Sender<MmCommand>) -> anyhow::Result<Self> {
        let settings = MexcFutSettings::default();
        let client = reqwest::Client::builder()
            .pool_idle_timeout(std::time::Duration::from_secs(90))
            .pool_max_idle_per_host(2)
            .tcp_keepalive(std::time::Duration::from_secs(30))
            .tcp_nodelay(true)
            .build()?;
        let ping_url = format!("{}/api/v1/contract/ping", settings.rest_base);
        match client.get(&ping_url).send().await {
            Ok(_) => tracing::info!("MEXC futures HTTP connection pre-warmed"),
            Err(e) => tracing::warn!("MEXC futures pre-warm failed: {e}"),
        }
        let db_url = std::env::var("DATABASE_URL").expect("DATABASE_URL not set");
        let db = Arc::new(Database::connect(&db_url).await?);
        Ok(Self { settings, client, command_sender, db })
    }

    /// Fetch contract details from the exchange and store `contract_size` in settings.
    /// Returns the full detail so the caller can update `StrategyMarket` fields.
    pub async fn fetch_contract_info(&mut self, fut_symbol: &str) -> anyhow::Result<ContractDetail> {
        let url = format!("{}/api/v1/contract/detail", self.settings.rest_base);
        let raw = self.client
            .get(&url)
            .query(&[("symbol", fut_symbol)])
            .send().await?
            .text().await?;
        tracing::info!("MEXC contract/detail raw: {raw}");
        let resp: ContractDetailResp = serde_json::from_str(&raw)
            .map_err(|e| anyhow::anyhow!("contract/detail parse error: {e}\nbody: {raw}"))?;
        if !resp.success {
            anyhow::bail!("contract/detail request failed for {fut_symbol}");
        }
        let detail = resp.data
            .ok_or_else(|| anyhow::anyhow!("contract/detail: data field missing for {fut_symbol}"))?;
        self.settings.contract_size = detail.contract_size;
        tracing::info!(
            "MEXC fut contract {}: contractSize={} priceUnit={} minVol={} makerFee={} takerFee={}",
            fut_symbol, detail.contract_size, detail.price_unit,
            detail.min_vol, detail.maker_fee_rate, detail.taker_fee_rate,
        );
        Ok(detail)
    }

    fn auth_headers(&self) -> reqwest::header::HeaderMap {
        self.post_auth_headers("")
    }

    fn post_auth_headers(&self, body: &str) -> reqwest::header::HeaderMap {
        let req_time = Utc::now().timestamp_millis().to_string();
        let signature = sign(&self.settings.api_key, &req_time, body, &self.settings.secret_key);
        let mut h = reqwest::header::HeaderMap::new();
        h.insert("ApiKey",       self.settings.api_key.parse().unwrap());
        h.insert("Request-Time", req_time.parse().unwrap());
        h.insert("Signature",    signature.parse().unwrap());
        h.insert("Content-Type", "application/json".parse().unwrap());
        h
    }

    fn leverage() -> i32 {
        std::env::var("MEXC_FUT_LEVERAGE")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(10)
    }
}

impl ExchangeDatabase for MexcFutApi {
    fn db(&self) -> Arc<DatabaseConnection> { self.db.clone() }
}

impl ExchangeCommunication for MexcFutApi {

    fn send_order_request(&self, order: MmOrder) -> Option<MmOrder> {
        let url  = format!("{}/api/v1/private/order/create", self.settings.rest_base);
        let api  = self.clone();
        let sender = self.command_sender.clone();
        tokio::spawn(async move {
            let symbol = to_fut_symbol(&order.market_name);
            // side: 1=open long (buy), 3=open short (sell)
            let side = if order.side == StrategySide::Buy { 1 } else { 3 };
            let order_type = match order.order_type {
                StrategyOrderType::LimitMaker => 2, // post-only
                StrategyOrderType::Market     => 5,
                _                             => 1, // limit
            };
            // vol = integer number of contracts; contract_size is ETH per contract.
            let contracts = (order.size / api.settings.contract_size)
                .round_dp_with_strategy(0, rust_decimal::RoundingStrategy::MidpointAwayFromZero)
                .to_i64().unwrap_or(1).max(1);
            let payload = PlaceOrderBody {
                symbol,
                price: order.price,
                vol:   contracts,
                side,
                r#type:    order_type,
                open_type: 2,    // cross margin
                leverage:  Self::leverage(),
                position_mode: 2, // one-way
                external_oid: order.client_order_id.clone(),
            };
            let body_str = serde_json::to_string(&payload).unwrap_or_default();
            debug!("MEXC fut place order body: {body_str}");
            let resp = api.client
                .post(&url)
                .headers(api.post_auth_headers(&body_str))
                .body(body_str.clone())
                .send()
                .await;
            match resp {
                Ok(r) => match r.json::<PlaceOrderResp>().await {
                    Ok(p) if p.success => {
                        debug!("MEXC fut order placed: {:?}", p.data);
                        // order_id and status updates arrive via push.personal.order
                    }
                    Ok(p) => {
                        error!("MEXC fut place order rejected: code={} msg={:?} body={body_str}", p.code, p.message);
                        sender.send(MmCommand::PlacingError(MmPlacingOrderError {
                            order,
                            error: anyhow::anyhow!("code={} {:?}", p.code, p.message),
                        })).await.ok();
                    }
                    Err(e) => {
                        error!("MEXC fut place order parse error: {e}");
                        sender.send(MmCommand::PlacingError(MmPlacingOrderError {
                            order, error: e.into(),
                        })).await.ok();
                    }
                },
                Err(e) => {
                    error!("MEXC fut place order HTTP error: {e}");
                    sender.send(MmCommand::PlacingError(MmPlacingOrderError {
                        order, error: e.into(),
                    })).await.ok();
                }
            }
        });
        None
    }

    fn cancel_order(&self, order_cancel: MmOrderCancel) -> bool {
        let url    = format!("{}/api/v1/private/order/cancel", self.settings.rest_base);
        let api    = self.clone();
        let sender = self.command_sender.clone();
        tokio::spawn(async move {
            let ids_str = serde_json::json!([order_id_to_json(order_cancel.order_id.as_str())]).to_string();
            let resp = api.client
                .post(&url)
                .headers(api.post_auth_headers(&ids_str))
                .body(ids_str)
                .send()
                .await;
            match resp {
                Ok(r) => match r.json::<CancelOrderResp>().await {
                    Ok(c) => {
                        if !c.success {
                            error!("MEXC fut cancel failed: code={} msg={:?}", c.code, c.message);
                            sender.send(MmCommand::OrderCancelResult(MmOrderCancelResult {
                                cancel: order_cancel, error: Some(anyhow::anyhow!("{:?}", c.message)), success: false,
                            })).await.ok();
                        } else {
                            debug!("MEXC fut cancel response: {:?}", c.data);
                        }
                    }
                    Err(e) => {
                        error!("MEXC fut cancel parse error: {e}");
                        sender.send(MmCommand::OrderCancelResult(MmOrderCancelResult {
                            cancel: order_cancel, error: Some(e.into()), success: false,
                        })).await.ok();
                    }
                },
                Err(e) => {
                    error!("MEXC fut cancel HTTP error: {e}");
                    sender.send(MmCommand::OrderCancelResult(MmOrderCancelResult {
                        cancel: order_cancel, error: Some(e.into()), success: false,
                    })).await.ok();
                }
            }
        });
        false
    }

    fn cancel_replace_order(&self, order_modify: MmOrderModify) {
        let url = format!("{}/api/v1/private/order/change_limit_order", self.settings.rest_base);
        let api = self.clone();
        tokio::spawn(async move {
            let order_id: i64 = order_modify.order_id.as_str().parse().unwrap_or(0);
            let contracts = (order_modify.size / api.settings.contract_size)
                .round_dp_with_strategy(0, rust_decimal::RoundingStrategy::MidpointAwayFromZero)
                .to_i64().unwrap_or(1).max(1);
            let body = ModifyOrderBody { order_id, price: order_modify.price, vol: contracts };
            let body_str = serde_json::to_string(&body).unwrap_or_default();
            let resp = api.client
                .post(&url)
                .headers(api.post_auth_headers(&body_str))
                .body(body_str.clone())
                .send()
                .await;
            match resp {
                Ok(r) => match r.json::<ModifyOrderResp>().await {
                    Ok(m) if m.success => debug!("MEXC fut modify order: new_id={:?}", m.data),
                    Ok(m) => error!("MEXC fut modify order rejected: code={} msg={:?} body={body_str}", m.code, m.message),
                    Err(e) => error!("MEXC fut modify order parse error: {e}"),
                },
                Err(e) => error!("MEXC fut modify order HTTP error: {e}"),
            }
        });
    }

    fn is_cancel_replace_atomic(&self) -> bool { true }

    fn cancel_all_orders(&self, market: &StrategyMarket) {
        let url    = format!("{}/api/v1/private/order/list/open_orders/{}", self.settings.rest_base, to_fut_symbol(&market.name));
        let cancel_url = format!("{}/api/v1/private/order/cancel", self.settings.rest_base);
        let api    = self.clone();
        tokio::spawn(async move {
            let resp = api.client
                .get(&url)
                .headers(api.auth_headers())
                .query(&[("pageNum", "1"), ("pageSize", "50")])
                .send()
                .await;
            let order_ids: Vec<serde_json::Value> = match resp {
                Ok(r) => match r.json::<OpenOrdersResp>().await {
                    Ok(o) if o.success => o.data
                        .and_then(|d| d.result_list)
                        .unwrap_or_default()
                        .into_iter()
                        .map(|item| order_id_to_json(&json_val_to_string(&item.order_id)))
                        .collect(),
                    Ok(o) => { error!("MEXC fut open_orders failed: {:?}", o.data); return; }
                    Err(e) => { error!("MEXC fut open_orders parse error: {e}"); return; }
                },
                Err(e) => { error!("MEXC fut open_orders HTTP error: {e}"); return; }
            };
            if order_ids.is_empty() { return; }
            let ids_str = serde_json::to_string(&order_ids).unwrap_or_default();
            match api.client.post(&cancel_url).headers(api.post_auth_headers(&ids_str)).body(ids_str).send().await {
                Ok(r) => debug!("MEXC fut cancel_all response: {}", r.text().await.unwrap_or_default()),
                Err(e) => error!("MEXC fut cancel_all HTTP error: {e}"),
            }
        });
    }

    fn close_all_positions(&self) {
        let url = format!("{}/api/v1/private/position/close_all", self.settings.rest_base);
        let api = self.clone();
        tokio::spawn(async move {
            match api.client.post(&url).headers(api.post_auth_headers("")).send().await {
                Ok(r) => tracing::info!("MEXC fut close_all_positions: {}", r.text().await.unwrap_or_default()),
                Err(e) => error!("MEXC fut close_all_positions HTTP error: {e}"),
            }
        });
    }

    fn request_account_balance_update(&self) -> Vec<Balance> {
        let url = format!("{}/api/v1/private/account/assets", self.settings.rest_base);
        let api = self.clone();
        let ret = tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(async move {
                let r = api.client.get(&url).headers(api.auth_headers()).send().await
                    .map_err(|e| anyhow::anyhow!("MEXC fut assets request failed: {e}"))?;
                let resp: AssetsResp = r.json().await
                    .map_err(|e| anyhow::anyhow!("MEXC fut assets parse failed: {e}"))?;
                let balances = resp.data.unwrap_or_default().into_iter()
                    .filter_map(|item| {
                        let avail = item.available_balance.as_ref()?;
                        let dec = if let Some(s) = avail.as_str() {
                            Decimal::from_str(s).ok()?
                        } else if let Some(f) = avail.as_f64() {
                            Decimal::try_from(f).ok()?
                        } else { return None; };
                        Some(Balance { name: item.currency, position: dec })
                    })
                    .collect();
                Ok::<Vec<Balance>, anyhow::Error>(balances)
            })
        });
        match ret {
            Ok(b) => b,
            Err(e) => { error!("MEXC fut balance error: {e}"); vec![] }
        }
    }

    fn get_best_book(&self, market: &StrategyMarket) -> tokio::task::JoinHandle<anyhow::Result<BestBook>> {
        let url    = format!("{}/api/v1/contract/ticker", self.settings.rest_base);
        let symbol = to_fut_symbol(&market.name_clone());
        let client = self.client.clone();
        tokio::spawn(async move {
            let r = client.get(&url).query(&[("symbol", &symbol)]).send().await?;
            let json: serde_json::Value = r.json().await?;
            let data = &json["data"];
            let bid = parse_f64_field(&data["bid1"]);
            let ask = parse_f64_field(&data["ask1"]);
            let mut bb = BestBook::new_perp(ExchangeName::Mexc, &to_internal_symbol(&symbol));
            bb.set_bid(Decimal::try_from(bid)?, dec!(1));
            bb.set_ask(Decimal::try_from(ask)?, dec!(1));
            Ok(bb)
        })
    }
}

// ── WebSocket stream ──────────────────────────────────────────────────────────

/// Zero-copy envelope: channel and data borrow directly from the JSON buffer.
/// Eliminates String and serde_json::Value DOM allocations on the hot path.
#[derive(Deserialize)]
struct WsEnvelope<'a> {
    channel: Option<&'a str>,
    #[serde(borrow)]
    data:    Option<&'a serde_json::value::RawValue>,
    #[serde(rename = "ts")]
    ts:      Option<i64>,
}

/// MEXC futures ticker — borrows symbol from the buffer; bid/ask as JSON values
/// (MEXC sends them as numbers, but Value handles both number and string safely).
#[derive(Deserialize)]
struct FutTicker<'a> {
    symbol: Option<&'a str>,
    bid1:   serde_json::Value,
    ask1:   serde_json::Value,
}

fn parse_decimal_field(v: &serde_json::Value) -> Decimal {
    if let Some(s) = v.as_str() {
        Decimal::from_str(s).unwrap_or_default()
    } else if let Some(f) = v.as_f64() {
        Decimal::try_from(f).unwrap_or_default()
    } else {
        Decimal::ZERO
    }
}

fn parse_f64_field(v: &serde_json::Value) -> f64 {
    v.as_f64()
        .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
        .unwrap_or(0.0)
}

fn json_val_to_string(v: &serde_json::Value) -> String {
    if let Some(s) = v.as_str() { s.to_string() }
    else if let Some(n) = v.as_i64() { n.to_string() }
    else { v.to_string() }
}

fn convert_ws_message(env: WsEnvelope<'_>, market_name: &str, contract_size: Decimal) -> anyhow::Result<Vec<MmCommand>> {
    let channel = env.channel.unwrap_or("");
    let ts      = env.ts.unwrap_or_else(|| Utc::now().timestamp_millis());

    match channel {
        // ── Best bid/ask ────────────────────────────────────────────────────
        // Hot path: parse into a typed borrowed struct — zero String allocs.
        "push.ticker" => {
            let raw = match env.data { Some(r) => r, None => return Ok(vec![]) };
            let ticker: FutTicker = serde_json::from_str(raw.get())
                .map_err(|e| anyhow::anyhow!("push.ticker parse: {e}"))?;
            let sym = ticker.symbol.unwrap_or(market_name);
            let bid = parse_f64_field(&ticker.bid1);
            let ask = parse_f64_field(&ticker.ask1);
            if bid == 0.0 && ask == 0.0 { return Ok(vec![]); }
            let mut bb = BestBook::new_perp(ExchangeName::Mexc, &to_internal_symbol(sym));
            let event_time = chrono::DateTime::from_timestamp_millis(ts).unwrap_or_default();
            bb.set_server_time(event_time);
            bb.set_bid(Decimal::try_from(bid)?, dec!(1));
            bb.set_ask(Decimal::try_from(ask)?, dec!(1));
            Ok(vec![MmCommand::BestBook(Box::new(bb))])
        }

        // ── Infrequent private channels — parse raw to Value for field access ──
        "push.personal.order" => {
            let data: serde_json::Value = env.data
                .map(|r| serde_json::from_str(r.get()).unwrap_or(serde_json::Value::Null))
                .unwrap_or(serde_json::Value::Null);
            // state: 1=new, 2=filled, 3=partial, 4=canceled, 5=partial+canceled
            let sym = data["symbol"].as_str().unwrap_or(market_name);
            let order_id_str = json_val_to_string(&data["orderId"]);
            let price    = parse_decimal_field(&data["price"]);
            // vol and dealVol are integer contract counts; multiply by contract_size.
            let eth_vol      = parse_decimal_field(&data["vol"])      * contract_size;
            let eth_deal_vol = parse_decimal_field(&data["dealVol"])  * contract_size;
            let fee      = parse_decimal_field(&data["fee"]);
            let state    = data["state"].as_i64().unwrap_or(0);
            let side_raw = data["side"].as_i64().unwrap_or(1);

            let status = match state {
                1     => StrategyOrderStatus::New,
                2     => StrategyOrderStatus::Filled,
                3     => StrategyOrderStatus::PartialFill,
                4 | 5 => StrategyOrderStatus::Canceled,
                _     => StrategyOrderStatus::New,
            };
            // 1=open long, 2=close short → net buy; 3=open short, 4=close long → net sell
            let side = if side_raw == 1 || side_raw == 2 { StrategySide::Buy } else { StrategySide::Sell };
            let client_id = data["externalOid"].as_str()
                .filter(|s| !s.is_empty())
                .map(|s| s.to_string());
            let create_dt  = chrono::DateTime::from_timestamp_millis(
                data["createTime"].as_i64().unwrap_or(ts)).unwrap_or_default();
            let ws_push_dt = chrono::DateTime::from_timestamp_millis(ts).unwrap_or_default();

            let order = MmOrder {
                market_name:      to_internal_symbol(sym),
                order_id:         OrderId::from_string(order_id_str),
                client_order_id:  client_id,
                price,
                side,
                status,
                size:             eth_vol,
                last_filled_size: eth_deal_vol,
                cumulative_size:  eth_deal_vol,
                remaining_size:   (eth_vol - eth_deal_vol).max(Decimal::ZERO),
                cumulative_amount: eth_deal_vol * price,
                fee,
                order_type:       StrategyOrderType::LimitMaker,
                time_in_force:    None,
                creation_time:    Some(create_dt),
                trade_time:       Some(create_dt),
                event_time:       Some(ws_push_dt),
                reduce_only:      false,
            };
            Ok(vec![MmCommand::OrderInfo(Box::new(order))])
        }

        "push.personal.order.deal" => {
            let data: serde_json::Value = env.data
                .map(|r| serde_json::from_str(r.get()).unwrap_or(serde_json::Value::Null))
                .unwrap_or(serde_json::Value::Null);
            let sym       = data["symbol"].as_str().unwrap_or(market_name);
            let order_id  = json_val_to_string(&data["orderId"]);
            let deal_id   = data["id"].as_str().unwrap_or("").to_string();
            let price     = parse_decimal_field(&data["price"]);
            let eth_vol   = parse_decimal_field(&data["vol"]) * contract_size;
            let fee       = parse_decimal_field(&data["fee"]);
            let is_taker  = data["isTaker"].as_bool().unwrap_or(false);
            let side_raw  = data["side"].as_i64().unwrap_or(1);
            let side      = if side_raw == 1 || side_raw == 2 { StrategySide::Buy } else { StrategySide::Sell };
            let ts_dt     = chrono::DateTime::from_timestamp_millis(
                data["createTime"].as_i64().unwrap_or(ts)).unwrap_or_default();

            let trade = MmTrade {
                market_name:  Arc::from(to_internal_symbol(sym).as_str()),
                id:           deal_id,
                order_id:     Some(OrderId::from_string(order_id)),
                price,
                size:         eth_vol,
                side:         Some(side),
                fee,
                fee_currency: data["feeCurrency"].as_str().map(Arc::from),
                time:         ts_dt,
                is_buyer_maker: !is_taker,
                flow_source:  FlowSource::SelfTrade,
            };
            Ok(vec![MmCommand::OrderFilled(Box::new(trade))])
        }

        "pong" | "" | "push.personal.asset" => Ok(vec![]),

        other => {
            debug!("MEXC fut WS unhandled channel: {other}");
            Ok(vec![])
        }
    }
}

/// Spawn a blocking std::thread that connects to the MEXC futures WebSocket,
/// logs in, subscribes to the ticker and private order/fill channels, and
/// forwards decoded [`MmCommand`]s over a crossbeam channel.
/// Reconnects automatically on error; sends `{"method":"ping"}` every 15 s.
pub fn start_mexc_fut_stream_thread(
    market:   &StrategyMarket,
    tx:       CrossbeamSender<MmCommand>,
    shutdown: Arc<AtomicBool>,
) -> std::thread::JoinHandle<anyhow::Result<()>> {
    let market_name = market.name_clone();
    let fut_symbol  = to_fut_symbol(&market_name);
    let settings    = MexcFutSettings::default();
    let ping_ivl    = std::time::Duration::from_secs(15);

    std::thread::spawn(move || {
        loop {
            if shutdown.load(Ordering::Relaxed) { break; }

            let mut socket = match ws_connect(&settings.ws_url) {
                Ok((s, _)) => s,
                Err(e) => {
                    error!("MEXC fut WS connect error: {e}");
                    std::thread::sleep(std::time::Duration::from_secs(5));
                    continue;
                }
            };

            // ── Login ─────────────────────────────────────────────────────────
            let req_time  = Utc::now().timestamp_millis().to_string();
            let signature = sign(&settings.api_key, &req_time, "", &settings.secret_key);
            let login = serde_json::json!({
                "method": "login",
                "param": { "apiKey": settings.api_key, "reqTime": req_time, "signature": signature }
            });
            if let Err(e) = socket.send(WsMessage::Text(login.to_string().into())) {
                error!("MEXC fut WS login error: {e}"); continue;
            }
            // Brief pause for the server to process the login before subscribing.
            std::thread::sleep(std::time::Duration::from_millis(400));

            // ── Subscribe to ticker ────────────────────────────────────────────
            let sub_ticker = serde_json::json!({
                "method": "sub.ticker", "param": { "symbol": fut_symbol }
            });
            if let Err(e) = socket.send(WsMessage::Text(sub_ticker.to_string().into())) {
                error!("MEXC fut WS sub.ticker error: {e}"); continue;
            }

            // ── Subscribe to private channels ──────────────────────────────────
            let sub_priv = serde_json::json!({
                "method": "personal.filter",
                "param": {
                    "filters": [
                        { "filter": "order" },
                        { "filter": "order.deal" },
                        { "filter": "asset" }
                    ]
                }
            });
            if let Err(e) = socket.send(WsMessage::Text(sub_priv.to_string().into())) {
                error!("MEXC fut WS personal.filter error: {e}"); continue;
            }

            let mut last_ping = std::time::Instant::now();

            loop {
                if shutdown.load(Ordering::Relaxed) {
                    return anyhow::Ok(());
                }

                let msg = match socket.read() {
                    Ok(m)  => m,
                    Err(e) => { error!("MEXC fut WS read error: {e}"); break; }
                };

                match msg {
                    WsMessage::Text(text) => {
                        match serde_json::from_str::<WsEnvelope>(&text) {
                            Ok(env) => match convert_ws_message(env, &market_name, settings.contract_size) {
                                Ok(cmds) => {
                                    for cmd in cmds {
                                        if tx.send(cmd).is_err() {
                                            error!("MEXC fut stream: channel closed, stopping");
                                            return anyhow::Ok(());
                                        }
                                    }
                                }
                                Err(e) => error!("MEXC fut WS convert error: {e}"),
                            },
                            Err(e) => error!("MEXC fut WS JSON parse: {e} — {text}"),
                        }
                    }
                    WsMessage::Ping(p) => {
                        if let Err(e) = socket.send(WsMessage::Pong(p)) {
                            error!("MEXC fut WS pong error: {e}"); break;
                        }
                    }
                    WsMessage::Close(f) => {
                        error!("MEXC fut WS closed: {:?}", f); break;
                    }
                    _ => {}
                }

                if last_ping.elapsed() >= ping_ivl {
                    let ping = serde_json::json!({"method": "ping"});
                    if let Err(e) = socket.send(WsMessage::Text(ping.to_string().into())) {
                        error!("MEXC fut WS ping error: {e}"); break;
                    }
                    last_ping = std::time::Instant::now();
                }
            }

            std::thread::sleep(std::time::Duration::from_secs(2));
        }
        anyhow::Ok(())
    })
}
