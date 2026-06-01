use std::sync::{Arc, atomic::{AtomicBool, Ordering}};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use chrono::{DateTime, Utc};
use crossbeam_channel::Sender as CrossbeamSender;
use hmac::{Hmac, Mac};
use rust_decimal::Decimal;
use sea_orm::{Database, DatabaseConnection};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use tokio::sync::mpsc;
use tracing::{debug, error};
use tungstenite::{connect as ws_connect, Message as WsMessage};

use crate::model::{
    Balance, BestBook, BlockingExchangeStreams, ExchangeCommunication, ExchangeDatabase,
    ExchangeName, FlowSource, MarketType, MmCommand, MmOrder, MmOrderCancel, MmOrderCancelResult,
    MmOrderModify, MmPlacingOrderError, MmTrade, OrderId, StrategyMarket, StrategySide,
};

pub mod model;

// ── REST API ──────────────────────────────────────────────────────────────────

const REST_BASE_URL: &str = "https://api.bitget.com";

/// Generic response envelope for all Bitget UTA REST responses.
#[derive(Debug, Deserialize)]
struct RestResponse<T> {
    code: String,
    msg: String,
    data: Option<T>,
}

/// Unified ticker response fields (UTA v3, same fields for spot and futures).
#[derive(Debug, Deserialize)]
struct TickerRestData {
    #[serde(rename = "bid1Price")]
    bid1_price: String,
    #[serde(rename = "ask1Price")]
    ask1_price: String,
    #[serde(rename = "bid1Size")]
    bid1_size: String,
    #[serde(rename = "ask1Size")]
    ask1_size: String,
    /// Server timestamp in milliseconds
    ts: Option<String>,
}

/// Returns the REST `category` string (uppercase) for the given market type.
fn category_for(market_type: MarketType) -> &'static str {
    match market_type {
        MarketType::Spot      => "SPOT",
        MarketType::Perpetual => "USDT-FUTURES",
    }
}

/// Compute the HMAC-SHA256 base64 signature for authenticated Bitget REST calls.
/// `sign = base64(HMAC-SHA256(secret, timestamp_ms + METHOD + requestPath + body))`
fn rest_sign(secret: &str, timestamp: &str, method: &str, path: &str, body: &str) -> String {
    let prehash = format!("{}{}{}{}", timestamp, method, path, body);
    let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes())
        .expect("HMAC accepts any key length");
    mac.update(prehash.as_bytes());
    BASE64_STANDARD.encode(mac.finalize().into_bytes())
}

/// Shared BestBook construction from a REST ticker response.
fn best_book_from_ticker_data(data: TickerRestData, market: &StrategyMarket) -> anyhow::Result<BestBook> {
    let server_time = data.ts
        .as_deref()
        .and_then(|s| s.parse::<i64>().ok())
        .and_then(DateTime::from_timestamp_millis)
        .unwrap_or_else(Utc::now);
    let mut best_book = match market.market_type {
        MarketType::Spot      => BestBook::new_spot(ExchangeName::Bitget, &market.name),
        MarketType::Perpetual => BestBook::new_perp(ExchangeName::Bitget, &market.name),
    };
    best_book.set_bid(
        data.bid1_price.parse().map_err(|e| anyhow::anyhow!("Bitget bid1Price parse: {}", e))?,
        data.bid1_size.parse().map_err(|e| anyhow::anyhow!("Bitget bid1Size parse: {}", e))?,
    );
    best_book.set_ask(
        data.ask1_price.parse().map_err(|e| anyhow::anyhow!("Bitget ask1Price parse: {}", e))?,
        data.ask1_size.parse().map_err(|e| anyhow::anyhow!("Bitget ask1Size parse: {}", e))?,
    );
    best_book.set_server_time(server_time);
    Ok(best_book)
}

#[derive(Debug, Clone)]
pub struct BitgetApiSettings {
    pub endpoint: String,
}

impl Default for BitgetApiSettings {
    fn default() -> Self {
        Self { endpoint: REST_BASE_URL.to_string() }
    }
}

/// Blocking REST client for Bitget (public endpoints only).
#[derive(Debug, Clone)]
pub struct BitgetApiBlocking {
    pub settings: BitgetApiSettings,
    client: reqwest::blocking::Client,
}

impl BitgetApiBlocking {
    pub fn new(settings: BitgetApiSettings) -> Self {
        let client = reqwest::blocking::Client::builder()
            .build()
            .expect("Failed to build reqwest blocking client");
        Self { settings, client }
    }

    /// Fetch the current best bid/ask via the unified UTA v3 public ticker endpoint.
    pub fn get_best_book(&self, market: &StrategyMarket) -> anyhow::Result<BestBook> {
        let category = category_for(market.market_type);
        let url = format!("{}/api/v3/market/tickers", self.settings.endpoint);

        let resp = self.client
            .get(&url)
            .query(&[("symbol", market.name.as_str()), ("category", category)])
            .send()
            .map_err(|e| anyhow::anyhow!("Bitget ticker HTTP error: {}", e))?;

        if !resp.status().is_success() {
            return Err(anyhow::anyhow!(
                "Bitget ticker HTTP {}: {}",
                resp.status(),
                resp.text().unwrap_or_default()
            ));
        }

        let envelope: RestResponse<Vec<TickerRestData>> = resp
            .json()
            .map_err(|e| anyhow::anyhow!("Bitget ticker JSON parse error: {}", e))?;

        if envelope.code != "00000" {
            return Err(anyhow::anyhow!(
                "Bitget ticker API error {}: {}",
                envelope.code,
                envelope.msg
            ));
        }

        let data = envelope
            .data
            .and_then(|mut v| if v.is_empty() { None } else { Some(v.remove(0)) })
            .ok_or_else(|| anyhow::anyhow!("Bitget ticker: empty data array"))?;
        best_book_from_ticker_data(data, market)
    }
}

// ── Async REST API (BitgetApi) ────────────────────────────────────────────────

#[derive(Debug, Deserialize)]
#[allow(dead_code)] // fields mirror the JSON wire shape; not all are consumed
struct OrderResponseData {
    #[serde(rename = "orderId")]
    order_id: String,
}

#[derive(Debug, Deserialize)]
struct SpotAsset {
    #[serde(rename = "coinName")]
    coin_name: String,
    available: String,
}

#[derive(Debug, Deserialize)]
struct FuturesAccount {
    #[serde(rename = "marginCoin")]
    margin_coin: String,
    available: String,
}

/// Authenticated async REST client for Bitget UTA v3.
/// Reads credentials from `BITGET_API_KEY`, `BITGET_API_SECRET`, `BITGET_API_PASSPHRASE`.
#[derive(Debug, Clone)]
pub struct BitgetApi {
    pub settings: BitgetApiSettings,
    pub market_type: MarketType,
    pub command_sender: mpsc::Sender<MmCommand>,
    pub db: Arc<DatabaseConnection>,
    client: reqwest::Client,
    api_key: String,
    api_secret: String,
    api_passphrase: String,
}

impl BitgetApi {
    /// Create an unauthenticated instance for testing (public endpoints work; auth endpoints fail).
    #[cfg(any(test, feature = "integration"))]
    pub async fn new_unauthenticated(
        market_type: MarketType,
        command_sender: mpsc::Sender<MmCommand>,
    ) -> Self {
        let db = Arc::new(
            sea_orm::Database::connect("sqlite::memory:")
                .await
                .expect("in-memory SQLite failed"),
        );
        Self {
            settings: BitgetApiSettings::default(),
            market_type,
            command_sender,
            db,
            client: reqwest::Client::new(),
            api_key: String::new(),
            api_secret: String::new(),
            api_passphrase: String::new(),
        }
    }

    pub async fn new(
        market_type: MarketType,
        command_sender: mpsc::Sender<MmCommand>,
    ) -> anyhow::Result<Self> {
        let api_key        = std::env::var("BITGET_API_KEY").expect("BITGET_API_KEY not set");
        let api_secret     = std::env::var("BITGET_API_SECRET").expect("BITGET_API_SECRET not set");
        let api_passphrase = std::env::var("BITGET_API_PASSPHRASE").expect("BITGET_API_PASSPHRASE not set");
        let db_url         = std::env::var("DATABASE_URL").expect("DATABASE_URL not set");
        let db             = Arc::new(Database::connect(&db_url).await?);
        let client         = reqwest::Client::new();
        Ok(Self {
            settings: BitgetApiSettings::default(),
            market_type,
            command_sender,
            db,
            client,
            api_key,
            api_secret,
            api_passphrase,
        })
    }

    /// Build the four required Bitget authentication headers.
    /// `path_with_query` must include any query string, e.g. `/api/v3/market/ticker?symbol=BTCUSDT`.
    fn auth_headers(
        &self,
        method: &str,
        path_with_query: &str,
        body: &str,
    ) -> reqwest::header::HeaderMap {
        let timestamp = Utc::now().timestamp_millis().to_string();
        let sign = rest_sign(&self.api_secret, &timestamp, method, path_with_query, body);
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert("ACCESS-KEY",        self.api_key.parse().unwrap());
        headers.insert("ACCESS-SIGN",       sign.parse().unwrap());
        headers.insert("ACCESS-TIMESTAMP",  timestamp.parse().unwrap());
        headers.insert("ACCESS-PASSPHRASE", self.api_passphrase.parse().unwrap());
        headers.insert("Content-Type",      "application/json".parse().unwrap());
        headers.insert("locale",            "en-US".parse().unwrap());
        headers
    }

    async fn get_best_book_async(&self, market: &StrategyMarket) -> anyhow::Result<BestBook> {
        let category = category_for(self.market_type);
        let url = format!("{}/api/v3/market/tickers", self.settings.endpoint);
        let resp = self.client
            .get(&url)
            .query(&[("symbol", market.name.as_str()), ("category", category)])
            .send()
            .await
            .map_err(|e| anyhow::anyhow!("Bitget async ticker HTTP error: {}", e))?;
        if !resp.status().is_success() {
            return Err(anyhow::anyhow!("Bitget async ticker HTTP {}", resp.status()));
        }
        let envelope: RestResponse<Vec<TickerRestData>> = resp
            .json()
            .await
            .map_err(|e| anyhow::anyhow!("Bitget async ticker JSON: {}", e))?;
        if envelope.code != "00000" {
            return Err(anyhow::anyhow!(
                "Bitget async ticker API error {}: {}",
                envelope.code,
                envelope.msg
            ));
        }
        let data = envelope
            .data
            .and_then(|mut v| if v.is_empty() { None } else { Some(v.remove(0)) })
            .ok_or_else(|| anyhow::anyhow!("Bitget async ticker: empty data array"))?;
        best_book_from_ticker_data(data, market)
    }

    async fn do_place_order(&self, order: MmOrder) -> anyhow::Result<()> {
        let path = "/api/v3/trade/place-order";
        let url  = format!("{}{}", self.settings.endpoint, path);
        let side = match order.side {
            crate::model::StrategySide::Buy  => "buy",
            crate::model::StrategySide::Sell => "sell",
        };
        let order_type = match order.order_type {
            crate::model::StrategyOrderType::Market => "market",
            _                                       => "limit",
        };
        let mut body_map = serde_json::json!({
            "category":  category_for(self.market_type),
            "symbol":    order.market_name,
            "side":      side,
            "orderType": order_type,
            "qty":       order.size.to_string(),
            "price":     order.price.to_string(),
        });
        if let Some(ref coid) = order.client_order_id {
            body_map["clientOid"] = serde_json::Value::String(coid.clone());
        }
        let body_str = serde_json::to_string(&body_map)?;
        let headers  = self.auth_headers("POST", path, &body_str);
        let resp = self.client.post(&url).headers(headers).body(body_str).send().await?;
        let envelope: RestResponse<OrderResponseData> = resp.json().await?;
        if envelope.code != "00000" {
            anyhow::bail!("Bitget place order error {}: {}", envelope.code, envelope.msg);
        }
        Ok(())
    }

    async fn do_cancel_order(&self, cancel: MmOrderCancel) -> anyhow::Result<()> {
        let path = "/api/v3/trade/cancel-order";
        let url  = format!("{}{}", self.settings.endpoint, path);
        let mut body_map = serde_json::json!({
            "orderId":  cancel.order_id.to_string(),
            "category": category_for(self.market_type),
        });
        if let Some(ref coid) = cancel.client_order_id {
            body_map["clientOid"] = serde_json::Value::String(coid.clone());
        }
        let body_str = serde_json::to_string(&body_map)?;
        let headers  = self.auth_headers("POST", path, &body_str);
        let resp = self.client.post(&url).headers(headers).body(body_str).send().await?;
        let envelope: RestResponse<OrderResponseData> = resp.json().await?;
        if envelope.code != "00000" {
            anyhow::bail!("Bitget cancel order error {}: {}", envelope.code, envelope.msg);
        }
        Ok(())
    }
}

impl ExchangeDatabase for BitgetApi {
    fn db(&self) -> Arc<DatabaseConnection> {
        self.db.clone()
    }
}

impl ExchangeCommunication for BitgetApi {
    fn send_order_request(&self, order: MmOrder) -> Option<MmOrder> {
        let sender = self.command_sender.clone();
        let this   = self.clone();
        tokio::spawn(async move {
            if let Err(e) = this.do_place_order(order.clone()).await {
                error!("Bitget send_order_request failed: {}", e);
                sender
                    .send(MmCommand::PlacingError(MmPlacingOrderError { order, error: e }))
                    .await
                    .map_err(|e| error!("Error sending MmCommand: {:?}", e))
                    .ok();
            }
        });
        None
    }

    fn cancel_order(&self, cancel: MmOrderCancel) -> bool {
        let sender = self.command_sender.clone();
        let this   = self.clone();
        tokio::spawn(async move {
            if let Err(e) = this.do_cancel_order(cancel.clone()).await {
                error!("Bitget cancel_order failed: {}", e);
                sender
                    .send(MmCommand::OrderCancelResult(MmOrderCancelResult {
                        cancel,
                        success: false,
                        error: Some(e),
                    }))
                    .await
                    .map_err(|e| error!("Error sending MmCommand: {:?}", e))
                    .ok();
            }
        });
        false
    }

    fn cancel_replace_order(&self, _order_modify: MmOrderModify) {
        unimplemented!("Bitget does not support atomic cancel-replace; use cancel_order + send_order_request");
    }

    fn is_cancel_replace_atomic(&self) -> bool {
        false
    }

    fn request_account_balance_update(&self) -> Vec<Balance> {
        let this = self.clone();
        let ret = tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(async move {
                let category = category_for(this.market_type);
                let path     = "/api/v3/account/assets";
                let query    = format!("{}?category={}", path, category);
                let url      = format!("{}{}", this.settings.endpoint, path);
                let headers  = this.auth_headers("GET", &query, "");
                let resp     = this.client
                    .get(&url)
                    .query(&[("category", category)])
                    .headers(headers)
                    .send()
                    .await?;
                let text = resp.text().await?;
                // Try spot assets format first, then futures
                if let Ok(envelope) = serde_json::from_str::<RestResponse<Vec<SpotAsset>>>(&text) {
                    if envelope.code == "00000" {
                        return Ok(envelope.data.unwrap_or_default().into_iter().filter_map(|a| {
                            let position: Decimal = a.available.parse().ok()?;
                            Some(Balance { name: a.coin_name, position })
                        }).collect::<Vec<_>>());
                    }
                }
                if let Ok(envelope) = serde_json::from_str::<RestResponse<Vec<FuturesAccount>>>(&text) {
                    if envelope.code == "00000" {
                        return Ok(envelope.data.unwrap_or_default().into_iter().filter_map(|a| {
                            let position: Decimal = a.available.parse().ok()?;
                            Some(Balance { name: a.margin_coin, position })
                        }).collect::<Vec<_>>());
                    }
                }
                anyhow::bail!("Bitget account assets: unexpected response: {}", text)
            })
        });
        match ret {
            Ok(balances) => balances,
            Err(e) => {
                error!("Bitget request_account_balance_update error: {}", e);
                vec![]
            }
        }
    }

    fn get_best_book(&self, market: &StrategyMarket) -> tokio::task::JoinHandle<anyhow::Result<BestBook>> {
        let this   = self.clone();
        let market = market.clone();
        tokio::spawn(async move { this.get_best_book_async(&market).await })
    }
}

// ── WebSocket SBE URL ─────────────────────────────────────────────────────────

/// Public SBE WebSocket endpoint — no authentication required.
const WS_SBE_URL: &str = "wss://ws.bitget.com/v3/ws/public/sbe";

// ── Subscription message types ────────────────────────────────────────────────

#[derive(Debug, Serialize)]
pub struct SubscribeArg {
    #[serde(rename = "instType")]
    pub inst_type: String,
    pub topic: String,
    pub symbol: String,
}

#[derive(Debug, Serialize)]
pub struct SubscribeMsg {
    pub op: String,
    pub args: Vec<SubscribeArg>,
}

// ── SBE binary decoders ───────────────────────────────────────────────────────

/// Convert SBE mantissa + exponent to Decimal: `actual = mantissa × 10^exponent`.
fn apply_exponent(mantissa: i64, exponent: i8) -> Decimal {
    let base = Decimal::from(mantissa);
    if exponent >= 0 {
        base * Decimal::from(10u64.pow(exponent as u32))
    } else {
        base / Decimal::from(10u64.pow((-exponent) as u32))
    }
}

/// Decode a BBO (templateId=1002) SBE binary frame into a [`BestBook`].
///
/// Layout (little-endian):
/// ```text
/// [0..8]   header: blockLength(u16) templateId(u16) schemaId(u16) version(u16)
/// [8..56]  root block (48 bytes): ts(u64) bid1Price(i64) bid1Size(i64) ask1Price(i64) ask1Size(i64) priceExp(i8) sizeExp(i8) padding(6)
/// [56..]   symbol: length(u8) + UTF-8 bytes
/// ```
fn decode_bbo(data: &[u8], market_type: MarketType, symbol: &str) -> anyhow::Result<BestBook> {
    if data.len() < 8 {
        anyhow::bail!("BBO frame too short: {} bytes", data.len());
    }
    let block_length = u16::from_le_bytes([data[0], data[1]]) as usize;
    let root_start = 8usize;
    if data.len() < root_start + block_length {
        anyhow::bail!("BBO frame too short for root block: need {} got {}", root_start + block_length, data.len());
    }
    let mut o = root_start;
    let ts_us   = u64::from_le_bytes(data[o..o+8].try_into()?); o += 8;
    let bid_p_m = i64::from_le_bytes(data[o..o+8].try_into()?); o += 8;
    let bid_s_m = i64::from_le_bytes(data[o..o+8].try_into()?); o += 8;
    let ask_p_m = i64::from_le_bytes(data[o..o+8].try_into()?); o += 8;
    let ask_s_m = i64::from_le_bytes(data[o..o+8].try_into()?); o += 8;
    let price_exp = data[o] as i8; o += 1;
    let size_exp  = data[o] as i8;
    let sym_off   = root_start + block_length;
    if data.len() <= sym_off {
        anyhow::bail!("BBO frame missing symbol length");
    }
    let sym_len   = data[sym_off] as usize;
    if data.len() < sym_off + 1 + sym_len {
        anyhow::bail!("BBO frame too short for symbol data");
    }

    let server_time = DateTime::from_timestamp_millis((ts_us / 1000) as i64)
        .unwrap_or_else(Utc::now);
    let mut best_book = match market_type {
        MarketType::Spot      => BestBook::new_spot(ExchangeName::Bitget, symbol),
        MarketType::Perpetual => BestBook::new_perp(ExchangeName::Bitget, symbol),
    };
    best_book.set_bid(apply_exponent(bid_p_m, price_exp), apply_exponent(bid_s_m, size_exp));
    best_book.set_ask(apply_exponent(ask_p_m, price_exp), apply_exponent(ask_s_m, size_exp));
    best_book.set_server_time(server_time);
    Ok(best_book)
}

/// Decode a Trade (templateId=1003) SBE binary frame into a `Vec<MmTrade>`.
///
/// Layout (little-endian):
/// ```text
/// [0..8]   header: blockLength(u16) templateId(u16) schemaId(u16) version(u16)
/// [8..16]  root block (8 bytes): priceExp(i8) sizeExp(i8) padding(6)
/// [16..20] group header: entryBlockLength(u16) numInGroup(u16)
/// [20..]   N × 40-byte trade entries: ts(u64) execId(u64) price(i64) size(i64) side(u8) padding(7)
/// [after]  symbol: length(u8) + UTF-8 bytes
/// ```
fn decode_trades(data: &[u8], market_name: &str) -> anyhow::Result<Vec<MmTrade>> {
    if data.len() < 8 {
        anyhow::bail!("Trade frame too short: {} bytes", data.len());
    }
    let block_length = u16::from_le_bytes([data[0], data[1]]) as usize;
    let root_start   = 8usize;
    if data.len() < root_start + block_length {
        anyhow::bail!("Trade frame too short for root block");
    }
    let price_exp = data[root_start] as i8;
    let size_exp  = data[root_start + 1] as i8;

    let grp_off = root_start + block_length;
    if data.len() < grp_off + 4 {
        anyhow::bail!("Trade frame too short for group header");
    }
    let entry_bl = u16::from_le_bytes([data[grp_off], data[grp_off+1]]) as usize;
    let num      = u16::from_le_bytes([data[grp_off+2], data[grp_off+3]]) as usize;

    let mut offset = grp_off + 4;
    let mut trades = Vec::with_capacity(num);

    for _ in 0..num {
        let entry_start = offset;
        if data.len() < entry_start + entry_bl {
            anyhow::bail!("Trade frame too short for trade entry");
        }
        let ts_us   = u64::from_le_bytes(data[offset..offset+8].try_into()?); offset += 8;
        let exec_id = u64::from_le_bytes(data[offset..offset+8].try_into()?); offset += 8;
        let price_m = i64::from_le_bytes(data[offset..offset+8].try_into()?); offset += 8;
        let size_m  = i64::from_le_bytes(data[offset..offset+8].try_into()?); offset += 8;
        let side_raw = data[offset];
        // skip to end of entry (handles future padding/extra fields)
        offset = entry_start + entry_bl;

        let side = match side_raw {
            0 => Some(StrategySide::Buy),
            1 => Some(StrategySide::Sell),
            _ => None,
        };
        let time = DateTime::from_timestamp_millis((ts_us / 1000) as i64)
            .unwrap_or_else(Utc::now);
        // side=0 (Buy) = active buyer (taker) → seller is maker → is_buyer_maker=false
        // side=1 (Sell) = active seller (taker) → buyer is maker → is_buyer_maker=true
        let is_buyer_maker = side_raw == 1;

        trades.push(MmTrade {
            market_name: Arc::from(market_name),
            id: exec_id.to_string(),
            order_id: None,
            price: apply_exponent(price_m, price_exp),
            size:  apply_exponent(size_m,  size_exp),
            side,
            fee: Decimal::ZERO,
            fee_currency: None,
            time,
            is_buyer_maker,
            flow_source: FlowSource::Market,
        });
    }
    Ok(trades)
}

// ── Market helpers ────────────────────────────────────────────────────────────

/// Returns the WebSocket `instType` string (lowercase) for the given market type.
fn inst_type_for(market_type: MarketType) -> &'static str {
    match market_type {
        MarketType::Spot      => "spot",
        MarketType::Perpetual => "usdt-futures",
    }
}

// ── Core streaming function ───────────────────────────────────────────────────

/// Spawn a blocking thread that connects to the Bitget public SBE WebSocket
/// (`wss://ws.bitget.com/v3/ws/public/sbe`), subscribes to BBO (`books1`) and
/// public trades (`publicTrade`), decodes the binary SBE frames, and forwards
/// `MmCommand::BestBook` and `MmCommand::OrderFilled` over `bitget_tx`.
///
/// No authentication is required. Reconnects automatically on error.
/// Sends `"ping"` text keepalives every 30 s.
pub fn start_bitget_stream_thread(
    market: &StrategyMarket,
    bitget_tx: CrossbeamSender<MmCommand>,
    shutdown: Arc<AtomicBool>,
) -> std::thread::JoinHandle<anyhow::Result<()>> {
    let market_name = market.name_clone();
    let market_type = market.market_type;

    std::thread::spawn(move || {
        let inst_type = inst_type_for(market_type);
        let subscribe_msg = SubscribeMsg {
            op: "subscribe".to_string(),
            args: vec![
                SubscribeArg { inst_type: inst_type.to_string(), topic: "books1".to_string(),      symbol: market_name.clone() },
                SubscribeArg { inst_type: inst_type.to_string(), topic: "publicTrade".to_string(), symbol: market_name.clone() },
            ],
        };
        let subscribe_json = serde_json::to_string(&subscribe_msg)?;

        let keepalive_interval = std::time::Duration::from_secs(30);
        let mut last_ping = std::time::Instant::now();

        loop {
            // ── Connect ───────────────────────────────────────────────────────
            let (mut socket, _response) = match ws_connect(WS_SBE_URL) {
                Ok(pair) => pair,
                Err(e) => {
                    error!("Bitget SBE connection error: {}", e);
                    std::thread::sleep(std::time::Duration::from_secs(2));
                    continue;
                }
            };
            debug!("Connected to Bitget SBE WebSocket");

            // ── Subscribe (JSON text frame) ───────────────────────────────────
            if let Err(e) = socket.send(WsMessage::Text(subscribe_json.clone().into())) {
                error!("Bitget SBE subscribe send error: {}", e);
                continue;
            }
            debug!("Bitget SBE subscribed: {} {} (books1 + publicTrade)", inst_type, market_name);

            // ── Read loop ─────────────────────────────────────────────────────
            'read: loop {
                let msg = match socket.read() {
                    Ok(m) => m,
                    Err(e) => {
                        error!("Bitget SBE read error: {} — reconnecting", e);
                        break 'read;
                    }
                };

                match msg {
                    WsMessage::Text(text) => {
                        let s = text.to_string();
                        if s == "pong" {
                            debug!("Bitget SBE pong");
                        } else {
                            debug!("Bitget SBE text: {}", s);
                        }
                    }
                    WsMessage::Binary(data) => {
                        if data.len() < 4 {
                            error!("Bitget SBE: binary frame too short ({} bytes)", data.len());
                            continue;
                        }
                        let template_id = u16::from_le_bytes([data[2], data[3]]);
                        match template_id {
                            1002 => match decode_bbo(&data, market_type, &market_name) {
                                Ok(bb) => {
                                    if let Err(e) = bitget_tx.send(MmCommand::BestBook(Box::new(bb))) {
                                        error!("Bitget SBE BBO send error: {}", e);
                                    }
                                }
                                Err(e) => error!("Bitget SBE BBO decode error: {}", e),
                            },
                            1003 => match decode_trades(&data, &market_name) {
                                Ok(trades) => {
                                    for trade in trades {
                                        if let Err(e) = bitget_tx.send(MmCommand::OrderFilled(Box::new(trade))) {
                                            error!("Bitget SBE Trade send error: {}", e);
                                        }
                                    }
                                }
                                Err(e) => error!("Bitget SBE Trade decode error: {}", e),
                            },
                            other => debug!("Bitget SBE: unhandled templateId={}", other),
                        }
                    }
                    WsMessage::Ping(content) => {
                        if let Err(e) = socket.send(WsMessage::Pong(content)) {
                            error!("Bitget SBE pong send error: {}", e);
                            break 'read;
                        }
                    }
                    WsMessage::Close(frame) => {
                        error!("Bitget SBE closed: {:?} — reconnecting", frame);
                        break 'read;
                    }
                    WsMessage::Pong(_) | WsMessage::Frame(_) => {}
                }

                if shutdown.load(Ordering::Relaxed) {
                    debug!("Bitget SBE stream shutting down");
                    return anyhow::Ok(());
                }

                if last_ping.elapsed() >= keepalive_interval {
                    if let Err(e) = socket.send(WsMessage::Text("ping".into())) {
                        error!("Bitget SBE ping send error: {}", e);
                        break 'read;
                    }
                    last_ping = std::time::Instant::now();
                    debug!("Bitget SBE ping sent");
                }
            }

            if shutdown.load(Ordering::Relaxed) {
                debug!("Bitget SBE stream shutting down after reconnect check");
                return anyhow::Ok(());
            }

            debug!("Bitget SBE reconnecting...");
            std::thread::sleep(std::time::Duration::from_secs(1));
        }
    })
}

// ── Private WebSocket URL (v2) ────────────────────────────────────────────────

const WS_PRIVATE_URL: &str = "wss://ws.bitget.com/v2/ws/private";

// ── Private channel push message types ────────────────────────────────────────

/// Deserialize a field that the server sends as either a JSON string or a JSON
/// integer into `Option<String>`.  Missing fields deserialize to `None`.
fn deserialize_code_field<'de, D>(de: D) -> Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::de::Visitor;
    struct V;
    impl<'de> Visitor<'de> for V {
        type Value = Option<String>;
        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("a string, an integer, or null")
        }
        fn visit_none<E: serde::de::Error>(self) -> Result<Self::Value, E> { Ok(None) }
        fn visit_unit<E: serde::de::Error>(self) -> Result<Self::Value, E> { Ok(None) }
        fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Self::Value, E> {
            Ok(Some(v.to_owned()))
        }
        fn visit_string<E: serde::de::Error>(self, v: String) -> Result<Self::Value, E> {
            Ok(Some(v))
        }
        fn visit_i64<E: serde::de::Error>(self, v: i64) -> Result<Self::Value, E> {
            Ok(Some(v.to_string()))
        }
        fn visit_u64<E: serde::de::Error>(self, v: u64) -> Result<Self::Value, E> {
            Ok(Some(v.to_string()))
        }
    }
    de.deserialize_any(V)
}

/// Deserialize `arg` permissively: returns `Some(PushArg)` when the JSON value
/// is an object that matches `PushArg`, and `None` for arrays or other types
/// (e.g. trade command responses where `arg` is an array).
fn deserialize_push_arg<'de, D>(d: D) -> Result<Option<PushArg>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let v = serde_json::Value::deserialize(d)?;
    match v {
        serde_json::Value::Object(_) => Ok(serde_json::from_value(v).ok()),
        _ => Ok(None),
    }
}

/// Top-level envelope for all private channel pushes.
/// The `data` field is kept as raw JSON; each topic handler deserialises it.
#[derive(Debug, Deserialize)]
#[allow(dead_code)] // fields mirror the JSON wire shape; not all are consumed
struct PrivatePush {
    /// Present on data pushes (object) and subscribe acks (object).
    /// Trade responses use `arg` as an array — the custom deserializer
    /// returns `None` in that case so parsing still succeeds.
    #[serde(default, deserialize_with = "deserialize_push_arg")]
    arg: Option<PushArg>,
    /// Present only on data pushes (not on subscribe acks / login events).
    data: Option<serde_json::Value>,
    /// `"snapshot"` or `"update"`
    #[serde(default)]
    action: Option<String>,
    /// Server timestamp in milliseconds
    #[serde(default)]
    ts: Option<i64>,
    /// Present on control events (`login`, `subscribe`, `error`)
    #[serde(default)]
    event: Option<String>,
    /// May arrive as a JSON string ("0") or a JSON integer (0).
    #[serde(default, deserialize_with = "deserialize_code_field")]
    code: Option<String>,
    #[serde(default)]
    msg: Option<String>,
}

#[derive(Debug, Deserialize)]
#[allow(dead_code)] // fields mirror the JSON wire shape; not all are consumed
struct PushArg {
    #[serde(rename = "instType", default)]
    inst_type: String,
    #[serde(default)]
    channel: String,
}

// ── Account push ──────────────────────────────────────────────────────────────

/// v2 account push — one entry per margin coin, flat structure.
#[derive(Debug, Deserialize)]
struct AccountPush {
    #[serde(rename = "marginCoin")]
    margin_coin: String,
    available: String,
}

// ── Order push ────────────────────────────────────────────────────────────────

/// v2 USDT-FUTURES orders channel push.
#[derive(Debug, Deserialize)]
#[allow(dead_code)] // fields mirror the JSON wire shape; not all are consumed
struct OrderPush {
    /// Trading pair, e.g. "ETHUSDT"
    #[serde(rename = "instId")]
    inst_id: String,
    #[serde(rename = "orderId")]
    order_id: String,
    #[serde(rename = "clientOid", default)]
    client_oid: String,
    price: String,
    /// Original order size in base coin
    size: String,
    side: String,
    #[serde(rename = "orderType")]
    order_type: String,
    /// "live" | "partially_filled" | "filled" | "canceled"
    status: String,
    /// Total filled quantity
    #[serde(rename = "accBaseVolume", default)]
    acc_base_volume: String,
    /// Average filled price
    #[serde(rename = "priceAvg", default)]
    price_avg: String,
    #[serde(rename = "feeDetail", default)]
    fee_detail: Vec<FeeDetail>,
    /// Order creation time (milliseconds Unix timestamp)
    #[serde(rename = "cTime", default)]
    c_time: String,
    /// Order update time (milliseconds Unix timestamp)
    #[serde(rename = "uTime", default)]
    u_time: String,
}

#[derive(Debug, Deserialize)]
struct FeeDetail {
    #[serde(rename = "feeCoin", default)]
    fee_coin: String,
    /// Used in orders channel push
    #[serde(default)]
    fee: String,
    /// Used in fill channel push
    #[serde(rename = "totalFee", default)]
    total_fee: String,
}

// ── Fill push ─────────────────────────────────────────────────────────────────

/// v2 USDT-FUTURES fill channel push.
#[derive(Debug, Deserialize)]
#[allow(dead_code)] // fields mirror the JSON wire shape; not all are consumed
struct FillPush {
    symbol: String,
    #[serde(rename = "orderId")]
    order_id: String,
    #[serde(rename = "clientOid", default)]
    client_oid: String,
    #[serde(rename = "tradeId")]
    trade_id: String,
    /// Fill price
    price: String,
    /// Amount of base coin
    #[serde(rename = "baseVolume")]
    base_volume: String,
    side: String,
    #[serde(rename = "tradeScope")]
    trade_scope: String,
    #[serde(rename = "feeDetail", default)]
    fee_detail: Vec<FeeDetail>,
    /// Create time (milliseconds Unix timestamp)
    #[serde(rename = "cTime")]
    c_time: String,
}

// ── Converters ────────────────────────────────────────────────────────────────

fn order_push_to_mm_order(o: &OrderPush) -> MmOrder {
    use crate::model::{StrategyOrderStatus, StrategyOrderType, StrategyTimeInForce};

    let side = match o.side.as_str() {
        "buy"  => StrategySide::Buy,
        _      => StrategySide::Sell,
    };
    let order_type = match o.order_type.as_str() {
        "market" => StrategyOrderType::Market,
        _        => StrategyOrderType::Limit,
    };
    let status = match o.status.as_str() {
        "filled"           => StrategyOrderStatus::Filled,
        "partially_filled" => StrategyOrderStatus::PartialFill,
        "canceled"         => StrategyOrderStatus::Canceled,
        "live" | "new"     => StrategyOrderStatus::New,
        _                  => StrategyOrderStatus::Unknown,
    };
    let price: Decimal = o.price.parse().unwrap_or(Decimal::ZERO);
    let size: Decimal  = o.size.parse().unwrap_or(Decimal::ZERO);
    let cum_qty: Decimal = o.acc_base_volume.parse().unwrap_or(Decimal::ZERO);
    let avg_price: Decimal = o.price_avg.parse().unwrap_or(Decimal::ZERO);
    let fee: Decimal = o.fee_detail.first()
        .and_then(|f| f.fee.parse::<Decimal>().ok())
        .unwrap_or(Decimal::ZERO)
        .abs();
    let updated_time = o.u_time.parse::<i64>().ok()
        .and_then(DateTime::from_timestamp_millis);

    MmOrder {
        market_name: o.inst_id.clone(),
        order_id: OrderId::from_string(o.order_id.clone()),
        client_order_id: if o.client_oid.is_empty() { None } else { Some(o.client_oid.clone()) },
        price,
        side,
        status,
        size,
        last_filled_size: Decimal::ZERO,
        remaining_size: size - cum_qty,
        cumulative_size: cum_qty,
        cumulative_amount: cum_qty * avg_price,
        fee,
        order_type,
        time_in_force: Some(StrategyTimeInForce::GTC),
        creation_time: None,
        trade_time: updated_time,
        event_time: None,
        reduce_only: false,
    }
}

fn fill_push_to_mm_trade(f: &FillPush) -> MmTrade {
    let side = match f.side.as_str() {
        "buy"  => Some(StrategySide::Buy),
        "sell" => Some(StrategySide::Sell),
        _      => None,
    };
    let is_buyer_maker = f.trade_scope == "maker" && f.side == "buy"
        || f.trade_scope == "taker" && f.side == "sell";
    let price: Decimal = f.price.parse().unwrap_or(Decimal::ZERO);
    let size: Decimal  = f.base_volume.parse().unwrap_or(Decimal::ZERO);
    let fee: Decimal = f.fee_detail.first()
        .and_then(|fd| {
            // v2 fill uses totalFee; fall back to fee if present
            let s = if !fd.total_fee.is_empty() { &fd.total_fee } else { &fd.fee };
            s.parse::<Decimal>().ok()
        })
        .unwrap_or(Decimal::ZERO)
        .abs();
    let fee_currency = f.fee_detail.first().map(|fd| Arc::<str>::from(fd.fee_coin.as_str()));
    let time = f.c_time.parse::<i64>().ok()
        .and_then(DateTime::from_timestamp_millis)
        .unwrap_or_else(Utc::now);

    MmTrade {
        market_name: Arc::from(f.symbol.as_str()),
        id: f.trade_id.clone(),
        order_id: Some(OrderId::from_string(f.order_id.clone())),
        price,
        size,
        side,
        fee,
        fee_currency,
        time,
        is_buyer_maker,
        flow_source: FlowSource::SelfTrade,
    }
}


// ── WS trade message builders ─────────────────────────────────────────────────

/// Build a `place-order` WS trade message for USDT-FUTURES.
fn ws_trade_place_order_msg(order: &MmOrder) -> String {
    let id = uuid::Uuid::now_v7().to_string();
    let side = match order.side {
        StrategySide::Buy  => "buy",
        StrategySide::Sell => "sell",
    };
    let order_type = match order.order_type {
        crate::model::StrategyOrderType::Market => "market",
        _                                       => "limit",
    };
    let force = match order.time_in_force {
        Some(crate::model::StrategyTimeInForce::FOK) => "fok",
        Some(crate::model::StrategyTimeInForce::IOC) => "ioc",
        Some(crate::model::StrategyTimeInForce::PO)  => "post_only",
        _                                            => "gtc",
    };
    let mut params = serde_json::json!({
        "orderType":  order_type,
        "side":       side,
        "size":       order.size.to_string(),
        "price":      order.price.to_string(),
        "marginCoin": "USDT",
        "force":      force,
        "marginMode": "crossed",
    });
    if let Some(ref coid) = order.client_order_id {
        params["clientOid"] = serde_json::Value::String(coid.clone());
    }
    serde_json::json!({
        "op": "trade",
        "args": [{
            "channel":  "place-order",
            "id":       id,
            "instId":   order.market_name,
            "instType": "USDT-FUTURES",
            "params":   params,
        }]
    }).to_string()
}

/// Build a `cancel-order` WS trade message for USDT-FUTURES.
fn ws_trade_cancel_order_msg(cancel: &MmOrderCancel) -> String {
    let id = uuid::Uuid::now_v7().to_string();
    let mut params = serde_json::json!({
        "orderId": cancel.order_id.to_string(),
    });
    if let Some(ref coid) = cancel.client_order_id {
        params["clientOid"] = serde_json::Value::String(coid.clone());
    }
    serde_json::json!({
        "op": "trade",
        "args": [{
            "channel":  "cancel-order",
            "id":       id,
            "instId":   cancel.market_name,
            "instType": "USDT-FUTURES",
            "params":   params,
        }]
    }).to_string()
}

// ── WS login helper ───────────────────────────────────────────────────────────

/// Build the login JSON message for the Bitget v2 private WS.
/// sign = base64(HMAC-SHA256(timestamp_secs + "GET" + "/user/verify", secret))
fn ws_login_msg(api_key: &str, passphrase: &str, secret: &str) -> String {
    let timestamp = (Utc::now().timestamp_millis() / 1000).to_string();
    let prehash = format!("{}GET/user/verify", timestamp);
    let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes())
        .expect("HMAC accepts any key length");
    mac.update(prehash.as_bytes());
    let sign = BASE64_STANDARD.encode(mac.finalize().into_bytes());
    serde_json::json!({
        "op": "login",
        "args": [{
            "apiKey":     api_key,
            "passphrase": passphrase,
            "timestamp":  timestamp,
            "sign":       sign,
        }]
    }).to_string()
}

// ── Private channel subscribe message ─────────────────────────────────────────

fn ws_private_subscribe_msg() -> String {
    serde_json::json!({
        "op": "subscribe",
        "args": [
            { "instType": "USDT-FUTURES", "channel": "account", "coin": "default" },
            { "instType": "USDT-FUTURES", "channel": "orders",  "instId": "default" },
            { "instType": "USDT-FUTURES", "channel": "fill",    "instId": "default" },
        ]
    }).to_string()
}

// ── Private push handler ──────────────────────────────────────────────────────

/// Dispatch a single parsed private push to the command channel.
fn handle_private_push(push: PrivatePush, sender: &mpsc::Sender<MmCommand>) {
    let channel = push.arg.as_ref().map(|a| a.channel.as_str()).unwrap_or("");
    let data    = match push.data { Some(d) => d, None => return };

    match channel {
        "account" => {
            let items: Vec<AccountPush> = match serde_json::from_value(data) {
                Ok(v)  => v,
                Err(e) => { error!("Bitget account push parse error: {}", e); return; }
            };
            let balances: Vec<crate::model::Balance> = items.iter()
                .filter_map(|a| {
                    Some(crate::model::Balance {
                        name: a.margin_coin.clone(),
                        position: a.available.parse().ok()?,
                    })
                })
                .collect();
            if !balances.is_empty() {
                let _ = sender.try_send(MmCommand::PositionBalance(Box::new(balances)));
            }
        }
        "orders" => {
            let items: Vec<OrderPush> = match serde_json::from_value(data) {
                Ok(v)  => v,
                Err(e) => { error!("Bitget orders push parse error: {}", e); return; }
            };
            for o in &items {
                let mm_order = order_push_to_mm_order(o);
                let _ = sender.try_send(MmCommand::OrderInfo(Box::new(mm_order)));
            }
        }
        "fill" => {
            let items: Vec<FillPush> = match serde_json::from_value(data) {
                Ok(v)  => v,
                Err(e) => { error!("Bitget fill push parse error: {}", e); return; }
            };
            for f in &items {
                let trade = fill_push_to_mm_trade(f);
                let _ = sender.try_send(MmCommand::OrderFilled(Box::new(trade)));
            }
        }
        other => {
            debug!("Bitget private push: unhandled channel '{}': {:?}", other, data);
        }
    }
}

// ── Trait impls ───────────────────────────────────────────────────────────────

/// Stream handle for Bitget.
/// Implements both the blocking SBE market-data stream (`BlockingExchangeStreams`)
/// and the async private WebSocket stream (`ExchangeStreams`).
pub struct BitgetStreams {
    shutdown_rx: tokio::sync::watch::Receiver<bool>,
    sender: mpsc::Sender<MmCommand>,
    api_key: String,
    api_secret: String,
    api_passphrase: String,
    /// Sender half used by callers to enqueue outbound WS trade messages.
    trade_tx: mpsc::Sender<String>,
    /// Receiver half — taken once by `start_user_stream()`.
    trade_rx: std::sync::Mutex<Option<mpsc::Receiver<String>>>,
}

impl BlockingExchangeStreams for BitgetStreams {
    fn start_stream_thread(
        market: &StrategyMarket,
        sender: CrossbeamSender<MmCommand>,
        shutdown: Arc<AtomicBool>,
    ) -> std::thread::JoinHandle<anyhow::Result<()>> {
        start_bitget_stream_thread(market, sender, shutdown)
    }
}

impl BitgetStreams {
    /// Send a place-order request over the private WebSocket.
    /// The order update will be pushed back via the `orders` channel.
    pub fn ws_place_order(&self, order: &MmOrder) {
        let msg = ws_trade_place_order_msg(order);
        if let Err(e) = self.trade_tx.try_send(msg) {
            error!("Bitget WS place order enqueue failed: {}", e);
        }
    }

    /// Send a cancel-order request over the private WebSocket.
    pub fn ws_cancel_order(&self, cancel: &MmOrderCancel) {
        let msg = ws_trade_cancel_order_msg(cancel);
        if let Err(e) = self.trade_tx.try_send(msg) {
            error!("Bitget WS cancel order enqueue failed: {}", e);
        }
    }
}

impl crate::model::ExchangeStreams for BitgetStreams {
    fn new(
        shutdown: tokio::sync::watch::Receiver<bool>,
        sender: mpsc::Sender<MmCommand>,
    ) -> Self {
        let api_key        = std::env::var("BITGET_API_KEY").unwrap_or_default();
        let api_secret     = std::env::var("BITGET_API_SECRET").unwrap_or_default();
        let api_passphrase = std::env::var("BITGET_API_PASSPHRASE").unwrap_or_default();
        let (trade_tx, trade_rx) = mpsc::channel(64);
        Self {
            shutdown_rx: shutdown,
            sender,
            api_key,
            api_secret,
            api_passphrase,
            trade_tx,
            trade_rx: std::sync::Mutex::new(Some(trade_rx)),
        }
    }

    /// Connect to the Bitget v2 private WebSocket, authenticate, subscribe to
    /// account / orders / fill topics, and forward decoded pushes as `MmCommand`s.
    /// Outbound trade messages (place/cancel) queued via `ws_place_order` /
    /// `ws_cancel_order` are forwarded on the same connection.
    /// Reconnects automatically on error.
    fn start_user_stream(&self) -> tokio::task::JoinHandle<()> {
        use tokio_tungstenite::{connect_async, tungstenite::Message};
        use futures::{SinkExt, StreamExt};

        let sender     = self.sender.clone();
        let mut shutdown = self.shutdown_rx.clone();
        let api_key        = self.api_key.clone();
        let api_secret     = self.api_secret.clone();
        let api_passphrase = self.api_passphrase.clone();
        let mut trade_rx = self.trade_rx
            .lock()
            .unwrap()
            .take()
            .expect("start_user_stream called more than once");

        tokio::spawn(async move {
            loop {
                // ── Connect ───────────────────────────────────────────────────
                let url = tokio_tungstenite::tungstenite::http::Uri::from_static(WS_PRIVATE_URL);
                let (ws_stream, _) = match connect_async(url).await {
                    Ok(pair) => pair,
                    Err(e) => {
                        error!("Bitget private WS connect error: {}", e);
                        tokio::time::sleep(tokio::time::Duration::from_secs(2)).await;
                        continue;
                    }
                };
                debug!("Bitget private WS connected");
                let (mut ws_tx, mut ws_rx) = ws_stream.split();

                // ── Login ─────────────────────────────────────────────────────
                let login_msg = ws_login_msg(&api_key, &api_passphrase, &api_secret);
                if let Err(e) = ws_tx.send(Message::Text(login_msg.into())).await {
                    error!("Bitget private WS login send error: {}", e);
                    continue;
                }

                // Wait for login ack before subscribing
                let mut logged_in = false;
                tokio::select! {
                    _ = shutdown.changed() => { return; }
                    msg = ws_rx.next() => {
                        match msg {
                            Some(Ok(Message::Text(txt))) => {
                                match serde_json::from_str::<PrivatePush>(&txt) {
                                    Ok(push) => {
                                        if push.event.as_deref() == Some("login")
                                            && push.code.as_deref() == Some("0")
                                        {
                                            debug!("Bitget private WS login OK");
                                            logged_in = true;
                                        } else {
                                            error!(
                                                "Bitget private WS login failed: code={:?} msg={:?}",
                                                push.code, push.msg
                                            );
                                        }
                                    }
                                    Err(e) => error!("Bitget private WS login ack parse error: {} — raw: {}", e, txt),
                                }
                            }
                            Some(Ok(other)) => debug!("Bitget private WS unexpected during login: {:?}", other),
                            Some(Err(e)) => { error!("Bitget private WS error during login: {}", e); }
                            None => {}
                        }
                    }
                }
                if !logged_in {
                    tokio::time::sleep(tokio::time::Duration::from_secs(2)).await;
                    continue;
                }

                // ── Subscribe ─────────────────────────────────────────────────
                let sub_msg = ws_private_subscribe_msg();
                if let Err(e) = ws_tx.send(Message::Text(sub_msg.into())).await {
                    error!("Bitget private WS subscribe send error: {}", e);
                    continue;
                }
                debug!("Bitget private WS subscribed to topics");

                // ── Keepalive interval (30 s ping) ────────────────────────────
                let mut ping_interval = tokio::time::interval(
                    tokio::time::Duration::from_secs(30),
                );
                ping_interval.tick().await; // consume the immediate first tick

                // ── Read loop ─────────────────────────────────────────────────
                'read: loop {
                    tokio::select! {
                        _ = shutdown.changed() => {
                            debug!("Bitget private WS shutdown received");
                            return;
                        }
                        _ = ping_interval.tick() => {
                            if let Err(e) = ws_tx.send(Message::Text("ping".into())).await {
                                error!("Bitget private WS ping error: {}", e);
                                break 'read;
                            }
                            debug!("Bitget private WS ping sent");
                        }
                        // ── Outbound trade messages (place / cancel order) ─────
                        trade_msg = trade_rx.recv() => {
                            match trade_msg {
                                Some(msg) => {
                                    debug!("Bitget WS sending trade message");
                                    if let Err(e) = ws_tx.send(Message::Text(msg.into())).await {
                                        error!("Bitget WS trade send error: {}", e);
                                        break 'read;
                                    }
                                }
                                None => {} // channel closed — no-op
                            }
                        }
                        msg = ws_rx.next() => {
                            match msg {
                                None => {
                                    error!("Bitget private WS stream ended — reconnecting");
                                    break 'read;
                                }
                                Some(Err(e)) => {
                                    error!("Bitget private WS read error: {} — reconnecting", e);
                                    break 'read;
                                }
                                Some(Ok(Message::Text(txt))) => {
                                    let s = txt.as_str();
                                    if s == "pong" {
                                        debug!("Bitget private WS pong");
                                        continue;
                                    }
                                    match serde_json::from_str::<PrivatePush>(s) {
                                        Ok(push) => {
                                            match push.event.as_deref() {
                                                Some("trade") => {
                                                    // Ack / error for place-order / cancel-order
                                                    match push.code.as_deref() {
                                                        Some("0") => debug!(
                                                            "Bitget WS trade ack: {}",
                                                            push.msg.as_deref().unwrap_or("ok")
                                                        ),
                                                        Some(code) => error!(
                                                            "Bitget WS trade error: code={} msg={}",
                                                            code,
                                                            push.msg.as_deref().unwrap_or("")
                                                        ),
                                                        None => debug!("Bitget WS trade event: {:?}", push),
                                                    }
                                                }
                                                Some("error") => {
                                                    error!(
                                                        "Bitget private WS error event: code={:?} msg={:?}",
                                                        push.code, push.msg
                                                    );
                                                }
                                                Some(other) => {
                                                    debug!("Bitget private WS event: {}", other);
                                                }
                                                None => {
                                                    handle_private_push(push, &sender);
                                                }
                                            }
                                        }
                                        Err(e) => {
                                            error!("Bitget private WS JSON parse error: {} — raw: {}", e, s);
                                        }
                                    }
                                }
                                Some(Ok(Message::Ping(data))) => {
                                    let _ = ws_tx.send(Message::Pong(data)).await;
                                }
                                Some(Ok(Message::Close(frame))) => {
                                    error!("Bitget private WS close: {:?} — reconnecting", frame);
                                    break 'read;
                                }
                                Some(Ok(_)) => {} // Binary / Pong / Frame — ignore
                            }
                        }
                    }
                }

                // ── Reconnect delay ───────────────────────────────────────────
                if *shutdown.borrow() { return; }
                debug!("Bitget private WS reconnecting in 1 s…");
                tokio::time::sleep(tokio::time::Duration::from_secs(1)).await;
            }
        })
    }

    /// No-op: market data is delivered via the SBE blocking stream thread.
    fn subscribe_to_spots(
        &self,
        _market: &[StrategyMarket],
        _include_trade_stream: bool,
        _include_book_depth: bool,
    ) -> tokio::task::JoinHandle<anyhow::Result<()>> {
        tokio::spawn(async { Ok(()) })
    }

    /// No-op: market data is delivered via the SBE blocking stream thread.
    fn subscribe_to_perpetuals(
        &self,
        _market: &[StrategyMarket],
        _include_trade_stream: bool,
        _include_book_depth: bool,
    ) -> tokio::task::JoinHandle<anyhow::Result<()>> {
        tokio::spawn(async { Ok(()) })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    // ── rest_sign ─────────────────────────────────────────────────────────────

    #[test]
    fn test_rest_sign_known_vector() {
        use base64::Engine as _;
        use base64::engine::general_purpose::STANDARD as B64;
        use hmac::{Hmac, Mac};
        use sha2::Sha256;

        let secret    = "test_secret";
        let timestamp = "1700000000000";
        let method    = "POST";
        let path      = "/api/v3/trade/place-order";
        let body      = r#"{"category":"SPOT","symbol":"BTCUSDT"}"#;
        let prehash   = format!("{}{}{}{}", timestamp, method, path, body);
        let mut mac   = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).unwrap();
        mac.update(prehash.as_bytes());
        let expected  = B64.encode(mac.finalize().into_bytes());

        assert_eq!(rest_sign(secret, timestamp, method, path, body), expected);
    }

    #[test]
    fn test_rest_sign_empty_body_get() {
        let s1 = rest_sign("secret", "1700000000000", "GET", "/api/v3/market/ticker", "");
        let s2 = rest_sign("secret", "1700000000000", "GET", "/api/v3/market/ticker", "");
        assert_eq!(s1, s2);
    }

    // ── inst_type_for ─────────────────────────────────────────────────────────

    #[test]
    fn test_inst_type_spot() {
        assert_eq!(inst_type_for(MarketType::Spot), "spot");
    }

    #[test]
    fn test_inst_type_perpetual() {
        assert_eq!(inst_type_for(MarketType::Perpetual), "usdt-futures");
    }

    // ── category_for ─────────────────────────────────────────────────────────

    #[test]
    fn test_category_for_spot() {
        assert_eq!(category_for(MarketType::Spot), "SPOT");
    }

    #[test]
    fn test_category_for_perpetual() {
        assert_eq!(category_for(MarketType::Perpetual), "USDT-FUTURES");
    }

    // ── SubscribeMsg serialization ────────────────────────────────────────────

    #[test]
    fn test_subscribe_msg_bbo_and_trade() {
        let inst = "usdt-futures";
        let msg = SubscribeMsg {
            op: "subscribe".to_string(),
            args: vec![
                SubscribeArg { inst_type: inst.into(), topic: "books1".into(),      symbol: "BTCUSDT".into() },
                SubscribeArg { inst_type: inst.into(), topic: "publicTrade".into(), symbol: "BTCUSDT".into() },
            ],
        };
        let json = serde_json::to_string(&msg).unwrap();
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(v["op"], "subscribe");
        assert_eq!(v["args"].as_array().unwrap().len(), 2);
        assert_eq!(v["args"][0]["instType"], "usdt-futures");
        assert_eq!(v["args"][0]["topic"],    "books1");
        assert_eq!(v["args"][1]["topic"],    "publicTrade");
        assert_eq!(v["args"][1]["symbol"],   "BTCUSDT");
    }

    // ── apply_exponent ────────────────────────────────────────────────────────

    #[test]
    fn test_apply_exponent_negative() {
        // 6_569_038 × 10^-2 = 65690.38
        assert_eq!(apply_exponent(6_569_038, -2), dec!(65690.38));
    }

    #[test]
    fn test_apply_exponent_negative_4() {
        // 15_000 × 10^-4 = 1.5000
        assert_eq!(apply_exponent(15_000, -4), dec!(1.5));
    }

    #[test]
    fn test_apply_exponent_zero() {
        assert_eq!(apply_exponent(12345, 0), dec!(12345));
    }

    #[test]
    fn test_apply_exponent_positive() {
        // 100 × 10^2 = 10000
        assert_eq!(apply_exponent(100, 2), dec!(10000));
    }

    #[test]
    fn test_apply_exponent_negative_mantissa() {
        assert_eq!(apply_exponent(-6_570_000, -2), dec!(-65700));
    }

    // ── decode_bbo ────────────────────────────────────────────────────────────

    fn build_bbo_frame(
        ts_us: u64,
        bid_p: i64, bid_s: i64,
        ask_p: i64, ask_s: i64,
        price_exp: i8, size_exp: i8,
        symbol: &str,
    ) -> Vec<u8> {
        let block_length: u16 = 48;
        let mut data = Vec::new();
        data.extend_from_slice(&block_length.to_le_bytes());
        data.extend_from_slice(&1002u16.to_le_bytes()); // templateId
        data.extend_from_slice(&1u16.to_le_bytes());    // schemaId
        data.extend_from_slice(&1u16.to_le_bytes());    // version
        // root block
        data.extend_from_slice(&ts_us.to_le_bytes());
        data.extend_from_slice(&bid_p.to_le_bytes());
        data.extend_from_slice(&bid_s.to_le_bytes());
        data.extend_from_slice(&ask_p.to_le_bytes());
        data.extend_from_slice(&ask_s.to_le_bytes());
        data.push(price_exp as u8);
        data.push(size_exp as u8);
        data.extend_from_slice(&[0u8; 6]); // padding
        // symbol
        data.push(symbol.len() as u8);
        data.extend_from_slice(symbol.as_bytes());
        data
    }

    #[test]
    fn test_decode_bbo_perp_btcusdt() {
        // price exp=-2: mantissa/100; size exp=-4: mantissa/10000
        let frame = build_bbo_frame(
            1_700_000_000_000_000,
            6_570_000, 15_000,
            6_570_100, 20_000,
            -2, -4,
            "BTCUSDT",
        );
        let book = decode_bbo(&frame, MarketType::Perpetual, "BTCUSDT").unwrap();
        assert_eq!(book.exchange,       ExchangeName::Bitget);
        assert_eq!(book.market_type,    MarketType::Perpetual);
        assert_eq!(book.market_name,    "BTCUSDT");
        assert_eq!(book.bid_price(),    dec!(65700.00));
        assert_eq!(book.bid_quantity(), dec!(1.5));
        assert_eq!(book.ask_price(),    dec!(65701.00));
        assert_eq!(book.ask_quantity(), dec!(2.0));
        assert_eq!(book.server_time.timestamp_millis(), 1_700_000_000_000);
    }

    #[test]
    fn test_decode_bbo_spot_solusdt() {
        let frame = build_bbo_frame(
            2_000_000_000_000_000,
            15_050, 100_000,  // 15050 × 10^-2 = 150.50, 100000 × 10^-4 = 10.0
            15_051, 80_000,   // 15051 × 10^-2 = 150.51, 80000  × 10^-4 =  8.0
            -2, -4,
            "SOLUSDT",
        );
        let book = decode_bbo(&frame, MarketType::Spot, "SOLUSDT").unwrap();
        assert_eq!(book.market_type,    MarketType::Spot);
        assert_eq!(book.bid_price(),    dec!(150.50));
        assert_eq!(book.ask_price(),    dec!(150.51));
        assert_eq!(book.bid_quantity(), dec!(10.0));
        assert_eq!(book.ask_quantity(), dec!(8.0));
    }

    #[test]
    fn test_decode_bbo_too_short() {
        assert!(decode_bbo(&[0u8; 4], MarketType::Spot, "X").is_err());
    }

    // ── decode_trades ─────────────────────────────────────────────────────────

    fn build_trade_frame(
        price_exp: i8, size_exp: i8,
        trades: &[(u64, u64, i64, i64, u8)], // (ts_us, exec_id, price, size, side)
        symbol: &str,
    ) -> Vec<u8> {
        let root_block_length: u16 = 8;
        let entry_block_length: u16 = 40;
        let mut data = Vec::new();
        // header
        data.extend_from_slice(&root_block_length.to_le_bytes());
        data.extend_from_slice(&1003u16.to_le_bytes()); // templateId
        data.extend_from_slice(&1u16.to_le_bytes());    // schemaId
        data.extend_from_slice(&1u16.to_le_bytes());    // version
        // root block
        data.push(price_exp as u8);
        data.push(size_exp as u8);
        data.extend_from_slice(&[0u8; 6]); // padding
        // group header
        data.extend_from_slice(&entry_block_length.to_le_bytes());
        data.extend_from_slice(&(trades.len() as u16).to_le_bytes());
        // trade entries
        for &(ts, exec_id, price, size, side) in trades {
            data.extend_from_slice(&ts.to_le_bytes());
            data.extend_from_slice(&exec_id.to_le_bytes());
            data.extend_from_slice(&price.to_le_bytes());
            data.extend_from_slice(&size.to_le_bytes());
            data.push(side);
            data.extend_from_slice(&[0u8; 7]); // padding
        }
        // symbol
        data.push(symbol.len() as u8);
        data.extend_from_slice(symbol.as_bytes());
        data
    }

    #[test]
    fn test_decode_trades_single_buy() {
        let frame = build_trade_frame(
            -2, -4,
            &[(1_700_000_000_002_000, 9999, 6_566_738, 5_000, 0)],
            "BTCUSDT",
        );
        let trades = decode_trades(&frame, "BTCUSDT").unwrap();
        assert_eq!(trades.len(), 1);
        let t = &trades[0];
        assert_eq!(t.market_name.as_ref(), "BTCUSDT");
        assert_eq!(t.id,          "9999");
        assert_eq!(t.price,       dec!(65667.38));
        assert_eq!(t.size,        dec!(0.5));
        assert_eq!(t.side,        Some(StrategySide::Buy));
        assert!(!t.is_buyer_maker);
        assert_eq!(t.flow_source, FlowSource::Market);
        assert_eq!(t.time.timestamp_millis(), 1_700_000_000_002);
    }

    #[test]
    fn test_decode_trades_batch_sell() {
        let frame = build_trade_frame(
            -2, -4,
            &[
                (1_700_000_000_002_000, 10001, 6_566_578, 5_000, 0),
                (1_700_000_000_003_000, 10002, 6_566_600, 12_000, 1),
                (1_700_000_000_004_000, 10003, 6_566_450, 3_000, 0),
            ],
            "BTCUSDT",
        );
        let trades = decode_trades(&frame, "BTCUSDT").unwrap();
        assert_eq!(trades.len(), 3);
        assert_eq!(trades[1].side, Some(StrategySide::Sell));
        assert!(trades[1].is_buyer_maker);  // side=Sell → buyer is maker
        assert_eq!(trades[2].side, Some(StrategySide::Buy));
        assert!(!trades[2].is_buyer_maker);
        assert_eq!(trades[0].price, dec!(65665.78));
        assert_eq!(trades[1].price, dec!(65666.00));
        assert_eq!(trades[2].price, dec!(65664.50));
    }

    #[test]
    fn test_decode_trades_empty_group() {
        let frame = build_trade_frame(-2, -4, &[], "BTCUSDT");
        let trades = decode_trades(&frame, "BTCUSDT").unwrap();
        assert!(trades.is_empty());
    }

    #[test]
    fn test_decode_trades_too_short() {
        assert!(decode_trades(&[0u8; 4], "X").is_err());
    }

    // ── REST ticker types ─────────────────────────────────────────────────────

    #[test]
    fn test_unified_ticker_deserialization() {
        let json = r#"{
            "code": "00000",
            "msg":  "success",
            "data": [{
                "symbol":      "SOLUSDT",
                "bid1Price":   "149.99",
                "ask1Price":   "150.01",
                "bid1Size":    "25.5",
                "ask1Size":    "10.2",
                "lastPrice":   "150.00",
                "ts":          "1700000000000"
            }]
        }"#;
        let resp: RestResponse<Vec<TickerRestData>> = serde_json::from_str(json).unwrap();
        assert_eq!(resp.code, "00000");
        let data = resp.data.unwrap().remove(0);
        assert_eq!(data.bid1_price, "149.99");
        assert_eq!(data.ask1_price, "150.01");
        assert_eq!(data.bid1_size,  "25.5");
        assert_eq!(data.ask1_size,  "10.2");
        assert_eq!(data.ts.as_deref(), Some("1700000000000"));
    }

    #[test]
    fn test_ticker_server_time_parsed() {
        let ts_ms: i64 = 1700000000000;
        let data = TickerRestData {
            bid1_price: "149.99".into(),
            ask1_price: "150.01".into(),
            bid1_size:  "25.5".into(),
            ask1_size:  "10.2".into(),
            ts:         Some(ts_ms.to_string()),
        };
        let server_time = data.ts
            .as_deref()
            .and_then(|s| s.parse::<i64>().ok())
            .and_then(DateTime::from_timestamp_millis)
            .unwrap();
        assert_eq!(server_time.timestamp_millis(), ts_ms);
    }

    #[test]
    fn test_rest_response_api_error() {
        let json = r#"{"code":"40018","msg":"invalid symbol","data":null}"#;
        let resp: RestResponse<TickerRestData> = serde_json::from_str(json).unwrap();
        assert_ne!(resp.code, "00000");
        assert!(resp.data.is_none());
    }

    // ── Strategy markets ──────────────────────────────────────────────────────

    #[test]
    fn test_strategy_market_spot_solusdt() {
        let m = model::strategy_market_bitget_spot_solusdt();
        assert_eq!(m.exchange,    ExchangeName::Bitget);
        assert_eq!(m.market_type, MarketType::Spot);
        assert_eq!(m.name,        "SOLUSDT");
        assert_eq!(m.base,        "SOL");
        assert_eq!(m.quote,       "USDT");
        assert!(m.price_increment > dec!(0));
        assert!(m.maker_fee >= dec!(0));
        assert!(m.taker_fee >= dec!(0));
    }

    #[test]
    fn test_strategy_market_spot_btcusdt() {
        let m = model::strategy_market_bitget_spot_btcusdt();
        assert_eq!(m.exchange,    ExchangeName::Bitget);
        assert_eq!(m.market_type, MarketType::Spot);
        assert_eq!(m.name,        "BTCUSDT");
    }

    #[test]
    fn test_strategy_market_perp_solusdt() {
        let m = model::strategy_market_bitget_perp_solusdt();
        assert_eq!(m.exchange,    ExchangeName::Bitget);
        assert_eq!(m.market_type, MarketType::Perpetual);
        assert_eq!(m.name,        "SOLUSDT");
    }

    #[test]
    fn test_strategy_market_perp_btcusdt() {
        let m = model::strategy_market_bitget_perp_btcusdt();
        assert_eq!(m.exchange,    ExchangeName::Bitget);
        assert_eq!(m.market_type, MarketType::Perpetual);
        assert_eq!(m.name,        "BTCUSDT");
        assert!(m.maker_fee < model::strategy_market_bitget_spot_btcusdt().maker_fee);
    }

    #[test]
    fn test_strategy_markets_registered_in_global_map() {
        use crate::model::{ExchangeName, MarketType, StrategyMarket};
        assert!(StrategyMarket::get(ExchangeName::Bitget, MarketType::Spot,      "SOLUSDT").is_some());
        assert!(StrategyMarket::get(ExchangeName::Bitget, MarketType::Spot,      "BTCUSDT").is_some());
        assert!(StrategyMarket::get(ExchangeName::Bitget, MarketType::Perpetual, "SOLUSDT").is_some());
        assert!(StrategyMarket::get(ExchangeName::Bitget, MarketType::Perpetual, "BTCUSDT").is_some());
    }
}

