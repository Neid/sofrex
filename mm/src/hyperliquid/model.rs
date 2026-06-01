/// Hyperliquid WebSocket data structures and conversions to internal model types.
///
/// All field names match the Hyperliquid API exactly (camelCase JSON ↔ Rust).
/// Conversion functions produce the engine's canonical types so `mod.rs`
/// stays as thin routing logic.
///
/// # Zero-copy design
/// Structs on the hot path (BBO, trades, LOB, fills, order updates) borrow
/// `&'a str` slices directly from the JSON message buffer.  Numeric fields
/// are stored as primitives (u64, bool) and string-encoded numbers are parsed
/// on demand via [`parse_decimal`].  The only heap allocations on the ingestion
/// path are the Decimal values and the final boxed [`MmCommand`].
use std::sync::Arc;
use std::time::SystemTime;

use chrono::Utc;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use crate::model::{
    Balance, BestBook, ExchangeName, FlowSource, LimitOrderBook, MarketType, MmOrder, MmTrade,
    OrderId, StrategyOrderStatus, StrategyOrderType, StrategyTimeInForce, StrategySide,
};

// ── Subscription request types ────────────────────────────────────────────────

#[derive(Debug, Serialize)]
pub struct Subscribe {
    pub method: &'static str,
    pub subscription: Subscription,
}

/// Every subscription variant the client may send.
#[derive(Debug, Serialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum Subscription {
    Bbo { coin: String },
    Trades { coin: String },
    L2Book { coin: String },
    ActiveAssetCtx { coin: String },
    UserFills { user: String },
    UserEvents { user: String },
    OrderUpdates { user: String },
    ClearinghouseState { user: String },
    WebData2 { user: String },
}

impl Subscribe {
    pub fn bbo(coin: String)              -> Self { Self { method: "subscribe", subscription: Subscription::Bbo { coin } } }
    pub fn trades(coin: String)           -> Self { Self { method: "subscribe", subscription: Subscription::Trades { coin } } }
    pub fn l2_book(coin: String)          -> Self { Self { method: "subscribe", subscription: Subscription::L2Book { coin } } }
    pub fn active_asset_ctx(coin: String) -> Self { Self { method: "subscribe", subscription: Subscription::ActiveAssetCtx { coin } } }
    pub fn user_fills(user: String)       -> Self { Self { method: "subscribe", subscription: Subscription::UserFills { user } } }
    pub fn user_events(user: String)      -> Self { Self { method: "subscribe", subscription: Subscription::UserEvents { user } } }
    pub fn order_updates(user: String)    -> Self { Self { method: "subscribe", subscription: Subscription::OrderUpdates { user } } }
    pub fn clearinghouse_state(user: String) -> Self { Self { method: "subscribe", subscription: Subscription::ClearinghouseState { user } } }
    pub fn web_data2(user: String) -> Self { Self { method: "subscribe", subscription: Subscription::WebData2 { user } } }
}

// ── Top-level WebSocket envelope ──────────────────────────────────────────────

/// Zero-copy envelope: `channel` and `data` borrow directly from the JSON buffer.
/// Use `serde_json::from_str::<WsEnvelope>(&text)` to avoid any heap allocation
/// for the envelope itself.
#[derive(Debug, Deserialize)]
pub struct WsEnvelope<'a> {
    pub channel: &'a str,
    #[serde(borrow)]
    pub data: &'a RawValue,
}

// ── BBO ───────────────────────────────────────────────────────────────────────

/// One side of the best bid/offer — borrows price/size strings from the buffer.
#[derive(Debug, Deserialize)]
pub struct BboLevel<'a> {
    pub px: &'a str,
    pub sz: &'a str,
    #[allow(dead_code)]
    pub n: u32,
}

/// Payload for `{"channel":"bbo"}`.
#[derive(Debug, Deserialize)]
pub struct BboData<'a> {
    #[allow(dead_code)]
    pub coin: &'a str,
    /// Millisecond timestamp from the exchange.
    pub time: u64,
    /// `[bid, ask]` — either element can be `null` when the book side is empty.
    #[serde(borrow)]
    pub bbo: Vec<Option<BboLevel<'a>>>,
}

// ── Trades ────────────────────────────────────────────────────────────────────

/// One entry in the `{"channel":"trades"}` array — fully borrowed.
#[derive(Debug, Deserialize)]
pub struct TradeData<'a> {
    #[allow(dead_code)]
    pub coin: &'a str,
    /// `"B"` = buy aggressor, `"A"` = sell aggressor.
    pub side: &'a str,
    pub px: &'a str,
    pub sz: &'a str,
    pub time: u64,
    /// 50-bit hash of `(buyer_oid, seller_oid)`.
    pub tid: u64,
}

// ── L2 book ───────────────────────────────────────────────────────────────────

/// One price level in the L2 book — borrows price/size strings.
#[derive(Debug, Deserialize)]
pub struct WsLevel<'a> {
    pub px: &'a str,
    pub sz: &'a str,
    #[allow(dead_code)]
    pub n: u32,
}

/// Payload for `{"channel":"l2Book"}`.
#[derive(Debug, Deserialize)]
pub struct WsBook<'a> {
    #[allow(dead_code)]
    pub coin: &'a str,
    pub time: u64,
    /// `[bids, asks]` — each sorted best-first.
    #[serde(borrow)]
    pub levels: (Vec<WsLevel<'a>>, Vec<WsLevel<'a>>),
}

// ── Order updates ─────────────────────────────────────────────────────────────

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WsBasicOrder<'a> {
    pub coin: &'a str,
    /// `"B"` = buy, `"A"` = sell.
    pub side: &'a str,
    pub limit_px: &'a str,
    pub sz: &'a str,
    pub oid: u64,
    pub timestamp: u64,
    pub orig_sz: &'a str,
    pub cloid: Option<&'a str>,
}

/// One entry in `{"channel":"orderUpdates"}`.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WsOrderUpdate<'a> {
    #[serde(borrow)]
    pub order: WsBasicOrder<'a>,
    pub status: &'a str,
    pub status_timestamp: u64,
}

// ── User fills ────────────────────────────────────────────────────────────────

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WsFill<'a> {
    pub coin: &'a str,
    pub px: &'a str,
    pub sz: &'a str,
    /// `"B"` = buy, `"A"` = sell.
    pub side: &'a str,
    pub time: u64,
    pub closed_pnl: &'a str,
    pub hash: &'a str,
    pub oid: u64,
    pub crossed: bool,
    pub fee: &'a str,
    pub fee_token: &'a str,
    pub tid: u64,
    pub start_position: &'a str,
    pub dir: &'a str,
    pub builder_fee: Option<&'a str>,
}

/// Payload for `{"channel":"userFills"}`.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UserFillsData<'a> {
    pub is_snapshot: Option<bool>,
    #[allow(dead_code)]
    pub user: &'a str,
    #[serde(borrow)]
    pub fills: Vec<WsFill<'a>>,
}

// ── User events ───────────────────────────────────────────────────────────────
// These channels are infrequent (funding, liquidation, non-user cancels) — owned
// Strings are fine here; the savings would be negligible.

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WsUserFunding {
    pub time: u64,
    pub coin: String,
    pub usdc: String,
    pub szi: String,
    pub funding_rate: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct WsLiquidation {
    pub lid: u64,
    pub liquidator: String,
    pub liquidated_user: String,
    pub liquidated_ntl_pos: String,
    pub liquidated_account_value: String,
}

#[derive(Debug, Deserialize)]
pub struct WsNonUserCancel {
    pub coin: String,
    pub oid: u64,
}

/// One entry pushed on `{"channel":"userEvents"}`.
/// Fills are intentionally omitted — handled exclusively via the `userFills`
/// channel to avoid double-counting.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UserEventData {
    pub funding: Option<WsUserFunding>,
    pub liquidation: Option<WsLiquidation>,
    pub non_user_cancel: Option<Vec<WsNonUserCancel>>,
}

// ── Clearinghouse state ───────────────────────────────────────────────────────
// Infrequent (periodic refresh) — owned Strings acceptable.

#[derive(Debug, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct MarginSummary {
    pub account_value: String,
    pub total_ntl_pos: String,
    pub total_raw_usd: String,
    pub total_margin_used: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Position {
    pub coin: String,
    pub szi: String,
    pub entry_px: Option<String>,
    pub position_value: String,
    pub unrealized_pnl: String,
    pub return_on_equity: String,
    pub liquidation_px: Option<String>,
    pub margin_used: String,
    pub max_leverage: Option<serde_json::Value>,
}

#[derive(Debug, Deserialize)]
pub struct AssetPosition {
    #[serde(rename = "type")]
    pub position_type: String,
    pub position: Position,
}

/// Payload for `{"channel":"clearinghouseState"}`.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClearinghouseStateData {
    #[serde(default)]
    pub asset_positions: Vec<AssetPosition>,
    #[serde(default)]
    pub margin_summary: MarginSummary,
    #[serde(default)]
    pub cross_margin_summary: MarginSummary,
    #[serde(default)]
    pub cross_maintenance_margin_used: String,
    #[serde(default)]
    pub withdrawable: String,
}

// ── Active asset context ──────────────────────────────────────────────────────

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PerpsAssetCtx<'a> {
    pub day_ntl_vlm: &'a str,
    pub prev_day_px: &'a str,
    pub mark_px: &'a str,
    pub mid_px: Option<&'a str>,
    pub funding: &'a str,
    pub open_interest: &'a str,
    pub oracle_px: &'a str,
}

/// Payload for `{"channel":"activeAssetCtx"}`.
#[derive(Debug, Deserialize)]
pub struct ActiveAssetCtxData<'a> {
    #[allow(dead_code)]
    pub coin: &'a str,
    #[serde(borrow)]
    pub ctx: PerpsAssetCtx<'a>,
}

// ── Conversion helpers ────────────────────────────────────────────────────────

pub fn parse_decimal(s: &str) -> Option<Decimal> {
    s.parse::<Decimal>().ok()
}

pub fn millis_to_datetime(ms: u64) -> chrono::DateTime<Utc> {
    chrono::DateTime::from_timestamp_millis(ms as i64).unwrap_or_else(Utc::now)
}

pub fn side_from_str(s: &str) -> Option<StrategySide> {
    match s {
        "B" => Some(StrategySide::Buy),
        "A" => Some(StrategySide::Sell),
        _   => None,
    }
}

// ── BBO → BestBook ────────────────────────────────────────────────────────────

pub fn bbo_to_best_book(
    data:        BboData<'_>,
    market_type: MarketType,
    market_name: &str,
) -> Option<BestBook> {
    let bid = data.bbo.first().and_then(|o| o.as_ref())?;
    let ask = data.bbo.get(1).and_then(|o| o.as_ref())?;

    let mut bb = match market_type {
        MarketType::Perpetual => BestBook::new_perp(ExchangeName::Hyperliquid, market_name),
        _                     => BestBook::new_spot(ExchangeName::Hyperliquid, market_name),
    };
    bb.set_bid(parse_decimal(bid.px)?, parse_decimal(bid.sz)?);
    bb.set_ask(parse_decimal(ask.px)?, parse_decimal(ask.sz)?);
    bb.server_time = millis_to_datetime(data.time);
    bb.last_update = Utc::now();
    Some(bb)
}

// ── Trade → MmTrade ───────────────────────────────────────────────────────────

pub fn trade_to_mm_trade(data: TradeData<'_>, market_name: Arc<str>) -> Option<MmTrade> {
    // "B" aggressor = buyer hit the ask → maker was the seller → is_buyer_maker = false
    let is_buyer_maker = data.side == "A";
    Some(MmTrade {
        market_name,
        id:             data.tid.to_string(),
        order_id:       None,
        price:          parse_decimal(data.px)?,
        size:           parse_decimal(data.sz)?,
        side:           side_from_str(data.side),
        fee:            Decimal::ZERO,
        fee_currency:   None,
        time:           millis_to_datetime(data.time),
        is_buyer_maker,
        flow_source:    FlowSource::Market,
    })
}

// ── WsBook → LimitOrderBook ───────────────────────────────────────────────────

pub fn ws_book_to_lob(data: WsBook<'_>, market_type: MarketType) -> LimitOrderBook {
    let server_time = millis_to_datetime(data.time);

    let mut lob = match market_type {
        MarketType::Perpetual => LimitOrderBook { market_type: MarketType::Perpetual, ..LimitOrderBook::new_spot() },
        _                     => LimitOrderBook::new_spot(),
    };
    lob.server_time = server_time;
    lob.last_update = SystemTime::now();

    for (i, level) in data.levels.0.iter().take(20).enumerate() {
        let px = parse_decimal(level.px).unwrap_or(Decimal::ZERO);
        let sz = parse_decimal(level.sz).unwrap_or(Decimal::ZERO);
        lob.bids[i] = (px, sz);
    }
    for (i, level) in data.levels.1.iter().take(20).enumerate() {
        let px = parse_decimal(level.px).unwrap_or(Decimal::ZERO);
        let sz = parse_decimal(level.sz).unwrap_or(Decimal::ZERO);
        lob.asks[i] = (px, sz);
    }
    lob
}

// ── WsOrderUpdate → MmOrder ───────────────────────────────────────────────────

/// Maps Hyperliquid order status strings to [`StrategyOrderStatus`].
pub fn order_status_from_str(s: &str) -> StrategyOrderStatus {
    match s {
        "open"                     => StrategyOrderStatus::Open,
        "filled"                   => StrategyOrderStatus::Filled,
        "canceled" | "marginCanceled"
        | "vaultWithdrawalCanceled"
        | "openInterestCapCanceled"
        | "selfTradeCanceled"
        | "reduceOnlyCanceled"
        | "siblingFilledCanceled"
        | "delistedCanceled"
        | "liquidatedCanceled"
        | "scheduledCancel"        => StrategyOrderStatus::Canceled,
        s if s.ends_with("Rejected") => StrategyOrderStatus::Rejected,
        _                          => StrategyOrderStatus::Unknown,
    }
}

pub fn order_update_to_mm_order(update: WsOrderUpdate<'_>, market_name: &str) -> Option<MmOrder> {
    let o        = &update.order;
    let price    = parse_decimal(o.limit_px)?;
    let sz       = parse_decimal(o.sz)?;
    let orig_sz  = parse_decimal(o.orig_sz).unwrap_or(sz);
    let filled   = (orig_sz - sz).max(Decimal::ZERO);
    let side     = side_from_str(o.side)?;
    let tif      = if o.cloid.is_some() { Some(StrategyTimeInForce::GTC) } else { None };
    let status   = order_status_from_str(update.status);

    Some(MmOrder {
        market_name:       market_name.to_string(),
        order_id:          OrderId::from_i64(o.oid as i64),
        client_order_id:   o.cloid.map(|s| s.to_string()),
        price,
        side,
        status,
        size:              orig_sz,
        last_filled_size:  Decimal::ZERO,
        remaining_size:    sz,
        cumulative_size:   filled,
        cumulative_amount: filled * price,
        fee:               Decimal::ZERO,
        order_type:        StrategyOrderType::Limit,
        time_in_force:     tif,
        creation_time:     Some(millis_to_datetime(o.timestamp)),
        trade_time:        match status {
            StrategyOrderStatus::Open => None,
            _                        => Some(millis_to_datetime(update.status_timestamp)),
        },
        event_time:        None,
        reduce_only:       false,
    })
}

// ── WsFill → MmTrade ─────────────────────────────────────────────────────────

pub fn ws_fill_to_mm_trade(fill: WsFill<'_>, market_name: Arc<str>) -> Option<MmTrade> {
    let is_buyer_maker = fill.side == "A";
    Some(MmTrade {
        market_name,
        id:           fill.tid.to_string(),
        order_id:     Some(OrderId::from_i64(fill.oid as i64)),
        price:        parse_decimal(fill.px)?,
        size:         parse_decimal(fill.sz)?,
        side:         side_from_str(fill.side),
        fee:          parse_decimal(fill.fee).unwrap_or(Decimal::ZERO),
        fee_currency: Some(Arc::from(fill.fee_token)),
        time:         millis_to_datetime(fill.time),
        is_buyer_maker,
        flow_source:  FlowSource::SelfTrade,
    })
}

// ── Hyperliquid API message type ─────────────────────────────────────────────

/// Commands sent from the worker thread to the async Hyperliquid API task.
#[derive(Debug)]
pub enum HplApiMsg {
    PlaceOrder(crate::model::MmOrder),
    CancelOrder(crate::model::MmOrderCancel),
    CancelAll,
}

// ── ClearinghouseState → Vec<Balance> ────────────────────────────────────────

pub fn clearinghouse_to_balances(data: ClearinghouseStateData) -> Vec<Balance> {
    let mut balances: Vec<Balance> = data.asset_positions
        .into_iter()
        .filter_map(|ap| {
            let pos = parse_decimal(&ap.position.szi)?;
            Some(Balance { name: ap.position.coin, position: pos })
        })
        .collect();

    if let Some(usdc) = parse_decimal(&data.margin_summary.account_value) {
        if usdc > rust_decimal::Decimal::ZERO {
            balances.push(Balance { name: "USDC".to_string(), position: usdc });
        }
    }
    balances
}
