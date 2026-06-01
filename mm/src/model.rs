use num::FromPrimitive;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use std::collections::VecDeque;
use std::fmt::Display;
use std::sync::Arc;
use std::sync::RwLock;
use std::time::Duration;
use std::time::SystemTime;
use std::collections::BTreeMap;
use std::vec;
use num::ToPrimitive;
use chrono::{DateTime, Utc};
use tokio::sync::mpsc;
use serde::{Deserialize, Serialize};
use tracing::error;
use clap::Parser;
use once_cell::sync::Lazy;
use std::collections::HashMap;
use strum::Display;

use sea_orm::{ActiveModelTrait, DatabaseConnection, EntityTrait, QueryFilter};
use entity;
use entity::market_info;
use sea_orm::prelude::*;


use peroxide::fuga::*;
use peroxide::hstack;

#[derive(Parser, Debug)]
#[command(version, about, long_about = None)]
pub struct Cli {
    /// Disable trading, only read data from exchange (no credentials required)
    #[clap(long, action)]
    pub no_user_stream: bool,

    /// Save in addition best bid/ask and trade data to database
    #[clap(short, long, action)]
    pub save_to_db: bool,

    /// Exchange to make on
    #[clap(long, value_enum)]
    pub exchange: AvailableExchange,

    /// Market to make on
    #[clap(long, value_enum)]
    pub market: AvailableMarket,
}

pub struct StrategyComm
{
    pub command_sender: mpsc::Sender<MmCommand>,
    //pub command_receiver: mpsc::Receiver<BncCommand>,
    pub exchange_api: Box<dyn ExchangeCommunication>,
    pub exchange_stream: Box<dyn ExchangeStreams>,
    pub post_only: bool,
    //pub market: String,
    pub market: StrategyMarket,
    pub cli: Cli
}

impl StrategyComm
{
    pub async fn send_command(&self, cmd: MmCommand) -> anyhow::Result<()> {
        self.command_sender.send(cmd).await?;
        Ok(())
    }

    pub async fn balances(&self) -> anyhow::Result<Box<dyn ExtendBalance>> {

        if self.cli.no_user_stream {
            // no user stream, return empty balance
            let balance: Box<dyn ExtendBalance> = Box::new(MmBalance::empty());
            return Ok(balance);
        }
        self.exchange_api.as_ref().request_account_balance_update();
        anyhow::bail!("Receive MmCommand::PositionBalance from command_receiver to get balance");
    }

    pub async fn get_best_book(&self) -> anyhow::Result<BestBook> {
        
        self.exchange_api.as_ref().get_best_book(&self.market).await?
    }

    pub fn command_sender(&self) -> mpsc::Sender<MmCommand> {
        self.command_sender.clone()
    }

    pub fn post_only(&self) -> bool {
        self.post_only
    }

    pub fn stream_task(&self) -> JoinHandle<()> {
        self.exchange_stream.start_user_stream()
    }

    pub fn subscribe_to_market_task(&self) -> JoinHandle<anyhow::Result<()>> {
        self.exchange_stream.subscribe_to_spots(&[self.market.clone()], true, false)
    }
}


#[derive(clap::ValueEnum, Clone, Debug, PartialEq, Hash)]
pub enum AvailableMarket {
    BTCFDUSD,
    BTCUSDC,
    SOLFDUSD,
    SOLUSDC,
    SOLUSDT,
    ETHUSDT,
    ETHUSDC,
    LINKFDUSD,
    SOLUSDCPERP,
}

#[derive(clap::ValueEnum, Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum AvailableExchange {
    BNC,
    MEXC,
    KUCOIN,
    /// MEXC spot maker (0 % fee) quoted against Binance perp signal
    CROSSVENUE,
    /// MEXC futures (perpetual) maker quoted against Binance perp signal
    MEXCFUT,
    /// Hyperliquid perpetual maker quoted against Binance perp signal
    HPL,
}

#[derive(Debug, Clone, Copy)]
pub struct Fee {
    pub taker_fee: Decimal,
    pub maker_fee: Decimal,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PriceSize {
    pub price: Decimal,
    pub size: Decimal,
}

pub type Bid = PriceSize;
pub type Ask = PriceSize;

pub struct BidAsk{
    pub bid: Bid,
    pub ask: Ask,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Balance {
    pub name: String,
    pub position: Decimal,
    //pub mkt_value: Decimal,
}

#[derive(Debug, Display, Clone, PartialEq, Eq, Hash, Copy, Serialize, Deserialize)]
#[derive(Default)]
pub enum ExchangeName {
    IB,
    #[default]
    Binance,
    Kucoin,
    Mexc,
    Bitget,
    Hyperliquid
}


#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LimitOrderBook {
    pub market_type: MarketType,
    //pub bids: BTreeMap<Decimal, Decimal>,
    //pub asks: BTreeMap<Decimal, Decimal>,
    /// bids are sorted in descending order
    pub bids: [(Decimal, Decimal); 20],
    pub asks: [(Decimal, Decimal); 20],
    pub last_update: SystemTime,
    pub server_time: DateTime<Utc>,
}

impl LimitOrderBook {
    pub fn new_spot() -> Self {
        Self {
            //bids: BTreeMap::new(),
            //asks: BTreeMap::new(),
            // price, quantity
            market_type: MarketType::Spot,
            bids: [(dec!(0), dec!(0)); 20],
            asks: [(dec!(0), dec!(0)); 20],
            last_update: SystemTime::now(),
            server_time: Utc::now()
        }
    }

    pub fn new_perp() -> Self {
        Self {
            //bids: BTreeMap::new(),
            //asks: BTreeMap::new(),
            // price, quantity
            market_type: MarketType::Perpetual,
            bids: [(dec!(0), dec!(0)); 20],
            asks: [(dec!(0), dec!(0)); 20],
            last_update: SystemTime::now(),
            server_time: Utc::now()
        }
    }

    pub fn len(&self) -> usize {
        self.bids.len() + self.asks.len()
    }

    pub fn is_empty(&self) -> bool {
        self.bids.is_empty() && self.asks.is_empty()
    }

    pub fn best_bid(&self) -> Option<&(Decimal, Decimal)> {
        self.bids.first()
    }

    pub fn best_ask(&self) -> Option<&(Decimal, Decimal)> {
        self.asks.first()
    }

    pub fn mid_price(&self) -> Decimal {
        if let Some(bid) = self.best_bid()
            && let Some(ask) = self.best_ask() {
                return (bid.0 + ask.0) / dec!(2);
            }
        dec!(0)
    }

    pub fn update_with_best_book(&mut self, best_book: &BestBook) {
        self.bids[0] = (best_book.bid_price, best_book.bid_quantity);
        self.asks[0] = (best_book.ask_price, best_book.ask_quantity);
        self.last_update = SystemTime::now();
        self.server_time = best_book.server_time;
    }

    pub fn bids(&self) -> BTreeMap<Decimal, Decimal> {
        self.bids.iter().cloned().collect()
    }

    pub fn asks(&self) -> BTreeMap<Decimal, Decimal> {
        self.asks.iter().cloned().collect()
    }

}

impl Default for LimitOrderBook {
    fn default() -> Self {
        Self::new_spot()
    }
}

// best bid and ask prices
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BestBook {
    pub exchange: ExchangeName,
    pub market_name: String,
    pub market_type: MarketType,

    // sometimes we need to store f64 values for intense calculations which are faster than Decimal
    bid_price: Decimal,
    bid_price_f64: f64,
    bid_quantity: Decimal,
    bid_quantity_f64: f64,
    ask_price: Decimal,
    ask_price_f64: f64,
    ask_quantity: Decimal,
    ask_quantity_f64: f64,

    // this is the timestamp when we created this struct
    pub last_update: DateTime<Utc>,
    // this is timestamp from server
    pub server_time: DateTime<Utc>,
}

impl Default for BestBook {
    fn default() -> Self {
        Self::new_spot(ExchangeName::default(), "BTCFDUSD")
    }
}

impl From<binance::rest_model::Tickers> for BestBook {
    fn from(ticker: binance::rest_model::Tickers) -> Self {
        let mut best_book = BestBook::new_spot(ExchangeName::Binance, &ticker.symbol);
        best_book.set_bid_f64(ticker.bid_price, ticker.bid_qty);
        best_book.set_ask_f64(ticker.ask_price, ticker.ask_qty);
        best_book
    }
}

impl BestBook {
    pub fn new_spot(exchange: ExchangeName, market_name: &str) -> BestBook {
        BestBook {
            exchange,
            market_name: market_name.into(),
            market_type: MarketType::Spot,
            bid_price: dec!(0),
            bid_price_f64: 0.0,
            bid_quantity: dec!(0),
            bid_quantity_f64: 0.0,
            ask_price: dec!(0),
            ask_price_f64: 0.0,
            ask_quantity: dec!(0),
            ask_quantity_f64: 0.0,
            last_update: Utc::now(),
            server_time:  Utc::now()
        }
    }

    pub fn new_perp(exchange: ExchangeName, market_name: &str) -> BestBook {
        BestBook {
            exchange,
            market_name: market_name.into(),
            market_type: MarketType::Perpetual,
            bid_price: dec!(0),
            bid_price_f64: 0.0,
            bid_quantity: dec!(0),
            bid_quantity_f64: 0.0,
            ask_price: dec!(0),
            ask_price_f64: 0.0,
            ask_quantity: dec!(0),
            ask_quantity_f64: 0.0,
            last_update: Utc::now(),
            server_time: Utc::now()
        }
    }

    pub fn set_market_type(&mut self, market_type: MarketType) {
        self.market_type = market_type;
    }

    pub fn set_server_time(&mut self, server_time: DateTime<Utc>) {
        self.server_time = server_time;
    }

    pub fn market_name(&self) -> &str {
        &self.market_name
    }

    pub fn matches_market(&self, market: &StrategyMarket) -> bool {
        self.exchange == market.exchange
            && self.market_name == market.name
            && self.market_type == market.market_type
    }

    pub fn matches_bb(&self, bb: &BestBook) -> bool {
        self.exchange == bb.exchange
            && self.market_name == bb.market_name
            && self.market_type == bb.market_type
    }

    pub fn set_ask(&mut self, price: Decimal, quantity: Decimal) {
        self.ask_price = price;
        self.ask_quantity = quantity;
        self.ask_price_f64 = price.to_f64().unwrap_or_default();
        self.ask_quantity_f64 = quantity.to_f64().unwrap_or_default();
    }

    pub fn set_ask_f64(&mut self, price: f64, quantity: f64) {
        self.ask_price_f64 = price;
        self.ask_quantity_f64 = quantity;
        self.ask_price = Decimal::from_f64(price).unwrap_or_default();
        self.ask_quantity = Decimal::from_f64(quantity).unwrap_or_default();
    }

    pub fn set_bid(&mut self, price: Decimal, quantity: Decimal) {
        self.bid_price = price;
        self.bid_quantity = quantity;
        self.bid_price_f64 = price.to_f64().unwrap_or_default();
        self.bid_quantity_f64 = quantity.to_f64().unwrap_or_default();
    }

    pub fn set_bid_f64(&mut self, price: f64, quantity: f64) {
        self.bid_price_f64 = price;
        self.bid_quantity_f64 = quantity;
        self.bid_price = Decimal::from_f64(price).unwrap_or_default();
        self.bid_quantity = Decimal::from_f64(quantity).unwrap_or_default();
    }

    pub fn update(&mut self, data: &BestBook) {
        assert_eq!(self.exchange, data.exchange);
        assert_eq!(self.market_type, data.market_type);

        if data.bid_price > dec!(0) {
            self.bid_price = data.bid_price;
            self.bid_price_f64 = data.bid_price_f64;
        }

        if data.bid_quantity > dec!(0) {
            self.bid_quantity = data.bid_quantity;
            self.bid_quantity_f64 = data.bid_quantity_f64;
        }

        if data.ask_price > dec!(0) {
            self.ask_price = data.ask_price;
            self.ask_price_f64 = data.ask_price_f64;
        }

        if data.ask_quantity > dec!(0) {
            self.ask_quantity = data.ask_quantity;
            self.ask_quantity_f64 = data.ask_quantity_f64;
        }

        self.last_update = data.last_update;
        self.server_time = data.server_time;
    }

    pub fn update_data(&mut self, data: ((&Decimal, &Decimal), (&Decimal, &Decimal)), server_time: DateTime<Utc>) {
        self.bid_price = *data.0.0;
        self.bid_quantity = *data.0.1;
        self.bid_price_f64 = self.bid_price.to_f64().unwrap_or_default();
        self.bid_quantity_f64 = self.bid_quantity.to_f64().unwrap_or_default();

        self.ask_price = *data.1.0;
        self.ask_quantity = *data.1.1;
        self.ask_price_f64 = self.ask_price.to_f64().unwrap_or_default();
        self.ask_quantity_f64 = self.ask_quantity.to_f64().unwrap_or_default();

        self.last_update = Utc::now();
        self.server_time = server_time;
    }

    pub fn is_ask_set(&self) -> bool {
        self.ask_price > dec!(0) && self.ask_quantity > dec!(0)
    }

    pub fn is_bid_set(&self) -> bool {
        self.bid_price > dec!(0) && self.bid_quantity > dec!(0)
    }

    pub fn is_set(&self) -> bool {
        self.is_ask_set() && self.is_bid_set()
    }

    pub fn mid_price(&self) -> Decimal {
        (self.bid_price + self.ask_price) / dec!(2)
    }
    pub fn mid_price_f64(&self) -> f64 {
        (self.bid_price_f64 + self.ask_price_f64) / 2.0
    }

    pub fn spread(&self) -> Decimal {
        self.ask_price - self.bid_price
    }

    pub fn spread_f64(&self) -> f64 {
        self.ask_price_f64 - self.bid_price_f64
    }

    pub fn spread_in_ticks(&self, tick_size: f64) -> f64 {
        (self.spread_f64() / tick_size).round()
    }

    pub fn bid_price(&self) -> Decimal {
        self.bid_price
    }
    pub fn set_bid_price(&mut self, price: Decimal) -> Decimal{
        self.bid_price = price;
        self.bid_price_f64 = price.to_f64().unwrap_or_default();
        self.bid_price
    }
    pub fn bid_quantity(&self) -> Decimal {
        self.bid_quantity
    }
    pub fn bid_price_f64(&self) -> f64 {
        self.bid_price_f64
    }
    pub fn bid_quantity_f64(&self) -> f64 {
        self.bid_quantity_f64
    }
    pub fn set_bid_quantity(&mut self, qty: Decimal) {
        self.bid_quantity = qty;
        self.bid_quantity_f64 = qty.to_f64().unwrap_or_default();
    }
    pub fn ask_price(&self) -> Decimal {
        self.ask_price
    }
    pub fn set_ask_price(&mut self, price: Decimal) -> Decimal {
        self.ask_price = price;
        self.ask_price_f64 = price.to_f64().unwrap_or_default();
        self.ask_price
    }
    pub fn ask_quantity(&self) -> Decimal {
        self.ask_quantity
    }
    pub fn ask_price_f64(&self) -> f64 {
        self.ask_price_f64
    }
    pub fn ask_quantity_f64(&self) -> f64 {
        self.ask_quantity_f64
    }
    pub fn set_ask_quantity(&mut self, qty: Decimal) {
        self.ask_quantity = qty;
        self.ask_quantity_f64 = qty.to_f64().unwrap_or_default();
    }

    pub fn imbalance(&self) -> Decimal {
        if self.bid_quantity + self.ask_quantity > dec!(0) {
            return self.bid_quantity  / (self.bid_quantity + self.ask_quantity);
        }
        dec!(0)
    }

    /// The higher the bid quantity the closer wmid price is to ask and the opposite is true too, the higher the ask quantity
    /// wmid price is closer to bid
    pub fn weighted_mid_price(&self) -> Decimal {
        let imbalance = self.imbalance();
        self.bid_price * (dec!(1.0) - imbalance) + self.ask_price * imbalance
    }

    pub fn micro_price(&self) -> Decimal {
        // not sure if worth it because microprice is between bid and ask and between weighted mid price and mid price
        todo!("from doc/ssrn-2970694.pdf");
    }

    pub fn imbalance_f64(&self) -> f64 {
        if self.bid_quantity_f64 + self.ask_quantity_f64 > 0.0 {
            return self.bid_quantity_f64 / (self.bid_quantity_f64 + self.ask_quantity_f64);
        }
        0.0
    }

    pub fn weighted_mid_price_f64(&self) -> f64 {
        let imbalance = self.imbalance_f64();
        self.bid_price_f64 * (1.0 - imbalance) + self.ask_price_f64 * imbalance
    }

    /// Proximity score for weighted mid price to bid/ask bounds.
    /// When it is 1 then wmid=bid score is 1 when wmid=ask score is -1 and everything in between.
    pub fn wmid_proximity_score(&self) -> f64 {
        let top = self.ask_price_f64;
        let bottom = self.bid_price_f64;
        let midpoint = self.mid_price_f64();
        let range = top - bottom;
        let wmid = self.weighted_mid_price_f64();

        if range == 0.0 {
            return 0.0; // avoid division by zero; or return NaN if preferred
        }

        2.0 * (wmid - midpoint) / range
    }

    /// Simple microprice:
    /// MicroPrice = (AskSize * BidPrice + BidSize * AskPrice) / (BidSize + AskSize)
    pub fn simple_microprice(&self) -> f64 {
        if self.bid_quantity_f64 + self.ask_quantity_f64 > 0.0 {
            return (self.ask_quantity_f64 * self.bid_price_f64 + self.bid_quantity_f64 * self.ask_price_f64)
                / (self.bid_quantity_f64 + self.ask_quantity_f64);
        }
        0.0
    }

    pub fn bid_ask(&self) -> BidAsk {
        BidAsk {
            bid: Bid { price: self.bid_price, size: self.bid_quantity },
            ask: Ask { price: self.ask_price, size: self.ask_quantity },
        }
    }
}

impl PartialEq for BestBook {
    fn eq(&self, other: &Self) -> bool {
        if self.exchange == other.exchange
            && self.market_name == other.market_name
            && self.market_type == other.market_type
            && self.bid_price == other.bid_price
            //&& self.bid_quantity == other.bid_quantity
            && self.ask_price == other.ask_price
            //&& self.ask_quantity == other.ask_quantity
        {
            return true;
        }
        false
    }
}

// TODO Functions below are to get rid of Decimal in strategy calculations and use f64 instead, because it is much faster.
// Always round bids down and asks up — never cross the spread by rounding
#[inline(always)]
pub fn round_down_to_tick(price: f64, tick: f64) -> f64 {
    (price / tick).floor() * tick
}

#[inline(always)]
pub fn round_up_to_tick(price: f64, tick: f64) -> f64 {
    (price / tick).ceil() * tick
}

#[inline(always)]
pub fn round_down_to_lot(qty: f64, lot: f64) -> f64 {
    (qty / lot).floor() * lot
}

// ── at the API boundary: f64 → exchange string ─────────────────────────
// This is where precision matters for the wire format
pub fn format_price(price: f64, tick: f64) -> String {
    // Count decimal places in tick to know how many to print
    let decimals = tick_decimals(tick);
    format!("{:.prec$}", price, prec = decimals)
}

pub fn tick_decimals(tick: f64) -> usize {
    // tick = 0.001 → 3 decimal places
    // tick = 0.01  → 2 decimal places
    // tick = 1.0   → 0 decimal places
    let mut t = tick;
    let mut d = 0usize;
    while t < 1.0 - 1e-10 {
        t *= 10.0;
        d += 1;
    }
    d
}

impl StrategyMarketKey for BestBook {
    fn market_key(&self) -> MarketKey {
        (self.exchange, self.market_type, self.market_name.to_lowercase())
    }
}

#[derive(Debug, Clone, Copy)]
pub struct CummulativePriceLevels {
    price_level: [f64; 40],
    quantity: [f64; 40],
}

impl Default for CummulativePriceLevels {
    fn default() -> Self {
        Self::new()
    }
}

impl CummulativePriceLevels {

    pub fn new() -> Self {
        CummulativePriceLevels {
            price_level: [0.0; 40],
            quantity: [0.0; 40],
        }
    }

    pub fn update(&mut self, bids: &BTreeMap<Decimal, Decimal>, asks: &BTreeMap<Decimal, Decimal>) {
        // BTreeMap iter() is sorted by key: highest to lowest bids, lowest to highest asks
        //let best_bid = bids.iter().rev().next().unwrap();
        //let best_ask = asks.iter().next().unwrap();


        let mut accu = dec!(0.0);
        let bids: BTreeMap<Decimal, Decimal> = bids.iter()
            .rev()
            .take(20)
            .map(|bid| {
                accu += bid.1;
                (*bid.0, accu)
            })
            .collect();
        let mut accu = dec!(0.0);
        let asks: BTreeMap<Decimal, Decimal> = asks.iter()
            .take(20)
            .map(|bid| {
                accu += bid.1;
                (*bid.0, accu)
            })
            .collect();

        let merged: BTreeMap<&Decimal, &Decimal> = bids.iter().chain(asks.iter()).collect();
        let price_level: Vec<f64> = merged
            .keys()
            .cloned()
            .map(|d| d.to_f64().unwrap())
            .collect();
        //log::info!("price_level: {:?}", price_level);
        let quantity: Vec<f64> = merged
            .values()
            .cloned()
            .map(|d| d.to_f64().unwrap())
            .collect();
        //log::info!("quantity: {:?}", quantity);

        for (i, v) in price_level.into_iter().enumerate() {
            self.price_level[i] = v;
        }

        for (i, v) in quantity.into_iter().enumerate() {
            self.quantity[i] = v;
        }
    }

    pub fn curve_fit(&self) -> Vec<f64> {
        let price_level: Vec<f64> = self.price_level.into();
        let quantity: Vec<f64> = self.quantity.into();
        let data = hstack!(price_level, quantity);
        let n_init = vec![1f64, 1f64, 1f64];

        // Optimizer setting
        let mut opt = Optimizer::new(data, quad);
        
        //p.print();                  // Optimized parameter
        //opt.get_error().print();
        opt
            .set_init_param(n_init)
            .set_max_iter(50)
            .set_method(LevenbergMarquardt)
            .optimize()
    }
}

//Todo move to strategy Avalenida Stoikov
fn quad(x: &Vec<f64>, n: Vec<AD>) -> Option<Vec<AD>> {
    // quadratic fit
    //a * (x*x) - (b * x) + c
    Some(
        x.clone()
            .into_iter()
            .map(|t| AD1(t, 0f64))
            .map(|t| n[0] * t * t - (n[1] * t) + n[2])
            .collect(),
    )
    /*
    Some(
        x.clone().into_iter()
            .map(|t| AD1(t, 0f64))
            .map(|t| t.pow(n[0]))
            .collect()
    )
    */
}

pub trait HandleExchange {
    fn new(name: ExchangeName, sender: mpsc::Sender<BestBook>) -> Self;
    fn update_order_book(&self, order_book: BestBook);
    fn get_name(&self) -> ExchangeName;
    fn get_supported_markets(&self) -> Vec<String>;
    fn get_fess(&self) -> Fee;
    fn post_order(&self);
    fn cancel_order(&self);
    fn modify_order(&self);
}

#[derive(Debug)]
pub struct MmPlacingOrderError {
    pub order: MmOrder,
    pub error: anyhow::Error,
}
#[derive(Debug)]
pub struct MmOrderCancelResult {
    pub cancel: MmOrderCancel,
    pub success: bool,
    pub error: Option<anyhow::Error>,
}

#[derive(Debug)]
pub enum Command<Order, Trade>
where
    Order: StrategyOrder,
    Trade: StrategyTrade
{
    IntervalTick,
    OrderInfo(Box<Order>),
    OrderFilled(Box<Trade>),

    // get rid of this
    DoneWaitingForSecondFill,

    BestBook(Box<BestBook>),
    BidsAsks(Box<LimitOrderBook>),
    PositionBalance(Box<Vec<Balance>>),

    PlacingError(MmPlacingOrderError),
    OrderCancelResult(MmOrderCancelResult)

}
pub type MmCommand = Command<MmOrder, MmTrade>;

pub trait MmCommandAccess
{
    //fn interval_tick() -> Self;
    fn order_info() -> Self;
    fn order_filled() -> Self;
    //fn done_waiting_for_second_fill() -> Self;
    fn best_book() -> Self;
    fn bids_asks() -> Self;
    fn position_balance() -> Self;
    //fn communication_errror() -> Self;
}


impl<Order, Trade> MmCommandAccess for Command<Order, Trade>
where
    Order: StrategyOrder,
    Trade: StrategyTrade
{
    /*
    fn interval_tick() -> Self {
        Self::IntervalTick
    }
    fn done_waiting_for_second_fill() -> Self {
        Self::DoneWaitingForSecondFill
    }
    */

    fn order_info() -> Self {
        todo!()
        //Self::OrderInfo
    }

    fn order_filled() -> Self {
        todo!()
        //Self::OrderFilled
    }

    fn best_book() -> Self {
        todo!()
        //Self::BestBook
    }

    fn bids_asks() -> Self {
        todo!()
        //Self::BidsAsks
    }

    fn position_balance() -> Self {
        todo!()
    }

    //fn communication_errror() -> Self {
    //    todo!()
    //}
}

#[derive(Debug, Display, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub enum MarketType {
    Spot,
    Perpetual,
    //Option,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StrategyMarket {
    pub name: String,
    pub market_type: MarketType,
    pub base: String,
    pub quote: String,
    pub price_increment: Decimal,
    /// minimum size for order
    pub min_provide_size: Decimal,
    /// minimum value (qty* price) for order
    pub min_qty_value: Decimal,
    pub exchange: ExchangeName,
    pub maker_fee: Decimal,
    pub maker_fee_f64: f64,
    pub taker_fee: Decimal,
    pub qty_precision: u32,
    pub price_precision: u32,

    pub market_info_db_id: Option<i32>,
}

impl StrategyMarket {
    pub fn new_spot(base: &str, quote: &str, exchange: ExchangeName) -> Self {
        Self {
            base: base.to_string(),
            quote: quote.to_string(),
            name: base.to_string() + quote,
            market_type: MarketType::Spot,
            price_increment: dec!(0.01),
            min_provide_size: dec!(0.01),
            min_qty_value: dec!(1),
            exchange,
            maker_fee: dec!(0.0),
            maker_fee_f64: 0.0,
            taker_fee: dec!(0.0),
            qty_precision: 8,
            price_precision: 8,
            market_info_db_id: None,
        }
    }

    pub fn new_fut(exchange: ExchangeName, name: &str, base: &str, quote: &str) -> Self {
        Self {
            base: base.to_string(),
            quote: quote.to_string(),
            name: name.to_string(),
            market_type: MarketType::Perpetual,
            price_increment: dec!(0.01),
            min_provide_size: dec!(0.01),
            min_qty_value: dec!(1),
            exchange,
            maker_fee: dec!(0.0),
            maker_fee_f64: 0.0,
            taker_fee: dec!(0.0),
            qty_precision: 8,
            price_precision: 8,
            market_info_db_id: None,
        }
    }

    pub fn init_best_book(&self) -> BestBook {
        match self.market_type {
            MarketType::Spot => BestBook::new_spot(self.exchange, &self.name),
            MarketType::Perpetual => BestBook::new_perp(self.exchange, &self.name),
        }
    }

    pub fn market_type(&self) -> MarketType {
        self.market_type
    }

    pub fn maker_fee(&self) -> Decimal {
        self.maker_fee
    }

    pub fn maker_fee_f64(&self) -> f64 {
        self.maker_fee_f64
    }

    pub fn name_clone(&self) -> String {
        self.name.clone()
    }

    pub fn round_qty(&self, qty: Decimal) -> Decimal {
        qty.round_dp_with_strategy(self.qty_precision, rust_decimal::RoundingStrategy::MidpointAwayFromZero)
    }

    pub fn round_price(&self, price: Decimal) -> Decimal {
        if self.price_increment > Decimal::ZERO {
            (price / self.price_increment).round() * self.price_increment
        } else {
            price.round_dp_with_strategy(self.price_precision, rust_decimal::RoundingStrategy::MidpointAwayFromZero)
        }
    }

    /// Round `price` DOWN to the nearest grid step.  Use this for passive
    /// Buy LimitMaker prices so nearest-even rounding can never push the
    /// limit above the prevailing ask and produce a cross.
    pub fn round_price_floor(&self, price: Decimal) -> Decimal {
        if self.price_increment > Decimal::ZERO {
            (price / self.price_increment).floor() * self.price_increment
        } else {
            price.round_dp_with_strategy(self.price_precision, rust_decimal::RoundingStrategy::ToZero)
        }
    }

    /// Round `price` UP to the nearest grid step.  Use this for passive
    /// Sell LimitMaker prices so nearest-even rounding can never push the
    /// limit below the prevailing bid.
    pub fn round_price_ceil(&self, price: Decimal) -> Decimal {
        if self.price_increment > Decimal::ZERO {
            (price / self.price_increment).ceil() * self.price_increment
        } else {
            price.round_dp_with_strategy(self.price_precision, rust_decimal::RoundingStrategy::AwayFromZero)
        }
    }

    /// If requested qty is lower than market minimum, calculate minimum quantity for order (required by market) and round it
    pub fn min_qty_for_order(&self, price: Decimal, qty: Decimal) -> Decimal {
        let value = price * qty;
        if value < self.min_qty_value {
            // up value a bit to meet min_qty_value
            let qty = (self.min_qty_value / price) + self.min_provide_size;
            return qty.round_dp_with_strategy(self.qty_precision, rust_decimal::RoundingStrategy::MidpointAwayFromZero)
        }
        qty.round_dp_with_strategy(self.qty_precision, rust_decimal::RoundingStrategy::MidpointAwayFromZero)
    }

    pub fn tick_size(&self) -> Decimal {
        self.price_increment
    }
    pub fn tick_size_f64(&self) -> f64 {
        self.price_increment.to_f64().unwrap_or_default()
    }

    /// Lookup a prebuilt StrategyMarket by (exchange, market_type, name).
    /// name match is case-insensitive (normalized to lowercase).
    pub fn get(exchange: ExchangeName, market_type: MarketType, name: &str) -> Option<Self> {
        let key = (exchange, market_type, name.to_lowercase());
        STRATEGY_MARKETS.get(&key).cloned()
    }

    pub fn get_by_key(key: &MarketKey) -> Option<Self> {
        STRATEGY_MARKETS.get(key).cloned()
    }
}

impl PartialEq for StrategyMarket {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name && self.exchange == other.exchange && self.market_type == other.market_type
        && self.base == other.base && self.quote == other.quote
    }
}

pub trait StrategyMarketKey {
    fn market_key(&self) -> MarketKey;
}

impl StrategyMarketKey for StrategyMarket {
    fn market_key(&self) -> MarketKey {
        (self.exchange, self.market_type, self.name.to_lowercase())
    }
}

pub type MarketKey = (ExchangeName, MarketType, String);

static STRATEGY_MARKETS: Lazy<HashMap<MarketKey, StrategyMarket>> = Lazy::new(|| {
    let mut m = HashMap::new();

    // TODO load from database or config file
    let existing_maarket = vec![
        crate::bnc::strategy_market_btctusd(),
        crate::bnc::strategy_market_btcusdt(),
        crate::bnc::strategy_market_btcfdusd(),
        crate::bnc::strategy_market_btcusdc(),
        crate::bnc::strategy_market_tusdusdt(),
        crate::bnc::strategy_market_fdusdusdt(),
        crate::bnc::strategy_market_fdusdusdc(),
        crate::bnc::strategy_market_solfdusd(),
        crate::bnc::strategy_market_linkfdusd(),
        crate::bnc::strategy_market_solusdc(),
        crate::bnc::strategy_market_solusdt(),
        crate::bnc::strategy_market_solusdc_perp(),
        crate::bnc::strategy_market_solusdt_perp(),
        crate::bnc::strategy_market_btcusdt_perp(),

        crate::mexc::model::strategy_market_mexc_fut_solusdt(),
        crate::mexc::model::strategy_market_mexc_fut_btcusdt(),
        crate::mexc::model::strategy_market_mexc_spot_btcusdt(),
        crate::mexc::model::strategy_market_mexc_spot_solusdt(),
        crate::mexc::model::strategy_market_mexc_spot_solusdc(),

        crate::kucoin::model::strategy_market_kucoin_fut_solusdtm(),
        crate::kucoin::model::strategy_market_kucoin_fut_btcusdtm(),
        crate::kucoin::model::strategy_market_kucoin_solusdt(),

        crate::bitget::model::strategy_market_bitget_spot_solusdt(),
        crate::bitget::model::strategy_market_bitget_spot_btcusdt(),
        crate::bitget::model::strategy_market_bitget_perp_solusdt(),
        crate::bitget::model::strategy_market_bitget_perp_btcusdt(),
    ];

    for market in existing_maarket {
        m.insert(market.market_key(), market);
    }
    m
});

pub fn strategy_markets_list() -> Vec<StrategyMarket> {
    STRATEGY_MARKETS.values().cloned().collect()
}

#[derive(Debug, PartialEq, Clone, Copy, Serialize, Deserialize)]
#[derive(Default)]
pub enum StrategyOrderStatus {
    #[default]
    New,
    Open,
    Closed,
    Canceled,
    Rejected,
    Filled,
    PartialFill,
    Expired,
    Unknown,
}

#[derive(Debug, Copy, Clone, Serialize, Deserialize, PartialEq)]
#[derive(Default)]
pub enum StrategyOrderType {
    #[default]
    Limit,
    LimitMaker,
    Market,
    /// A stop order becomes a market order once the specified stop price is attained or penetrated
    Stop,
    /// A stop limit order becomes a limit order once the specified stop price is attained or penetrated
    StopLimit,
    /// A sell trailing stop order sets the stop price at a fixed amount below the market price with an attached "trailing" amount
    Trail,
    /// A trailing stop limit order is designed to allow an investor to specify a limit on the maximum possible loss, without setting a limit on the maximum possible gain
    TrailLimit,

    TakeProfit,
    TakeProfitLimit,
    Other
}


#[derive(Debug, Copy, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[derive(Default)]
pub enum StrategyTimeInForce {
    /// Fill or kill
    FOK,
    /// Immediate or cancel
    IOC,
    /// Good till cancelled
    #[default]
    GTC,
    /// Good till time
    GTT,
    /// Post only order
    PO,
}


#[derive(Debug, Copy, Clone, Serialize, Deserialize, PartialEq)]
#[derive(Default)]
pub enum StrategySide {
    #[default]
    Buy,
    Sell
}

impl StrategySide {
    pub fn reverse_side(&self) -> Self {
        match self {
            StrategySide::Buy => StrategySide::Sell,
            StrategySide::Sell => StrategySide::Buy,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
// TODO add cached i64 order_id
pub struct OrderId (Arc<str>);
impl OrderId {
    pub fn from_str(order_id: &str) -> Self {
        Self(Arc::from(order_id))
    }
    pub fn from_string(order_id: String) -> Self {
        Self(Arc::from(order_id))
    }
    pub fn from_i64(order_id: i64) -> Self {
        Self(Arc::from(order_id.to_string()))
    }
    pub fn random() -> Self {
        Self(Arc::from(random::<u64>().to_string()))
    }
    pub fn random_nanoid() -> Self {
        let nanoid = generate_client_order_id(None);
        Self(Arc::from(nanoid))
    }
    pub fn is_set(&self) -> bool {
        !self.0.is_empty() && *self.0 != *"0"
    }
    pub fn as_str(&self) -> &str {
        &self.0 // Rust automatically coerces &Arc<String> to &str
    }
}
impl std::ops::Add for OrderId {
    type Output = OrderId;

    fn add(self, other: OrderId) -> OrderId {
        let combined = format!("{}{}", self.0, other.0);
        OrderId(Arc::from(combined))
    }
}
impl num::Zero for OrderId {
    fn zero() -> Self {
        OrderId(Arc::from(String::new()))
    }

    fn is_zero(&self) -> bool {
        self.0.is_empty() || &*self.0 == "0"
    }
}
impl Display for OrderId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", &*self.0)
    }
}
impl ToPrimitive for OrderId {
    fn to_i64(&self) -> Option<i64> {
        (*self.0).parse::<i64>().ok()
    }

    fn to_u64(&self) -> Option<u64> {
        (*self.0).parse::<u64>().ok()
    }
}

pub fn generate_client_order_id(prefix: Option<String>) -> String {
    // Generate a unique client order id
    // UUID is too long for mexc (max 32 chars)
    //let uuid = uuid::Uuid::new_v4();

    let nanoid = nanoid::nanoid!();
    if let Some(prx) = prefix {
        format!("{prx}-{nanoid}")
    }
    else {
        nanoid
    }
}

pub trait StrategyOrder {
    fn market_name(&self) -> &str;
    fn order_id(&self) -> OrderId;
    fn client_order_id(&self) -> Option<&str>;
    fn creation_time(&self) -> Option<DateTime<Utc>>;
    fn trade_time(&self) -> Option<DateTime<Utc>>;
    fn event_time(&self) -> Option<DateTime<Utc>>;
    fn price(&self) -> Decimal;
    fn side(&self) -> StrategySide;
    fn reverse_side(&self) -> StrategySide {
        match self.side() {
            StrategySide::Buy => StrategySide::Sell,
            StrategySide::Sell => StrategySide::Buy,
        }
    }
    fn is_buy(&self) -> bool {
        self.side() == StrategySide::Buy
    }
    fn is_sell(&self) -> bool {
        self.side() == StrategySide::Sell
    }
    fn status(&self) -> StrategyOrderStatus;
    fn size(&self) -> Decimal;
    fn last_filled_size(&self) -> Decimal;
    fn remaining_size(&self) -> Decimal;
    fn cumulative_size(&self) -> Decimal;

    fn set_filled_size(&mut self, filled: Decimal) -> Decimal;
    fn add_filled_size(&mut self, add: Decimal) -> Decimal;

    fn fee(&self) -> Decimal;
    /// Cumuluative executed/real order value
    fn cumulative_amount(&self) -> Decimal;

    /// Initial requested order value
    fn order_value(&self) -> Decimal {
        self.price() * self.size()
    }

    /// Rejected - post_only == true or some other reason
    fn is_rejected(&self) -> bool {
        /* if self.status() == OrderStatus::Closed && self.filled_size() == dec!(0)  {
            return true;
        }
        false */
        self.status() == StrategyOrderStatus::Rejected
    }

    /// Instant Fill (info arrives before Fill event)
    fn is_instant_fill(&self) -> bool {
        /* if self.status() == OrderStatus::Closed && self.filled_size() == self.size()  {
            return true;
        }
        false */
        self.status() == StrategyOrderStatus::Filled
    }

    /// Partially Filled & Cancelled
    fn is_partial_fill_cancelled(&self) -> bool {
        /* let filled_size = self.filled_size();
        if self.status() == OrderStatus::Closed && filled_size <= self.size() && filled_size > dec!(0) && self.remaining_size() == dec!(0) {
            return true;
        }
        false */
        self.status() == StrategyOrderStatus::PartialFill
    }

    fn is_partial_fill(&self) -> bool {
        self.status() == StrategyOrderStatus::PartialFill
    }

    fn is_filled_some(&self) -> bool {
        self.status() == StrategyOrderStatus::PartialFill || self.status() == StrategyOrderStatus::Filled
    }

    fn is_filled(&self) -> bool {
        //self.is_instant_fill() && self.remaining_size() == dec!(0)
        //self.status() == StrategyOrderStatus::Closed
        self.remaining_size() == dec!(0) && self.cumulative_size() > dec!(0)
    }

    fn is_closed(&self) -> bool {
        self.status() == StrategyOrderStatus::Closed
    }
    /// Open - placed or partially filled
    fn is_open(&self) -> bool {
        self.status() == StrategyOrderStatus::New || self.status() == StrategyOrderStatus::PartialFill || self.status() == StrategyOrderStatus::Open
    }
    /// New - just placed
    fn is_new(&self) -> bool {
        self.status() == StrategyOrderStatus::New
    }
    fn is_canceled(&self) -> bool {
        self.status() == StrategyOrderStatus::Canceled
    }
    fn new_fake_filled(market_name: &str, side: StrategySide) -> Self where Self: Sized;
    fn new_empty(market_name: &str, side: StrategySide) -> Self where Self: Sized;
}


#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct MmOrder {
    // TODO replace with StrategyMarket
    pub market_name: String,
    pub order_id: OrderId,     // sometimes it can be -1 or just String
    pub client_order_id: Option<String>,
    pub price: Decimal,
    pub side: StrategySide,
    pub status: StrategyOrderStatus,
    pub size: Decimal,
    pub last_filled_size: Decimal,
    pub remaining_size: Decimal,
    pub cumulative_size: Decimal,
    pub cumulative_amount: Decimal,
    pub fee: Decimal,
    pub order_type: StrategyOrderType,
    pub time_in_force: Option<StrategyTimeInForce>,
    pub creation_time: Option<DateTime<Utc>>,
    pub trade_time: Option<DateTime<Utc>>,
    pub event_time: Option<DateTime<Utc>>,
    /// Perpetual-only flag.  When `true`, the venue must reject a fill that
    /// would *grow* a position in the order side's direction — i.e. the
    /// order can only reduce or close existing inventory.  Used on exit
    /// legs to prevent flipping into the opposite side on Hyperliquid
    /// perps if there's any inventory mismatch with the local model.
    /// Spot venues ignore this flag.
    #[serde(default)]
    pub reduce_only: bool,
}

impl MmOrder {
    pub fn new_from_modify(order_modify: MmOrderModify) -> Self {
        Self {
            market_name: order_modify.market_name,
            order_id: order_modify.order_id,
            price: order_modify.price,
            side: order_modify.order_side,
            status: StrategyOrderStatus::New,
            size: order_modify.size,
            last_filled_size: dec!(0),
            cumulative_size: dec!(0),
            remaining_size: order_modify.size,
            cumulative_amount: dec!(0),
            fee: dec!(0),
            client_order_id: order_modify.client_order_id,
            order_type: order_modify.order_type,
            time_in_force: None, //Some(StrategyTimeInForce::GTC),
            creation_time: Some(Utc::now()),
            trade_time: Some(Utc::now()),
            event_time: None,
            reduce_only: false,
        }
    }
}

pub trait OrderMergeChanges {
    fn merge_changes(&mut self, order: &Self) -> &Self;
}

impl OrderMergeChanges for MmOrder {
    fn merge_changes(&mut self, order: &MmOrder) -> &MmOrder{
        assert_eq!(self.order_id(), order.order_id());
        assert_eq!(self.market_name(), order.market_name());
        assert_eq!(self.side(), order.side());

        self.set_filled_size(order.cumulative_size());
        self
    }
}

impl MmOrder {
    /// Merge a status update from the exchange into the locally-tracked
    /// order without wholesale-replacing it.
    ///
    /// Field policy:
    /// - **Stable** (set at order creation, never overwritten):
    ///   `side`, `size`, `order_type`, `time_in_force`, `reduce_only`,
    ///   `client_order_id`, `market_name`.
    /// - **Always taken from update**: `status`.
    /// - **Take from update only when the update carries a real value**
    ///   (so a partial / synthesized update doesn't clobber existing data
    ///   with defaults / zeros):
    ///   `order_id`            — replace iff update's id is non-empty.
    ///   `price`               — replace iff update's price > 0.
    ///   `last_filled_size`    — replace iff update's value > 0.
    ///   `cumulative_size`     — replace iff update's value > 0.
    ///   `cumulative_amount`   — paired with cumulative_size.
    ///   `remaining_size`      — replace iff cumulative_size is being updated.
    ///   `fee`                 — replace iff update's value > 0.
    ///   `creation_time`       — replace iff existing is None (set-once).
    ///   `trade_time`          — replace iff update is Some.
    ///   `event_time`          — replace iff update is Some.
    ///
    /// This is the right routine for handling potentially-partial
    /// `MmCommand::OrderInfo` events from venues that may not echo every
    /// field on every event (e.g. HL orderUpdates carry an HL Cloid and
    /// minimal fill details; cancel acks may carry only cloid+status).
    pub fn apply_status_update(&mut self, update: &MmOrder) {
        // Status always wins.
        self.status = update.status;

        // order_id: keep ours unless the update has a non-empty one.
        if !update.order_id.0.as_ref().is_empty() {
            self.order_id = update.order_id.clone();
        }

        // Price: 0 sentinel means "field unknown" — keep existing.
        if update.price > rust_decimal_macros::dec!(0) {
            self.price = update.price;
        }

        // Fill accounting: only accept non-zero fill data from the update.
        if update.last_filled_size > rust_decimal_macros::dec!(0) {
            self.last_filled_size = update.last_filled_size;
        }
        // Monotonic: only adopt cumulative_size if it grew.  Out-of-order
        // events (stale orderUpdates after a later fill) must not regress
        // our locally-recorded progress, which would cause downstream
        // delta-of-cumulative inventory accounting to double-count the
        // re-traversal of the same fills.
        if update.cumulative_size > self.cumulative_size {
            self.cumulative_size   = update.cumulative_size;
            self.cumulative_amount = update.cumulative_amount;
            self.remaining_size    = update.remaining_size;
        }
        if update.fee > rust_decimal_macros::dec!(0) {
            self.fee = update.fee;
        }

        // Times: set-once for creation; always-take-latest for trade/event
        // when present.
        if self.creation_time.is_none() && update.creation_time.is_some() {
            self.creation_time = update.creation_time;
        }
        if update.trade_time.is_some() {
            self.trade_time = update.trade_time;
        }
        if update.event_time.is_some() {
            self.event_time = update.event_time;
        }

        // Stable fields (side, size, order_type, time_in_force, reduce_only,
        // client_order_id, market_name) intentionally NOT touched — these
        // are set when the order is constructed and any incoming update
        // that disagrees is either incomplete or for a different order.
    }
}

impl StrategyOrder for MmOrder {

    fn new_fake_filled(market_name: &str, side: StrategySide) -> Self {
        Self {
            market_name: market_name.to_string(),
            order_id: OrderId::from_i64(1),
            price: dec!(1),
            side,
            status: StrategyOrderStatus::Filled,
            size: dec!(1),
            last_filled_size: dec!(1),
            cumulative_size: dec!(1),
            remaining_size: dec!(0),
            cumulative_amount: dec!(0),
            fee: dec!(0),
            client_order_id: None,
            order_type: StrategyOrderType::Limit,
            time_in_force: None, //Some(StrategyTimeInForce::GTC),
            creation_time: Some(Utc::now()),
            trade_time: Some(Utc::now()),
            event_time: None,
            reduce_only: false,
        }
    }

    fn new_empty(market_name: &str, side: StrategySide) -> Self {
        Self {
            market_name: market_name.to_string(),
            order_id: OrderId::from_i64(random()),
            price: dec!(1),
            side,
            status: StrategyOrderStatus::New,
            size: dec!(1),
            last_filled_size: dec!(0),
            cumulative_size: dec!(0),
            remaining_size: dec!(1),
            cumulative_amount: dec!(0),
            fee: dec!(0),
            client_order_id: None,
            order_type: StrategyOrderType::Limit,
            time_in_force: None, //Some(StrategyTimeInForce::GTC),
            creation_time: Some(Utc::now()),
            trade_time: Some(Utc::now()),
            event_time: None,
            reduce_only: false,
        }
    }

    fn market_name(&self) -> &str {
        &self.market_name
    }

    fn order_id(&self) -> OrderId {
        self.order_id.clone()
    }

    fn creation_time(&self) -> Option<DateTime<Utc>> {
        self.creation_time
    }

    fn trade_time(&self) -> Option<DateTime<Utc>> {
        self.trade_time
    }

    fn event_time(&self) -> Option<DateTime<Utc>> {
        self.event_time
    }

    fn price(&self) -> Decimal {
        self.price
    }

    fn side(&self) -> StrategySide {
        self.side
    }

    fn status(&self) -> StrategyOrderStatus {
        self.status
    }

    /// Requested size/quantity
    fn size(&self) -> Decimal {
        self.size
    }

    /// Filled up until now size
    fn cumulative_size(&self) -> Decimal {
        self.cumulative_size
    }

    /// Last partial or full fill
    fn last_filled_size(&self) -> Decimal {
        self.last_filled_size
    }

    fn cumulative_amount(&self) -> Decimal {
        self.cumulative_amount
    }

    fn fee(&self) -> Decimal {
        self.fee
    }

    fn set_filled_size(&mut self, filled: Decimal) -> Decimal {
        self.last_filled_size = filled;
        self.cumulative_size = filled;
        self.remaining_size = self.size - self.cumulative_size;
        self.cumulative_amount = self.cumulative_size * self.price;
        self.last_filled_size
    }

    fn add_filled_size(&mut self, add: Decimal) -> Decimal {
        self.last_filled_size = add;
        self.cumulative_size += add;
        self.remaining_size = self.size - self.cumulative_size;

        self.cumulative_amount = self.cumulative_size * self.price;

        if self.remaining_size.is_zero() {
            self.status = StrategyOrderStatus::Filled
        }
        else {
            self.status = StrategyOrderStatus::PartialFill
        }
        self.last_filled_size
    }

    fn remaining_size(&self) -> Decimal {
        self.remaining_size
    }

    fn client_order_id(&self) -> Option<&str> {
        self.client_order_id.as_deref()
    }
    
    // fn set_remaining_size(&mut self, remaining: Decimal) -> Decimal {
    //     // self.remaining_size = remaining;
    //     // self.remaining_size
    //     todo!("replace with add_filled_size only")
    // }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MmOrderCancel {
    pub market_name: String,
    pub order_id: OrderId,
    pub client_order_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MmOrderCancelReplace {
    pub to_cancel: MmOrderCancel,
    pub new_order: MmOrder,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MmOrderModify {
    pub market_name: String,
    pub order_id: OrderId,
    pub price: Decimal,
    pub size: Decimal,
    pub order_side: StrategySide,
    pub order_type: StrategyOrderType,
    pub client_order_id: Option<String>,
}


pub trait StrategyTrade {

    fn market_name(&self) -> &str;
    fn id(&self) -> String;
    fn order_id(&self) -> Option<OrderId>;
    fn price(&self) -> Decimal;
    fn size(&self) -> Decimal;
    fn side(&self) -> Option<StrategySide>;
    fn fee(&self) -> Decimal;
    fn trade_time(&self) -> DateTime<Utc>;
    fn is_buyer_maker(&self) -> bool;
    fn set_trade_time(&mut self, time: DateTime<Utc>) -> DateTime<Utc>;
}

#[derive(Default, Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum FlowSource {
    #[default]
    Market,
    SelfTrade,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MmTrade {
    pub market_name: Arc<str>,
    pub id: String,
    pub order_id: Option<OrderId>,
    pub price: Decimal,
    pub size: Decimal,
    pub side: Option<StrategySide>,
    pub fee: Decimal,
    pub fee_currency: Option<Arc<str>>,
    pub time: DateTime<Utc>,
    pub is_buyer_maker: bool,
    pub flow_source: FlowSource,
}

impl MmTrade {
    pub fn new(price: Decimal, size: Decimal, time: DateTime<Utc>) -> Self {
        Self {
            market_name: Arc::from(""),
            id: "".to_string(),
            order_id: None,
            price,
            size,
            side: None,
            fee: dec!(0),
            fee_currency: None,
            time,
            is_buyer_maker: false,
            flow_source: FlowSource::Market,
        }
    }
}

impl Default for MmTrade {
    fn default() -> Self {
        Self {
            market_name: Arc::from(""),
            id: "".to_string(),
            order_id: None,
            price: dec!(0),
            size: dec!(0),
            side: None,
            fee: dec!(0),
            fee_currency: None,
            time: Utc::now(),
            is_buyer_maker: false,
            flow_source: FlowSource::Market,
        }
    }
}

impl StrategyTrade for MmTrade {
    fn market_name(&self) -> &str {
        &self.market_name
    }

    fn id(&self) -> String {
        self.id.clone()
    }

    fn order_id(&self) -> Option<OrderId> {
        self.order_id.clone()
    }

    fn price(&self) -> Decimal {
        self.price
    }

    fn size(&self) -> Decimal {
        self.size
    }

    fn side(&self) -> Option<StrategySide> {
        self.side
    }

    fn fee(&self) -> Decimal {
        self.fee
    }

    fn trade_time(&self) -> DateTime<Utc> {
        self.time
    }

    fn set_trade_time(&mut self, time: DateTime<Utc>) -> DateTime<Utc> {
        self.time = time;
        self.time
    }

    fn is_buyer_maker(&self) -> bool {
        self.is_buyer_maker
    }

}


// ── BidsAsks ──────────────────────────────────────────────────────────────────

/// Rolling 2-minute buffer of bid/ask/wmid/mid/microprice time-series for a
/// single market.  Used by the `sniping` terminal UI and any other consumer
/// that wants a lightweight price-history without a full chart library.
#[derive(Clone)]
pub struct BidsAsks {
    pub market:     StrategyMarket,
    pub bids:       Vec<(f64, f64)>,
    pub asks:       Vec<(f64, f64)>,
    pub wmid:       Vec<(f64, f64)>,
    pub mid:        Vec<(f64, f64)>,
    pub microprice: Vec<(f64, f64)>,
}

impl BidsAsks {
    pub fn new(market: StrategyMarket) -> Self {
        Self { market, bids: vec![], asks: vec![], wmid: vec![], mid: vec![], microprice: vec![] }
    }

    pub fn asks(&self)  -> &Vec<(f64, f64)> { &self.asks }
    pub fn bids(&self)  -> &Vec<(f64, f64)> { &self.bids }
    pub fn wmid(&self)  -> &Vec<(f64, f64)> { &self.wmid }
    pub fn mid(&self)   -> &Vec<(f64, f64)> { &self.mid }

    pub fn add(&mut self, bb: &BestBook) {
        use num::ToPrimitive;
        let period = 120_000.0_f64;
        let t  = bb.server_time.timestamp_millis() as f64;
        let bid  = bb.bid_price_f64();
        let ask  = bb.ask_price_f64();
        let mid  = bb.mid_price().to_f64().unwrap_or(0.0);
        let wmid = bb.weighted_mid_price().to_f64().unwrap_or(0.0);
        let mp   = bb.simple_microprice();

        fn push_dedup(v: &mut Vec<(f64, f64)>, t: f64, val: f64) {
            if !v.iter().any(|&(vt, vv)| vt == t && vv == val) { v.push((t, val)); }
        }
        push_dedup(&mut self.bids,       t, bid);
        push_dedup(&mut self.asks,       t, ask);
        push_dedup(&mut self.wmid,       t, wmid);
        push_dedup(&mut self.mid,        t, mid);
        push_dedup(&mut self.microprice, t, mp);

        for v in [&mut self.bids, &mut self.asks, &mut self.wmid,
                  &mut self.mid,  &mut self.microprice] {
            v.retain(|&(vt, _)| t - vt < period);
        }
    }

    pub fn last_bid_price(&self) -> f64 { self.bids.last().map(|&(_, p)| p).unwrap_or(0.0) }
    pub fn last_ask_price(&self) -> f64 { self.asks.last().map(|&(_, p)| p).unwrap_or(0.0) }
    pub fn last_wmid(&self)      -> f64 { self.wmid.last().map(|&(_, p)| p).unwrap_or(0.0) }
    pub fn last_mid(&self)       -> f64 { self.mid.last().map(|&(_, p)| p).unwrap_or(0.0) }

    pub fn min_time(&self) -> f64 {
        self.bids.iter().map(|&(t, _)| t).fold(f64::INFINITY,     f64::min)
    }
    pub fn max_time(&self) -> f64 {
        self.bids.iter().map(|&(t, _)| t).fold(f64::NEG_INFINITY, f64::max)
    }
    pub fn min_price(&self) -> f64 {
        self.bids.iter().chain(&self.asks).map(|&(_, p)| p).fold(f64::INFINITY,     f64::min)
    }
    pub fn max_price(&self) -> f64 {
        self.bids.iter().chain(&self.asks).map(|&(_, p)| p).fold(f64::NEG_INFINITY, f64::max)
    }
}

// ─────────────────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Default)]
pub struct StrategyBracket<TOrder, TTrade>
where
    TOrder: StrategyOrder,
    TTrade: StrategyTrade
{
    pub bid: Option<TOrder>,
    pub ask: Option<TOrder>,
    pub bid_fill: Option<TTrade>,
    pub ask_fill: Option<TTrade>,
}

impl<TOrder, TTrade> StrategyBracket<TOrder, TTrade>
where
    TOrder: StrategyOrder + Clone + OrderMergeChanges + std::fmt::Debug,
    TTrade: StrategyTrade + Clone + std::fmt::Debug
{
    pub fn new() -> Self {
        Self {
            bid: None,
            ask: None,
            bid_fill: None,
            ask_fill: None,
        }
    }
    pub fn is_none(&self) -> bool {
        self.bid.is_none() && self.ask.is_none()
    }
    pub fn is_bid_open(&self) -> bool {
        self.bid.as_ref().is_some_and(|x| x.is_open())
    }
    pub fn is_ask_open(&self) -> bool {
        self.ask.as_ref().is_some_and(|x| x.is_open())
    }

    pub fn is_bid_filled_some(&self) -> bool {
        self.bid.as_ref().is_some_and(|x| x.is_filled_some())
    }

    pub fn is_ask_filled_some(&self) -> bool {
        self.ask.as_ref().is_some_and(|x| x.is_filled_some())
    }

    pub fn bid_ref(&self) -> Option<&TOrder> {
        self.bid.as_ref()
    }
    pub fn bid_mut_ref(&mut self) -> Option<&mut TOrder> {
        self.bid.as_mut()
    }


    pub fn ask_ref(&self) -> Option<&TOrder> {
        self.ask.as_ref()
    }

    pub fn set_bid(&mut self, order: &TOrder) -> Option<&TOrder> {
        if order.side() != StrategySide::Buy {
            error!("Order side must be Buy to update Bid: {:?}", order);
            return None;
        }
        self.bid = Some(order.clone());
        self.bid_ref()
    }
    pub fn set_ask(&mut self, order: &TOrder) -> Option<&TOrder> {
        if order.side() != StrategySide::Sell {
            error!("Order side must be Sell to update Ask: {:?}", order);
            return None;
        }
        self.ask = Some(order.clone());
        self.ask_ref()
    }

    pub fn set_order(&mut self, order: &TOrder) -> Option<&TOrder> {
        match order.side() {
            StrategySide::Buy => self.set_bid(order),
            StrategySide::Sell => self.set_ask(order),
        }
    }

    pub fn set_order_owned(&mut self, order: TOrder) {
        match order.side() {
            StrategySide::Buy => self.bid = Some(order),
            StrategySide::Sell => self.ask = Some(order),
        }
    }

    pub fn merge_bid_changes(&mut self, order: &TOrder) -> Option<&TOrder> {
        if let Some(bid) = self.bid_mut_ref() {
            bid.merge_changes(order);
        }
        self.bid_ref()
    }

    pub fn set_fill(&mut self, trade: &TTrade) -> Option<&TTrade> {
        if self.bid_ref().is_some_and(|x| Some(x.order_id()) == trade.order_id()) {
            self.bid_fill = Some(trade.clone());
            self.bid_fill.as_ref()
        } else if self.ask_ref().is_some_and(|x| Some(x.order_id()) == trade.order_id()) {
            self.ask_fill = Some(trade.clone());
            self.ask_fill.as_ref()
        } else {
            None
        }
    }

    pub fn reset_bid(&mut self) {
        self.bid = None;
        self.bid_fill = None;
    }

    pub fn reset_ask(&mut self) {
        self.ask = None;
        self.ask_fill = None;
    }

    pub fn reset_to_none(&mut self) {
        self.bid = None;
        self.ask = None;
        self.bid_fill = None;
        self.ask_fill = None;
    }

    pub fn open_order(&self) -> Option<&TOrder> {
        if self.bid_ref().is_some_and(|o| o.is_open() || o.is_partial_fill()) {
            return self.bid_ref()
        }
        if self.ask_ref().is_some_and(|o| o.is_open() || o.is_partial_fill()) {
            return self.ask_ref()
        }
        None
    }

    /// Partially filled order is a still open order
    pub fn open_orders(&self) -> Vec<&TOrder> {
        let mut orders = Vec::new();
        if let Some(bid) = self.bid_ref()
            && (bid.is_open() || bid.is_partial_fill()) {
                orders.push(bid);
            }
        if let Some(ask) = self.ask_ref()
            && (ask.is_open() || ask.is_partial_fill()) {
                orders.push(ask);
            }
        orders
    }
}

pub type MmBracket = StrategyBracket<MmOrder, MmTrade>;

#[derive(Debug, Clone, PartialEq)]
pub enum ChangeBracket {
    Both,
    None,
    Bid,
    Ask,
    RejectedBid,
    RejectedAsk,
    WaitForCancelBoth,
    WaitForCancelBid,
    WaitForCancelAsk,
}



/// Trait for exchanges that support blocking [`std::thread`] WebSocket streaming
/// with [`crossbeam_channel`] senders, as opposed to async Tokio-based streaming.
pub trait BlockingExchangeStreams {
    /// Spawn a blocking std thread that connects to the exchange WebSocket,
    /// subscribes to market data, and forwards decoded [`MmCommand`]s over a
    /// crossbeam channel.  Uses [`std::sync::atomic::AtomicBool`] for shutdown
    /// signalling instead of a Tokio watch channel.
    fn start_stream_thread(
        market: &StrategyMarket,
        sender: crossbeam_channel::Sender<MmCommand>,
        shutdown: Arc<std::sync::atomic::AtomicBool>,
    ) -> std::thread::JoinHandle<anyhow::Result<()>>;
}

pub trait ExchangeStreams: Send
{
    /// Create a new instance of the exchange backend
    /// The backend will receive a shutdown signal and a sender to send commands to the main thread
    fn new(shutdown: watch::Receiver<bool>, sender: mpsc::Sender<MmCommand>) -> Self where Self: Sized;

    /// Start user stream connection (credentials are required)
    /// Return JoinHandle to avoid being async trait object
    fn start_user_stream(&self) -> tokio::task::JoinHandle<()>;
    /// One websocket stream receiver for all subscriptions
    /// Return JoinHandle to avoid being async trait object
    fn subscribe_to_spots(&self, market: &[StrategyMarket], include_trade_stream: bool, include_book_depth: bool) -> tokio::task::JoinHandle<anyhow::Result<()>>;

    /// One websocket stream receiver for perpetual markets
    /// Return JoinHandle to avoid being async trait object
    fn subscribe_to_perpetuals(&self, market: &[StrategyMarket], include_trade_stream: bool, include_book_depth: bool) -> tokio::task::JoinHandle<anyhow::Result<()>>;
}

pub trait ExtendBalance: std::fmt::Debug + Send + Sync {
    fn empty() -> Self where Self: Sized;
    //fn balances(&mut self) -> &mut Vec<Balance>;
    fn get_balance(&self, asset: &str) -> Option<Decimal>;
    fn format(&self) -> String;
    fn update_asset(&mut self, asset: &str, new_balance: f64);
    fn update_balance(&mut self, balance: &crate::model::Balance);
    //fn update_balance_owned(&mut self, balance: crate::model::Balance);
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct MmBalance {
    balances: BTreeMap<String, crate::model::Balance>,
}

impl ExtendBalance for MmBalance {
    fn empty() -> Self {
        Self {
            balances: BTreeMap::new(),
        }
    }

    fn get_balance(&self, asset: &str) -> Option<Decimal> {
        self.balances.get(asset).map(|b| b.position)
    }

    fn format(&self) -> String {
        self.balances.values().map(|b| format!("{:?}", b)).collect::<Vec<_>>().join(", ")
    }

    fn update_asset(&mut self, asset: &str, new_balance: f64) {
        let balance_dec = Decimal::from_f64(new_balance).unwrap_or_default();
        if let Some(balance) = self.balances.get_mut(asset) {
            balance.position = balance_dec;
        } else {
            self.balances.insert(asset.to_string(), 
                crate::model::Balance{ name: asset.to_string(), position: balance_dec});
        }
    }

    fn update_balance(&mut self, balance: &crate::model::Balance) {
        self.balances.insert(balance.name.clone(), balance.clone());
    }

    // fn update_balance_owned(&mut self, balance: crate::model::Balance) {
    //     self.balances.insert(balance.name, balance);
    // }

}


pub trait ExchangeDatabase: std::fmt::Debug {
    fn db(&self) -> Arc<DatabaseConnection>;

    fn save_market_info_in_db(&self, market: &StrategyMarket) -> JoinHandle<Option<i32>> {
        let db = self.db();

        let market = market.clone();
        tokio::spawn(async move {
            let mut market_info_db_opt: Option<entity::market_info::Model> =
                market_info::Entity::find()
                    .filter(entity::market_info::Column::Name.eq(market.name_clone()))
                    .one(&*db)
                    .await
                    .ok()?;

            log::info!("market_info_db_opt: {:?}", market_info_db_opt);
            if market_info_db_opt.is_none() {
                let mi = entity::market_info::ActiveModel {
                    id:               sea_orm::ActiveValue::NotSet,
                    exchange:         sea_orm::Set(market.exchange.into()),
                    market_type:      sea_orm::Set(market.market_type.into()),
                    name:             sea_orm::Set(market.name_clone()),
                    base_currency:    sea_orm::Set(market.base.clone()),
                    quote_currency:   sea_orm::Set(market.quote.clone()),
                    price_increment:  sea_orm::Set(market.price_increment),
                    size_increment:   sea_orm::Set(market.min_provide_size),
                    min_provide_size: sea_orm::Set(market.min_provide_size),
                    min_qty_value:    sea_orm::Set(market.min_qty_value),
                    maker_fee:        sea_orm::Set(market.maker_fee),
                    taker_fee:        sea_orm::Set(market.taker_fee),
                    qty_precision:    sea_orm::Set(market.qty_precision as i32),
                    price_precision:  sea_orm::Set(market.price_precision as i32),
                };
                let inserted = mi.insert(&*db).await.ok()?;
                log::info!("inserted: {:?}", inserted);
                market_info_db_opt = Some(inserted);
            }

            market_info_db_opt.as_ref().map(|mi| mi.id)
        })
    }
}

pub trait ExchangeCommunication: std::fmt::Debug + Send + ExchangeDatabase {

    /// Send a new order to the exchange, return the order with updated fields (order_id, status, etc)
    /// Usually it does not update in async context
    fn send_order_request(&self, order: MmOrder) -> Option<MmOrder>;

    /// Send a cancel order request to the exchange, return true if the cancel request was executed successfully
    /// In async context it usually does not wait for the cancel confirmation so
    /// it may return false even if the order was cancelled later
    fn cancel_order(&self, order_cancel: MmOrderCancel) -> bool;
    fn cancel_strategy_order(&self, order: &dyn StrategyOrder) {
         let cancel = MmOrderCancel {
             market_name: order.market_name().to_string(),
             order_id: order.order_id().to_owned(),
             client_order_id: order.client_order_id().map(|s| s.to_owned()),
         };
         self.cancel_order(cancel);
    }

    fn cancel_replace_order(&self, order_modify: MmOrderModify);
    fn is_cancel_replace_atomic(&self) -> bool;
    fn set_is_cancel_replace_atomic(&mut self, _is_atomic: bool) {
        unimplemented!("ExchangeCommunication::set_is_cancel_replace_atomic() is not implemented");
    }

    fn cancel_all_orders(&self, _market: &StrategyMarket) {
        // TODO implement with exchange API if supported, otherwise cancel one by one
        unimplemented!("ExchangeCommunication::cancel_all_orders() is not implemented");
    }

    fn close_all_positions(&self) {
        // default no-op; override on exchanges that support it
    }

    /// This will request a balance update from the exchange and send MmCommand::PositionBalance to the main thread
    /// So do command_receiver.recv() for balance update
    fn request_account_balance_update(&self) -> Vec<Balance>;

    /// Return JoinHandle to avoid being async trait object
    fn get_best_book(&self, market: &StrategyMarket) -> tokio::task::JoinHandle<anyhow::Result<BestBook>>;


    // moved here from FakeHftCommunication for test convenience, move it out?
    fn order_requests(&self) -> Arc<RwLock<Vec<MmOrder>>> {
        todo!("trait ExchangeCommunication order_requests()")
    }
    fn order_cancellations(&self) -> Arc<RwLock<Vec<MmOrderCancel>>> {
        todo!("trait ExchangeCommunication order_cancellations()")
    }

    // TODO should use MmOrderCancelReplace instead of MmOrderModify
    fn cancel_replace_requests(&self) -> Arc<RwLock<Vec<MmOrderModify>>> {
        todo!("trait ExchangeCommunication cancel_replace_requests()")
    }
}


#[cfg(test)]
mod tests {
    use peroxide::traits::float::FloatWithPrecision;

    use super::*;

    /// Directional grid rounding for passive LimitMaker prices: floor must
    /// keep a Buy strictly at-or-below the source price (so it can never
    /// round across into the ask), and ceil must keep a Sell at-or-above.
    /// Regression for production trace 2026-05-25 15:17 where nearest-even
    /// rounding pushed Buy 86.177 → 86.18 — above the snapshot ask 86.178 —
    /// only saved from a "Post only would have immediately matched"
    /// rejection by HL's place latency letting the venue book move.
    #[test]
    fn test_directional_price_rounding() {
        let mut m = StrategyMarket::new_spot("SOL", "USDT", ExchangeName::Mexc);
        m.price_increment = dec!(0.01);

        // Off-grid price between two ticks: floor stays low, ceil stays high.
        assert_eq!(m.round_price_floor(dec!(86.177)), dec!(86.17));
        assert_eq!(m.round_price_ceil (dec!(86.177)), dec!(86.18));

        // Already-on-grid price is a no-op either way.
        assert_eq!(m.round_price_floor(dec!(86.18)), dec!(86.18));
        assert_eq!(m.round_price_ceil (dec!(86.18)), dec!(86.18));

        // Finer tick: 0.001 leaves 86.177 in place either direction.
        m.price_increment = dec!(0.001);
        assert_eq!(m.round_price_floor(dec!(86.177)), dec!(86.177));
        assert_eq!(m.round_price_ceil (dec!(86.177)), dec!(86.177));
    }

    #[test]
    fn test_bracket_order() {
        let mut bracket = MmBracket::new();
        let mut order = MmOrder {
            market_name: "BTC/USD".to_string(),
            order_id: OrderId::from_i64(1),
            price: dec!(100),
            side: StrategySide::Buy,
            status: StrategyOrderStatus::New,
            size: dec!(1),
            last_filled_size: dec!(0),
            remaining_size: dec!(1),
            cumulative_size: dec!(0),
            cumulative_amount: dec!(0),
            fee: dec!(0),
            client_order_id: None,
            order_type: StrategyOrderType::Limit,
            time_in_force: None, // Some(StrategyTimeInForce::GTC),
            creation_time: Some(Utc::now()),
            trade_time: Some(Utc::now()),
            event_time: Some(Utc::now()),
            reduce_only: false,
        };

        bracket.set_bid(&order);
        assert_eq!(bracket.bid_ref().unwrap().order_id(), OrderId::from_i64(1));
        assert_eq!(bracket.bid_ref().unwrap().price(), dec!(100));
        assert_eq!(bracket.bid_ref().unwrap().side(), StrategySide::Buy);
        assert_eq!(bracket.bid_ref().unwrap().status(), StrategyOrderStatus::New);
        assert_eq!(bracket.bid_ref().unwrap().size(), dec!(1));
        assert_eq!(bracket.bid_ref().unwrap().cumulative_size(), dec!(0));
        assert_eq!(bracket.bid_ref().unwrap().remaining_size(), dec!(1));

        //order.set_remaining_size(dec!(0.5));
        order.add_filled_size(dec!(0.5));
        bracket.set_bid(&order);
        assert_eq!(bracket.bid_ref().unwrap().order_id(), OrderId::from_i64(1));
        assert_eq!(bracket.bid_ref().unwrap().price(), dec!(100));
        assert_eq!(bracket.bid_ref().unwrap().side(), StrategySide::Buy);
        assert_eq!(bracket.bid_ref().unwrap().status(), StrategyOrderStatus::PartialFill);
        assert_eq!(bracket.bid_ref().unwrap().size(), dec!(1));
        assert_eq!(bracket.bid_ref().unwrap().cumulative_size(), dec!(0.5));
        assert_eq!(bracket.bid_ref().unwrap().remaining_size(), dec!(0.5));

        //order.set_remaining_size(dec!(0));
        order.add_filled_size(dec!(0.5));
        bracket.set_bid(&order);
        assert_eq!(bracket.bid_ref().unwrap().order_id(), OrderId::from_i64(1));
        assert_eq!(bracket.bid_ref().unwrap().price(), dec!(100));
        assert_eq!(bracket.bid_ref().unwrap().side(), StrategySide::Buy);
        assert_eq!(bracket.bid_ref().unwrap().status(), StrategyOrderStatus::Filled);
        assert_eq!(bracket.bid_ref().unwrap().size(), dec!(1));
        assert_eq!(bracket.bid_ref().unwrap().cumulative_size(), dec!(1));
        assert_eq!(bracket.bid_ref().unwrap().remaining_size(), dec!(0));
    }

    #[test]
    fn test_strategy_order_merge_changes() {
        let mut order = MmOrder {
            market_name: "BTC/USD".to_string(),
            order_id: OrderId::from_i64(1),
            price: dec!(100),
            side: StrategySide::Buy,
            status: StrategyOrderStatus::New,
            size: dec!(1),
            last_filled_size: dec!(0),
            remaining_size: dec!(1),
            cumulative_size: dec!(0),
            cumulative_amount: dec!(0),
            fee: dec!(0),
            client_order_id: None,
            order_type: StrategyOrderType::Limit,
            time_in_force: None, //Some(StrategyTimeInForce::GTC),
            creation_time: Some(Utc::now()),
            trade_time: Some(Utc::now()),
            event_time: Some(Utc::now()),
            reduce_only: false,
        };

        let mut order2 = MmOrder {
            market_name: "BTC/USD".to_string(),
            order_id: OrderId::from_i64(1),
            price: dec!(100),
            side: StrategySide::Buy,
            status: StrategyOrderStatus::New,
            size: dec!(1),
            last_filled_size: dec!(0),
            remaining_size: dec!(1),
            cumulative_size: dec!(0),
            cumulative_amount: dec!(0),
            fee: dec!(0),
            client_order_id: None,
            order_type: StrategyOrderType::Limit,
            time_in_force: None, //Some(StrategyTimeInForce::GTC),
            creation_time: Some(Utc::now()),
            trade_time: Some(Utc::now()),
            event_time: Some(Utc::now()),
            reduce_only: false,
        };

        //order2.set_remaining_size(dec!(0.5));
        order2.add_filled_size(dec!(0.5));

        order.merge_changes(&order2);
        assert_eq!(order.order_id(), OrderId::from_i64(1));
        assert_eq!(order.price(), dec!(100));
        assert_eq!(order.side(), StrategySide::Buy);
        assert_eq!(order.status(), StrategyOrderStatus::New);
        assert_eq!(order.size(), dec!(1));
        assert_eq!(order.cumulative_size(), dec!(0.5));
        assert_eq!(order.remaining_size(), dec!(0.5));

        //order2.set_remaining_size(dec!(0));
        order2.add_filled_size(dec!(0.5));

        order.merge_changes(&order2);
        assert_eq!(order.order_id(), OrderId::from_i64(1));
        assert_eq!(order.price(), dec!(100));
        assert_eq!(order.side(), StrategySide::Buy);
        assert_eq!(order.status(), StrategyOrderStatus::New);
        assert_eq!(order.size(), dec!(1));
        assert_eq!(order.cumulative_size(), dec!(1));
        assert_eq!(order.remaining_size(), dec!(0));
    }

    #[test]
    fn test_strategy_order_is_filled() {
        let mut order = MmOrder {
            market_name: "BTC/USD".to_string(),
            order_id: OrderId::from_i64(1),
            price: dec!(100),
            side: StrategySide::Buy,
            status: StrategyOrderStatus::New,
            size: dec!(1),
            last_filled_size: dec!(0),
            remaining_size: dec!(1),
            cumulative_size: dec!(0),
            cumulative_amount: dec!(0),
            fee: dec!(0),
            client_order_id: None,
            order_type: StrategyOrderType::Limit,
            time_in_force: None, //Some(StrategyTimeInForce::GTC),
            creation_time: Some(Utc::now()),
            trade_time: Some(Utc::now()),
            event_time: Some(Utc::now()),
            reduce_only: false,
        };

        assert!(!order.is_filled());
        assert!(order.is_new());
        assert_eq!(order.order_value(), order.price() * order.size());
        assert_eq!(order.size(), dec!(1.0));
        assert_eq!(order.last_filled_size(), dec!(0.0));
        assert_eq!(order.cumulative_size(), dec!(0.0));
        assert_eq!(order.cumulative_amount(), dec!(0.0));
        assert_eq!(order.remaining_size(), dec!(1.0));

        order.add_filled_size(dec!(0.4));
        assert!(!order.is_filled());
        assert!(order.is_partial_fill());
        assert_eq!(order.size(), dec!(1.0));
        assert_eq!(order.last_filled_size(), dec!(0.4));
        assert_eq!(order.cumulative_size(), dec!(0.4));
        assert_eq!(order.cumulative_amount(), dec!(0.4) * order.price());
        assert_eq!(order.remaining_size(), dec!(0.6));

        order.add_filled_size(dec!(0.2));
        assert!(!order.is_filled());
        assert!(order.is_partial_fill());
        assert_eq!(order.size(), dec!(1.0));
        assert_eq!(order.last_filled_size(), dec!(0.2));
        assert_eq!(order.cumulative_size(), dec!(0.6));
        assert_eq!(order.cumulative_amount(), dec!(0.6) * order.price());
        assert_eq!(order.remaining_size(), dec!(0.4));

        order.add_filled_size(dec!(0.4));
        assert!(order.is_filled());
        assert_eq!(order.size(), dec!(1.0));
        assert_eq!(order.last_filled_size(), dec!(0.4));
        assert_eq!(order.cumulative_size(), dec!(1.0));
        assert_eq!(order.cumulative_amount(), dec!(1.0) * order.price());
        assert_eq!(order.order_value(), order.cumulative_amount());
        assert_eq!(order.remaining_size(), dec!(0.0));

    }

    #[test]
    fn test_mid_price() {
        let mut order_book = LimitOrderBook::new_spot();
        assert_eq!(order_book.mid_price(), dec!(0));

        order_book.bids[0] = (dec!(100), dec!(1));
        order_book.asks[0] = (dec!(200), dec!(1));
        assert_eq!(order_book.mid_price(), dec!(150));

        order_book.bids[1] = (dec!(100), dec!(1));
        order_book.asks[1] = (dec!(200), dec!(1));
        assert_eq!(order_book.mid_price(), dec!(150));
    }

    #[test]
    fn test_min_qty_for_order() {

        let price = dec!(99222.75);
        let mut market = StrategyMarket::new_spot("BTC", "FDUSD", ExchangeName::Binance);
        market.min_qty_value = dec!(5);
        let min = market.min_qty_for_order(price, dec!(5e-5));

        assert!(min * price > market.min_qty_value, "min: {} min * price: {}", min, min * price);

        let bid = PriceSize { price: dec!(99216), size: dec!(0.0000453449278978929910961926) };
        let ask = PriceSize { price: dec!(99222.75), size: dec!(0.000053637531896603882290233) };

        let min_bid = market.min_qty_for_order(bid.price, bid.size);
        let min_ask = market.min_qty_for_order(ask.price, ask.size);

        assert!(min_bid * bid.price > market.min_qty_value, "min_bid: {} min_bid * price: {}", min_bid, min_bid * bid.price);
        assert!(min_ask * ask.price > market.min_qty_value, "min_ask: {} min_ask * price: {}", min_ask, min_ask * ask.price);
    }

    #[test]
    fn test_best_book_proximity_score() {

        let mut best_book = BestBook::new_spot(ExchangeName::Mexc, "SOLUSDT");
        best_book.set_ask_f64(154.34, 3.45);
        best_book.set_bid_f64(154.33, 1.45);

        assert_eq!(best_book.mid_price(), dec!(154.335));
        assert_eq!(best_book.weighted_mid_price().round_dp(4), dec!(154.3330));
        assert_eq!(best_book.wmid_proximity_score().round_with_precision(4), -0.4082);


        // high bid volume wmid price is ask after rouding and proximity score is close to 1.0
        best_book.set_bid_quantity(dec!(1000));
        assert_eq!(best_book.mid_price(), dec!(154.335));
        assert_eq!(best_book.weighted_mid_price().round_dp(4), dec!(154.34));
        assert_eq!(best_book.wmid_proximity_score().round_with_precision(4), 0.9931);

        // higher ask quantity so wmid price is close to bid and proximity score is close to -1.0
        best_book.set_bid_quantity(dec!(1.45));
        best_book.set_ask_quantity(dec!(1000));
        assert_eq!(best_book.mid_price(), dec!(154.335));
        assert_eq!(best_book.weighted_mid_price().round_dp(4), dec!(154.33));
        assert_eq!(best_book.wmid_proximity_score().round_with_precision(4), -0.9971);

    }
}

pub struct DriftSignal {
    trades: VecDeque<StrategySide>,
    window: usize,
}

impl DriftSignal {
    pub fn new(window: usize) -> Self {
        Self {
            trades: VecDeque::with_capacity(window),
            window,
        }
    }

    pub fn update(&mut self, trade: StrategySide) {
        if self.trades.len() == self.window {
            self.trades.pop_front();
        }
        self.trades.push_back(trade);
    }

    pub fn value(&self) -> f64 {
        let mut score = 0.0;

        for side in self.trades.iter() {
            match side  {
                StrategySide::Buy => score += 1.0,
                StrategySide::Sell => score -= 1.0,
            }
        }

        // normalize to [-1, 1]
        (score / self.window as f64).clamp(-1.0, 1.0)
    }
}


pub struct ToxicityDetector {
    recent_trades: VecDeque<StrategySide>,
    last_fill_time: Option<DateTime<Utc>>,
}

impl Default for ToxicityDetector {
    fn default() -> Self {
        Self::new()
    }
}

impl ToxicityDetector {
    pub fn new() -> Self {
        Self {
            recent_trades: VecDeque::with_capacity(10),
            last_fill_time: None,
        }
    }

    pub fn update(&mut self, side: StrategySide, trade_time: DateTime<Utc>) {
        if self.recent_trades.len() == 10 {
            self.recent_trades.pop_front();
        }
        self.recent_trades.push_back(side);
        self.last_fill_time = Some(trade_time);
    }

    pub fn is_toxic(&self, mid_now: f64, mid_prev: f64) -> bool {
        // 1) velocity filter
        let velocity = (mid_now - mid_prev).abs();
        if velocity > 0.05 {
            return true;
        }

        // 2) trade imbalance
        let imbalance: i32 = self.recent_trades.iter().map(|side| {
            match side {
                StrategySide::Buy => 1,
                StrategySide::Sell => -1,
            }
        }).sum();

        if imbalance.abs() >= 5 {
            return true;
        }

        // 3) fill clustering
        if let Some(last) = self.last_fill_time {
            let duration = Utc::now() - last;
            if let Ok(dur) = duration.to_std() && dur < Duration::from_millis(200) {
                return true;
            }
        }

        false
    }
}

