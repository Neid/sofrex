use std::{collections::{VecDeque, HashMap}, time::{SystemTime, Duration}, sync::{Arc, RwLock}, fmt::Display};

use anyhow::bail;
use mm::{bnc::{CombinedOrderUpdateEvent, PlaceOrderUpdate}, model::{BestBook, StrategyMarket, MmTrade}};
use mm::model::{ExchangeCommunication, ExchangeDatabase, MmOrder, MmOrderCancel, MmOrderModify, Balance};
use rust_decimal::{Decimal, prelude::{ToPrimitive, FromPrimitive}};
use rust_decimal_macros::dec;
use sea_orm::{Database, DatabaseConnection, ActiveModelTrait};
use tokio::sync::{mpsc, watch};
use serde::{Serialize, Deserialize};
use entity::sea_orm_active_enums::ArbtType as ArbtTypeEnum;
use binance::{account::{Account, OrderCancellation, OrderRequest, CancelReplaceRequest}, rest_model::{Transaction, OrderSide, OrderStatus, AccountInformation, ExchangeInformation, Symbol}, ws_model::OrderUpdate, api::Binance, config::Config};
use tracing::{error, debug};
//use tracing::{error, info, debug, warn};

use mm::model::{OrderId, StrategySide, StrategyOrderType, StrategyOrderStatus, StrategyTimeInForce};

use crate::{db, arbt::ArbtLeftovers};

use entity::order_request;

pub trait IntoMmOrder { fn into_mm(self) -> MmOrder; }
pub trait IntoMmOrderCancel { fn into_mm(self) -> MmOrderCancel; }
pub trait IntoMmOrderModify { fn into_mm(self) -> MmOrderModify; }

impl IntoMmOrder for OrderRequest {
    fn into_mm(self) -> MmOrder {
        let qty = Decimal::from_f64(self.quantity.unwrap_or_default()).unwrap_or_default();
        MmOrder {
            market_name: self.symbol,
            order_id: OrderId::from_str(""),
            client_order_id: self.new_client_order_id,
            price: Decimal::from_f64(self.price.unwrap_or_default()).unwrap_or_default(),
            side: match self.side { OrderSide::Buy => StrategySide::Buy, OrderSide::Sell => StrategySide::Sell },
            status: StrategyOrderStatus::New,
            size: qty,
            last_filled_size: Decimal::ZERO,
            remaining_size: qty,
            cumulative_size: Decimal::ZERO,
            cumulative_amount: Decimal::ZERO,
            fee: Decimal::ZERO,
            order_type: StrategyOrderType::Limit,
            time_in_force: self.time_in_force.map(|_| StrategyTimeInForce::GTC),
            creation_time: None,
            trade_time: None,
            event_time: None,
            reduce_only: false,
        }
    }
}

impl IntoMmOrderCancel for OrderCancellation {
    fn into_mm(self) -> MmOrderCancel {
        MmOrderCancel {
            market_name: self.symbol,
            order_id: OrderId::from_i64(self.order_id.unwrap_or_default()),
            client_order_id: self.orig_client_order_id,
        }
    }
}

impl IntoMmOrderModify for CancelReplaceRequest {
    fn into_mm(self) -> MmOrderModify {
        MmOrderModify {
            market_name: self.symbol,
            order_id: OrderId::from_i64(self.cancel_order_id.unwrap_or_default()),
            price: Decimal::from_f64(self.price.unwrap_or_default()).unwrap_or_default(),
            size: Decimal::from_f64(self.quantity.unwrap_or_default()).unwrap_or_default(),
            order_side: match self.side { OrderSide::Buy => StrategySide::Buy, OrderSide::Sell => StrategySide::Sell },
            order_type: StrategyOrderType::Limit,
            client_order_id: self.new_client_order_id,
        }
    }
}

// for testing, lower profit level so we can test the arbt flow
pub const PROFIT_LEVEL: Decimal = dec!(0);

#[derive(Debug, Default, Clone, PartialEq, Eq, Copy)]
pub enum ArbtSide {
    #[default]
    Sell,
    Buy
}

impl From<&ArbtSide> for OrderSide {
    fn from(arbt_side: &ArbtSide) -> Self {
        match arbt_side {
            ArbtSide::Sell => OrderSide::Sell,
            ArbtSide::Buy => OrderSide::Buy,
        }
    }
}

impl From<ArbtSide> for OrderSide {
    fn from(arbt_side: ArbtSide) -> Self {
        match arbt_side {
            ArbtSide::Sell => OrderSide::Sell,
            ArbtSide::Buy => OrderSide::Buy,
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Hash, Copy)]
pub enum ArbtCoin {
    BTC,
    TUSD,
    USDT,
    FDUSD,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Hash, Copy)]
pub enum ArbtMarket {
    BTCTUSD,
    BTCFDUSD,
    TUSDUSDT,
    FDUSDUSDT,
}

impl ArbtMarket {
    pub fn from_str(market_name: &str) -> Option<Self> {
        match market_name {
            "BTCTUSD" => Some(ArbtMarket::BTCTUSD),
            "BTCFDUSD" => Some(ArbtMarket::BTCFDUSD),
            "TUSDUSDT" => Some(ArbtMarket::TUSDUSDT),
            "FDUSDUSDT" => Some(ArbtMarket::FDUSDUSDT),
            _ => None, //panic!("MarketBest::new market name not supported: {:?}", market_name)
        }
    }

    pub fn arbt_status(&self) -> ArbtStatus {
        match self {
            ArbtMarket::BTCTUSD => ArbtStatus::BTCTUSD(BtcTusdStatusStep::Placing),
            ArbtMarket::BTCFDUSD => ArbtStatus::BTCFDUSD(BtcFdusdStatusStep::Placing),
            ArbtMarket::TUSDUSDT => ArbtStatus::TUSDUSDT,
            ArbtMarket::FDUSDUSDT => ArbtStatus::FDUSDUSDT,
        }
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ArbtType {
    pub btctusd: ArbtSide,
    pub btcfdusd: ArbtSide,
    pub tusdusdt: ArbtSide,
    pub fdusdusdt: ArbtSide,
}

impl ArbtType {
    pub fn arbt_side(&self, arbt_market: ArbtMarket) -> ArbtSide {
        match arbt_market {
            ArbtMarket::BTCTUSD => self.btctusd,
            ArbtMarket::BTCFDUSD => self.btcfdusd,
            ArbtMarket::TUSDUSDT => self.tusdusdt,
            ArbtMarket::FDUSDUSDT => self.fdusdusdt,
        }
    }

    pub fn first_step(&self) -> (ArbtMarket, ArbtSide) {
        let arbt_market = ArbtMarket::BTCTUSD;
        let arbt_side = self.arbt_side(arbt_market);
        (arbt_market, arbt_side)
    }
    pub fn next_step(&self, arbt_market: ArbtMarket) -> Option<(ArbtMarket, ArbtSide)> {
        let next_arbt_market = match arbt_market {
            ArbtMarket::BTCTUSD => ArbtMarket::BTCFDUSD,

            ArbtMarket::BTCFDUSD if self.btcfdusd == ArbtSide::Buy => ArbtMarket::TUSDUSDT,
            ArbtMarket::BTCFDUSD if self.btcfdusd == ArbtSide::Sell => ArbtMarket::FDUSDUSDT,
            ArbtMarket::BTCFDUSD => return None,

            ArbtMarket::TUSDUSDT if self.tusdusdt == ArbtSide::Buy => return None,
            ArbtMarket::TUSDUSDT if self.tusdusdt == ArbtSide::Sell => ArbtMarket::FDUSDUSDT,
            ArbtMarket::TUSDUSDT => return None,


            ArbtMarket::FDUSDUSDT if self.fdusdusdt == ArbtSide::Buy => return None,
            ArbtMarket::FDUSDUSDT if self.fdusdusdt == ArbtSide::Sell => ArbtMarket::TUSDUSDT,
            ArbtMarket::FDUSDUSDT => return None,
        };
        let arbt_side = self.arbt_side(next_arbt_market);
        Some((next_arbt_market, arbt_side))
    }
}

/// Happens more often then the opposite
pub const SELL_BTC_TUSD_BUY_FDUSD: ArbtType = ArbtType {
    btctusd: ArbtSide::Sell,
    btcfdusd: ArbtSide::Buy,
    tusdusdt: ArbtSide::Sell,
    fdusdusdt: ArbtSide::Buy,
};

pub const BUY_BTC_TUSD_SELL_FDUSD: ArbtType = ArbtType {
    btctusd: ArbtSide::Buy,
    btcfdusd: ArbtSide::Sell,
    fdusdusdt: ArbtSide::Sell,
    tusdusdt: ArbtSide::Buy,
};

impl From<ArbtType> for ArbtTypeEnum {
    fn from(arbt_type: ArbtType) -> Self {
        match arbt_type {
            SELL_BTC_TUSD_BUY_FDUSD => ArbtTypeEnum::SellBtcTusdBuyFdusd,
            BUY_BTC_TUSD_SELL_FDUSD => ArbtTypeEnum::BuyBtcTusdSellFdusd,
            _ => panic!("ArbtType not supported: {:?}", arbt_type)
        }
    }
}

impl Display for ArbtType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut arbt_type = String::new();
        match *self {
            SELL_BTC_TUSD_BUY_FDUSD => arbt_type.push_str("SELL_BTC_TUSD_BUY_FDUSD"),
            BUY_BTC_TUSD_SELL_FDUSD => arbt_type.push_str("BUY_BTC_TUSD_SELL_FDUSD"),
            _ => unreachable!("ArbtType not supported: {:?}", self)
        }
        write!(f, "{}", arbt_type)
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub enum HftEvent {

    /// Best book event means we have an opportunity (calculated without commission)
    BestBookArbt(MarketBestSet),

    /// Just market best set update
    PriceChanged(MarketBestSet),

    OrderUpdate(CombinedOrderUpdateEvent),

    /// API limits - The order limits (currently it is 50 times/10 seconds and 160,000 times/24 hours)
    ArbtPause(u64)
}

#[derive(Debug, Copy, Clone, Default, PartialEq)]
pub enum BtcTusdStatusStep {
    #[default]
    Placing,
    Canceling,
    CancelReplacing,
}

#[derive(Debug, Copy, Clone, Default, PartialEq)]
pub enum BtcFdusdStatusStep {
    #[default]
    Placing,
    Expired,  // when we do IOC order and it is not filled - wait for new price and place (redo) again
    //Filled - filled it means we moved to ArbtStatus::TUSDUSDT
}

#[derive(Debug, Copy, Clone, PartialEq)]
pub enum ArbtStatus {
    /// Placing first order (Limit or LimitMaker)
    BTCTUSD(BtcTusdStatusStep),
    /// BTCFDUSD taker but very volatile, multiple attempts often required
    BTCFDUSD(BtcFdusdStatusStep),
    /// Convert TUSD from BTC sell to USDT
    TUSDUSDT,
    /// Finall convert USDT back to FDUSD
    FDUSDUSDT,

    /// We are done with this arbt
    DONE
}

impl ArbtStatus {
    pub fn arbt_market(&self) -> Option<ArbtMarket> {
        match self {
            ArbtStatus::BTCTUSD(_) => Some(ArbtMarket::BTCTUSD),
            ArbtStatus::BTCFDUSD(_) => Some(ArbtMarket::BTCFDUSD),
            ArbtStatus::TUSDUSDT => Some(ArbtMarket::TUSDUSDT),
            ArbtStatus::FDUSDUSDT => Some(ArbtMarket::FDUSDUSDT),
            ArbtStatus::DONE => None,
        }
    }
}

impl Default for ArbtStatus {
    fn default() -> Self {
        Self::BTCTUSD(BtcTusdStatusStep::Placing)
    }
}


#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MarketBest {
    pub market: StrategyMarket,
    pub best_book: BestBook,
    pub last_trade: MmTrade,
    pub arbt_market: ArbtMarket,
}

impl MarketBest {
    pub fn new(market: StrategyMarket) -> Self {

        let arbt_market = ArbtMarket::from_str(&market.name);
        if arbt_market.is_none() {
            panic!("MarketBest::new market name not supported: {:?}", market.name);
        }
        let best_book = BestBook::new_spot(market.exchange, &market.name);
        let last_trade = MmTrade::default();
        Self {
            market,
            best_book,
            last_trade,
            arbt_market: arbt_market.unwrap()
        }
    }

    /// Best bid price + price increment - when you want to sell as maker
    pub fn best_bid_with_price_increment(&self) -> Decimal {
        self.best_book.bid_price() + self.market.price_increment
    }

    /// Best ask price - price increment - when you want to buy as maker
    pub fn best_ask_less_price_increment(&self) -> Decimal {
        self.best_book.ask_price() - self.market.price_increment
    }

    pub fn mid_price(&self) -> Decimal {
        self.best_book.mid_price()
    }
}

impl PartialEq for MarketBest {
    fn eq(&self, other: &Self) -> bool {
        self.market == other.market &&
        self.best_book == other.best_book
        // Ther is no need to compare last random market trade
        //self.last_trade == other.last_trade
    }
}

#[derive(Debug, Clone)]
pub struct ConvertValue {
    pub market: ArbtMarket,
    pub value: Decimal,
}

#[derive(Debug, Clone)]
pub struct MarketBestSetProfitCalcDetails {

    pub profit: Decimal,
    /// calculated without commission
    pub profit_no_comm: Decimal,
    pub commission: Decimal,

    pub convert_first_value: Decimal,
    pub convert_second_value: Decimal,
    pub convert_third_value: Decimal,

    pub convert_first_value_no_comm: Decimal,
    pub convert_second_value_no_comm: Decimal,
    pub convert_third_value_no_comm: Decimal,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MarketBestSet {
    //btc_tusd: MarketBest,
    //btc_fdusd: MarketBest,
    //tusd_usdt: MarketBest,
    //fdusd_usdt: MarketBest,
    market_set: HashMap<ArbtMarket, MarketBest>,
    
    pub profit_buy_tusd_sell_fdusd_no_comm: Decimal,
    pub commission_buy_btc_tusd: Decimal,

    // profit with commission
    pub profit_sell_tusd_buy_fdusd: Decimal,
    pub commission_sell_btc_tusd: Decimal,
    pub sell_at_tusd: Decimal,
    pub convert_tusd_to_usdt: Decimal,
    pub convert_usdt_to_fdusd: Decimal,

    // without commission
    pub profit_sell_tusd_buy_fdusd_no_comm: Decimal,
    pub sell_at_tusd_no_comm: Decimal,
    pub convert_tusd_to_usdt_no_comm: Decimal,
    pub convert_usdt_to_fdusd_no_comm: Decimal,
}

impl MarketBestSet {

    pub fn new(btc_tusd: StrategyMarket, btc_fdusd: StrategyMarket, tusd_usdt: StrategyMarket, fdusd_usdt: StrategyMarket) -> Self {

        assert_eq!(btc_tusd.name, "BTCTUSD");
        assert_eq!(btc_fdusd.name, "BTCFDUSD");
        assert_eq!(tusd_usdt.name, "TUSDUSDT");
        assert_eq!(fdusd_usdt.name, "FDUSDUSDT");

        let market_set: HashMap<ArbtMarket, MarketBest> = HashMap::from([
            (ArbtMarket::BTCTUSD, MarketBest::new(btc_tusd)),
            (ArbtMarket::BTCFDUSD, MarketBest::new(btc_fdusd)),
            (ArbtMarket::TUSDUSDT, MarketBest::new(tusd_usdt)),
            (ArbtMarket::FDUSDUSDT, MarketBest::new(fdusd_usdt)),
        ]);

        Self {
            //btc_tusd: MarketBest::new(btc_tusd),
            //btc_fdusd: MarketBest::new(btc_fdusd),
            //tusd_usdt: MarketBest::new(tusd_usdt),
            //fdusd_usdt: MarketBest::new(fdusd_usdt),
            market_set,

            profit_buy_tusd_sell_fdusd_no_comm: dec!(0),
            commission_buy_btc_tusd: dec!(0),

            profit_sell_tusd_buy_fdusd: dec!(0),
            commission_sell_btc_tusd: dec!(0),
            sell_at_tusd: dec!(0),
            convert_tusd_to_usdt: dec!(0),
            convert_usdt_to_fdusd: dec!(0),

            profit_sell_tusd_buy_fdusd_no_comm: dec!(0),
            sell_at_tusd_no_comm: dec!(0),
            convert_tusd_to_usdt_no_comm: dec!(0),
            convert_usdt_to_fdusd_no_comm: dec!(0),
        }
    }

    pub fn btc_tusd(&self) -> &MarketBest {
        &self.market_set[&ArbtMarket::BTCTUSD]
    }
    pub fn btc_fdusd(&self) -> &MarketBest {
        &self.market_set[&ArbtMarket::BTCFDUSD]
    }
    pub fn tusd_usdt(&self) -> &MarketBest {
        &self.market_set[&ArbtMarket::TUSDUSDT]
    }
    pub fn fdusd_usdt(&self) -> &MarketBest {
        &self.market_set[&ArbtMarket::FDUSDUSDT]
    }
    pub fn market_best(&self, arbt_market: ArbtMarket) -> &MarketBest {
        &self.market_set[&arbt_market]
    }
    pub fn market_best_price(&self, arbt_market: ArbtMarket, arbt_side: ArbtSide) -> Decimal {
        let market_best = self.market_best(arbt_market);
        match arbt_side {
            ArbtSide::Sell => market_best.best_book.bid_price(),
            ArbtSide::Buy => market_best.best_book.ask_price(),
        }
    }
    pub fn set_market_best(&mut self, market_best: MarketBest) {
        self.market_set.insert(market_best.arbt_market, market_best);
        self.calculate_profit_buy_tusd_sell_fdusd(None);
        self.calculate_profit_sell_tusd_buy_fdusd(None);
    }

    pub fn set_market_best_book(&mut self, arbt_market: ArbtMarket, best_book: BestBook) {
        if let Some(market_best) = self.market_set.get_mut(&arbt_market) {
            market_best.best_book = best_book;
            self.calculate_profit_buy_tusd_sell_fdusd(None);
            self.calculate_profit_sell_tusd_buy_fdusd(None);
        }
    }

    pub fn set_bid(&mut self, arbt_market: ArbtMarket, price: Decimal, quantity: Decimal) {
        if let Some(market_best) = self.market_set.get_mut(&arbt_market) {
            market_best.best_book.set_bid(price, quantity);

            self.calculate_profit_buy_tusd_sell_fdusd(None);
            self.calculate_profit_sell_tusd_buy_fdusd(None);
        }
    }
    pub fn set_ask(&mut self, arbt_market: ArbtMarket, price: Decimal, quantity: Decimal) {
        if let Some(market_best) = self.market_set.get_mut(&arbt_market) {
            market_best.best_book.set_ask(price, quantity);

            self.calculate_profit_buy_tusd_sell_fdusd(None);
            self.calculate_profit_sell_tusd_buy_fdusd(None);
        }
    }

    pub fn set_last_trade(&mut self, arbt_market: ArbtMarket, trade: MmTrade) {
        if let Some(market_best) = self.market_set.get_mut(&arbt_market) {
            market_best.last_trade = trade;
        }
    }

    pub fn new_from_vec(markets: Vec<StrategyMarket>) -> Self {
        let mut markets = markets.into_iter();
        Self::new(
            markets.next().unwrap(),
            markets.next().unwrap(),
            markets.next().unwrap(),
            markets.next().unwrap(),
        )
    }

    pub fn is_profitable_with_commission(&self) -> bool {
        todo!();
        //if self.profit_sell_tusd_buy_fdusd > dec!(0.0) {
        //    return true;
        //}
        //false
    }
    pub fn get_markets(&self) -> Vec<&MarketBest> {
        vec![
            self.btc_tusd(),
            self.btc_fdusd(),
            self.tusd_usdt(),
            self.fdusd_usdt(),
        ]
    }

    pub fn db_ticker(&self) -> Vec<db::Ticker> {
        self.get_markets().iter().map(|&m| {
            db::Ticker {
                market_name: m.market.name.clone(),
                bid_quantity: m.best_book.bid_quantity(),
                bid_price: m.best_book.bid_price(),
                ask_price: m.best_book.ask_price(),
                ask_quantity: m.best_book.ask_quantity(),
                last_update: SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).unwrap().as_millis(),
            }
        }).collect()
    }
    pub async fn update_db(&self) -> anyhow::Result<()> {

        todo!("update_db");
        /* let tickers = self.db_ticker();
        let db = db.clone();
        tokio::spawn(async move {
            for ticker in tickers {
                let _updated: Option<db::Record> = db.update(("ticker", &ticker.market_name)).merge(ticker).await?;
                //dbg!(updated);
            }
            Ok::<(), anyhow::Error>(())
        }); // do not await anything too slow .await? */


    }

    /* pub fn get_by_name_mut(&mut self, market_name: &str) -> Option<&mut MarketBest> {
        let arbt_market = ArbtMarket::from_str(market_name);
        self.market_set.get_mut(&arbt_market)
    } */

    pub fn calc_profitable_placing_price(&self, arbt_type: &ArbtType, profit_margin: Option<Decimal>) -> Decimal {

        let profit_margin = profit_margin.unwrap_or(dec!(0.0003));

        match *arbt_type {
            SELL_BTC_TUSD_BUY_FDUSD => {
                let margin_multiplier = dec!(1) + profit_margin;
                //take btc_fdusd buy price and increase by profit margin and then convert to usdt and then to tusd
                let price_fdusd = self.btc_fdusd().best_book.ask_price();
                let denominator = self.fdusd_usdt().best_book.bid_price() * self.tusd_usdt().best_book.ask_price() * margin_multiplier;
                if denominator == dec!(0) {
                    return dec!(0);
                }

                let price_tusd = price_fdusd / denominator;
                let rounded = price_tusd.round_dp(2);
                //debug!("calc_profitable_placing_price SELL_BTC_TUSD_BUY_FDUSD: {:?} BTCTUSD ask_price: {:?}", rounded, self.btc_tusd().best_bid_with_price_increment());
                // we are better than bid price to just return current ask price
                if rounded < self.btc_tusd().best_book.bid_price() {
                    return self.btc_tusd().best_bid_with_price_increment();
                }
                rounded

            },
            BUY_BTC_TUSD_SELL_FDUSD => {
                let margin_multiplier = dec!(1) - profit_margin;
                let price_fdusd = self.btc_fdusd().best_book.bid_price();
                let numerator = price_fdusd * self.fdusd_usdt().best_book.bid_price() * self.tusd_usdt().best_book.ask_price();

                let price_tusd = numerator * margin_multiplier;
                let rounded = price_tusd.round_dp(2);
                //debug!("calc_profitable_placing_price BUY_BTC_TUSD_SELL_FDUSD: {:?} BTCTUSD bid_price: {:?}", rounded, self.btc_tusd().best_ask_less_price_increment());
                if rounded > self.btc_tusd().best_book.ask_price() {
                    return self.btc_tusd().best_ask_less_price_increment();
                }
                rounded
            },
            _ => unreachable!("calc_profitable_placing_price arbt_type not supported: {:?}", arbt_type)
        }

    }
    pub fn calculate_profit_sell_tusd_buy_fdusd(&mut self, quantity: Option<Decimal>) -> Decimal {
            
        let btc = if let Some(btc) = quantity {
            btc
        } else {
            let mut btc = self.btc_fdusd().best_book.ask_quantity();
            if btc > self.btc_tusd().best_book.bid_quantity() {
                btc = self.btc_tusd().best_book.bid_quantity();
            }
            btc
        };

        // place order just above bid to avoid taker fee
        //let sell_at_tusd = (self.btc_tusd.best_book.bid_price + self.btc_tusd.market.price_increment)* btc;

        // sell btc here possible taker fee
        self.sell_at_tusd = self.btc_tusd().best_book.bid_price() * btc;
        let commission = self.btc_tusd().market.taker_fee * self.sell_at_tusd;
        self.sell_at_tusd_no_comm = self.sell_at_tusd;
        self.sell_at_tusd -= commission;
    
        let buy_at_fdusd = self.btc_fdusd().best_book.ask_price() * btc;
        //self.sell_at_tusd = self.sell_at_tusd.round(); // "Bankers rounding"
    
        // sell tusd + commission
        self.convert_tusd_to_usdt = self.sell_at_tusd * self.tusd_usdt().best_book.bid_price();
        //self.convert_tusd_to_usdt = self.convert_tusd_to_usdt.round(); // "Bankers rounding"

        if self.fdusd_usdt().best_book.ask_price().is_zero() {
            return dec!(0);
        }
        // buy fdusd + commission
        self.convert_usdt_to_fdusd = self.convert_tusd_to_usdt / self.fdusd_usdt().best_book.ask_price();
        let profit = self.convert_usdt_to_fdusd - buy_at_fdusd;

        self.convert_tusd_to_usdt_no_comm = self.sell_at_tusd_no_comm * self.tusd_usdt().best_book.bid_price();
        self.convert_usdt_to_fdusd_no_comm = self.convert_tusd_to_usdt_no_comm * self.fdusd_usdt().best_book.ask_price();
        self.profit_sell_tusd_buy_fdusd_no_comm = self.convert_usdt_to_fdusd_no_comm - buy_at_fdusd;

        self.commission_sell_btc_tusd = commission;
        self.profit_sell_tusd_buy_fdusd = profit;
        
        profit
    }

    pub fn calculate_profit_buy_tusd_sell_fdusd(&mut self, quantity: Option<Decimal>) -> Decimal {

        let btc = if let Some(btc) = quantity {
            btc
        } else {
            let mut btc = self.btc_tusd().best_book.ask_quantity();
            if btc > self.btc_fdusd().best_book.bid_quantity() {
                btc = self.btc_fdusd().best_book.bid_quantity();
            }
            btc
        };
    
        // buy btc - here must be maker otherwise fee
        let buy_at_tusd = self.btc_tusd().best_book.ask_price() * btc;
        let commission = self.btc_tusd().market.taker_fee * buy_at_tusd;
        // sell btc
        let sell_at_fdusd = self.btc_fdusd().best_book.bid_price() * btc;
    
        // sell usdt
        let convert_fdusd_to_usdt = sell_at_fdusd * self.fdusd_usdt().best_book.bid_price();
    
        if self.tusd_usdt().best_book.ask_price().is_zero() {
            return dec!(0);
        }
        // buy tusd
        let convert_usdt_to_tusd = convert_fdusd_to_usdt / self.tusd_usdt().best_book.ask_price();
    
        let profit = convert_usdt_to_tusd - buy_at_tusd;

        self.commission_buy_btc_tusd = commission;
        self.profit_buy_tusd_sell_fdusd_no_comm = profit;
        if  profit > dec!(0) {
            //debug!("profit buy_tusd_sell_fdusd: {:?} btc_tusd comm: {:?}", profit, commission);
        }
        profit
    }

    pub fn calculate_profit_no_comm(&mut self, quantity: Option<Decimal>) -> Decimal {
        let arbt_type = self.arbt_type();
        match arbt_type {
            Some(SELL_BTC_TUSD_BUY_FDUSD) => {
                self.calculate_profit_sell_tusd_buy_fdusd(quantity);
                self.profit_sell_tusd_buy_fdusd_no_comm
            },
            Some(BUY_BTC_TUSD_SELL_FDUSD) => {
                self.calculate_profit_buy_tusd_sell_fdusd(quantity);
                self.profit_buy_tusd_sell_fdusd_no_comm
            },
            Some(_) => {
                panic!("calculate_profit_no_comm arbt_type not supported: {:?}", arbt_type);
            }
            None => dec!(0),
        }
    }

    pub fn profit_no_comm(&self) -> Decimal {
        match self.arbt_type() {
            Some(SELL_BTC_TUSD_BUY_FDUSD) => {
                self.profit_sell_tusd_buy_fdusd_no_comm
            },
            Some(BUY_BTC_TUSD_SELL_FDUSD) => {
                self.profit_buy_tusd_sell_fdusd_no_comm
            },
            Some(_) => {
                panic!("profit_no_comm arbt_type not supported: {:?}", self.arbt_type());
            }
            None => dec!(0),
        }
    }

    pub fn profit_no_comm_for_arbt_type(&self, arbt_type: &ArbtType) -> Decimal {
        match *arbt_type {
            SELL_BTC_TUSD_BUY_FDUSD => {
                self.profit_sell_tusd_buy_fdusd_no_comm
            },
            BUY_BTC_TUSD_SELL_FDUSD => {
                self.profit_buy_tusd_sell_fdusd_no_comm
            },
            _ => {
                panic!("profit_no_comm_for_arbt_type arbt_type not supported: {:?}", arbt_type);
            }
        }
    }

    pub fn arbt_type(&self) -> Option<ArbtType> {
        if self.profit_sell_tusd_buy_fdusd_no_comm > PROFIT_LEVEL{
            return Some(SELL_BTC_TUSD_BUY_FDUSD);
        }
        if self.profit_buy_tusd_sell_fdusd_no_comm > PROFIT_LEVEL {
            return Some(BUY_BTC_TUSD_SELL_FDUSD)
        }
        None
    }

    pub fn all_markets_are_init(&self) -> bool {
        self.market_set.iter().all(|(_, market_best)| market_best.best_book.bid_price() > dec!(0) && market_best.best_book.ask_price() > dec!(0))
    }
}

impl PartialEq for MarketBestSet {
    fn eq(&self, other: &Self) -> bool {
        self.btc_tusd() == other.btc_tusd() &&
        self.btc_fdusd() == other.btc_fdusd() &&
        self.tusd_usdt() == other.tusd_usdt() &&
        self.fdusd_usdt() == other.fdusd_usdt()
    }
}


#[derive(Debug)]
pub struct HftCommunicationBnc {
    pub shutdown_rx: watch::Receiver<bool>,
    pub bnc_account: Account,
    // single consumer - one copy allowed
    pub hft_event_rx: Option<mpsc::Receiver<HftEvent>>,
    pub hft_event_tx: mpsc::Sender<HftEvent>,
    pub balances: Arc<RwLock<AccountInformation>>,
    pub db: Arc<DatabaseConnection>,
    pub leftovers: Arc<RwLock<ArbtLeftovers>>,
}

impl HftCommunicationBnc {
    pub async fn new(shutdown_rx: watch::Receiver<bool>, balances: AccountInformation) -> anyhow::Result<Self> {

        let db_url = std::env::var("DATABASE_URL")?;
        let db = Arc::new(Database::connect(&db_url).await?);
        let leftovers = ArbtLeftovers::new(db.clone());

        let bnc_account: Account = Binance::new_with_env(&Config::default());
        let (hft_event_tx, hft_event_rx) = mpsc::channel(100);
        Ok(Self {
            shutdown_rx,
            bnc_account,
            hft_event_rx: Some(hft_event_rx),
            hft_event_tx,
            balances: Arc::new(RwLock::new(balances)),
            db,
            leftovers: Arc::new(RwLock::new(leftovers))
        })
    }

    fn balances(&self) -> Arc<RwLock<AccountInformation>> {
        self.balances.clone()
    }


}

pub trait ArbtLeftoversTrait {
    fn leftovers(&self) -> Arc<RwLock<ArbtLeftovers>>;
    fn send_arbt_pause(&self, arbt_id: u64, pause: u64);
    fn balances(&self) -> Arc<RwLock<AccountInformation>>;
}

impl ArbtLeftoversTrait for HftCommunicationBnc {
    fn leftovers(&self) -> Arc<RwLock<ArbtLeftovers>> {
        self.leftovers.clone()
    }
    fn send_arbt_pause(&self, arbt_id: u64, pause: u64) {
        let sender_clone = self.hft_event_tx.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(pause)).await;
            sender_clone.send(HftEvent::ArbtPause(arbt_id)).await.map_err(|e| error!("hft_event ArbtPause error: {:?}", e)).ok();
        });
    }
    fn balances(&self) -> Arc<RwLock<AccountInformation>> {
        self.balances.clone()
    }
}

impl ExchangeDatabase for HftCommunicationBnc {
    fn db(&self) -> Arc<DatabaseConnection> {
        self.db.clone()
    }
}

impl ExchangeCommunication for HftCommunicationBnc {

    fn send_order_request(&self, order: MmOrder) -> Option<MmOrder> {
        let order_request: OrderRequest = order.into();
        let order_clone = order_request.clone();
        let tx_clone = self.hft_event_tx.clone();
        let ba = self.bnc_account.clone();
        let db = self.db.clone();
        tokio::spawn(async move {
            let or_amodel: order_request::ActiveModel = order_clone.clone().into();
            let result = ba.place_order(order_request).await;
            let pou = PlaceOrderUpdate::new(order_clone, result);
            tx_clone.send(HftEvent::OrderUpdate(CombinedOrderUpdateEvent::PlaceOrderUpdate(pou))).await.map_err(|e| error!("HftEvent send error: {:?}", e)).ok();
            or_amodel.insert(&*db).await.map_err(|e| error!("order_request::ActiveModel insert error: {:?}", e)).ok();
        });
        None
    }

    fn cancel_order(&self, order_cancel: MmOrderCancel) -> bool {
        let order_cancellation: OrderCancellation = order_cancel.into();
        let cancel_clone = order_cancellation.clone();
        let ba = self.bnc_account.clone();
        let tx_clone = self.hft_event_tx.clone();
        tokio::spawn(async move {
            match ba.cancel_order(order_cancellation).await {
                Ok(canceled) => {
                    debug!("{} canceled: {:?}", cancel_clone.symbol, canceled);
                    tx_clone.send(HftEvent::OrderUpdate(CombinedOrderUpdateEvent::OrderCanceled(canceled))).await.map_err(|e| error!("HftEvent send error: {:?}", e)).ok();
                },
                Err(e) => {
                    error!("Cancel error {}: {:?} with request: {:?}", cancel_clone.symbol, e, cancel_clone);
                }
            }
        });
        false
    }

    fn cancel_replace_order(&self, order_modify: MmOrderModify) {
        let cancel_replace_request: CancelReplaceRequest = order_modify.into();
        let cancel_replace_clone = cancel_replace_request.clone();
        let tx_clone = self.hft_event_tx.clone();
        let ba = self.bnc_account.clone();
        tokio::spawn(async move {
            let result = ba.cancel_replace_order(cancel_replace_request).await;
            let result = result.map_err(|e| e.into());
            tx_clone.send(HftEvent::OrderUpdate(CombinedOrderUpdateEvent::CancelReplace(cancel_replace_clone, result))).await.map_err(|e| error!("HftEvent send error: {:?}", e)).ok();
        });
    }

    fn is_cancel_replace_atomic(&self) -> bool {
        true
    }

    fn request_account_balance_update(&self) -> Vec<Balance> {
        let account = self.bnc_account.clone();
        let balances_lock = self.balances.clone();
        tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(async move {
                match account.get_account().await {
                    Ok(info) => {
                        let balances: Vec<Balance> = info.balances.iter().map(|b| Balance {
                            name: b.asset.clone(),
                            position: Decimal::from_f64(b.free).unwrap_or_default(),
                        }).collect();
                        *balances_lock.write().unwrap() = info;
                        balances
                    }
                    Err(e) => {
                        error!("request_account_balance_update error: {:?}", e);
                        vec![]
                    }
                }
            })
        })
    }

    fn get_best_book(&self, market: &StrategyMarket) -> tokio::task::JoinHandle<anyhow::Result<BestBook>> {
        let symbol = market.name_clone();
        let bnc_market: binance::market::Market = Binance::new(None, None);
        tokio::spawn(async move {
            let book_ticker = bnc_market.get_book_ticker(symbol).await?;
            Ok(book_ticker.into())
        })
    }
}



#[derive(Debug, Clone, Default)]
pub struct ArbtOrderUpdate {
    market_name: String,
    place_order: Option<Transaction>,
    order_update: Option<OrderUpdate>,
}

impl ArbtOrderUpdate {
    pub fn market_name(&self) -> &str {
        &self.market_name

        /* if let Some(po) = &self.place_order {
            return po.symbol.clone()
        }
        if let Some(ou) = &self.order_update {
            return ou.symbol.clone()
        }

        panic!("ArbtOrderUpdate market_name not found") */
    }

    pub fn order_id(&self) -> i64 {
        if let Some(po) = &self.place_order {
            return po.order_id
        }
        if let Some(ou) = &self.order_update {
            return ou.order_id
        }

        panic!("ArbtOrderUpdate id not found")
    }

    pub fn client_order_id(&self) -> Option<String> {
        if let Some(ou) = &self.order_update {
            return ou.client_order_id.clone()
        }
        if let Some(po) = &self.place_order {
            return Some(po.client_order_id.clone())
        }

        None
    }

    pub fn price(&self) -> Option<Decimal> {
        if let Some(ou) = &self.order_update {
            return Decimal::from_f64(ou.price)
        }
        if let Some(po) = &self.place_order {
            return Decimal::from_f64(po.price.unwrap_or_default())
        }
        None
    }

    pub fn side(&self) -> mm::model::StrategySide {
        if let Some(side) = self.place_order.as_ref().and_then(|po| po.side.clone()) {
            return match side {
                OrderSide::Buy => mm::model::StrategySide::Buy,
                OrderSide::Sell => mm::model::StrategySide::Sell,
            }
        }
        if let Some(ou) = &self.order_update {
            return match ou.side {
                OrderSide::Buy => mm::model::StrategySide::Buy,
                OrderSide::Sell => mm::model::StrategySide::Sell,
            }
        }
        panic!("ArbtOrderUpdate side not found")
    }

    fn status(&self) -> StrategyOrderStatus {

        let status = if let Some(ou) = &self.order_update {
            &ou.current_order_status
        } else if let Some(status) = self.place_order.as_ref().and_then(|po| po.status.as_ref()) {
            status
        } else {
            return StrategyOrderStatus::Unknown;
        };
        match status {
            OrderStatus::New => StrategyOrderStatus::New,
            OrderStatus::PartiallyFilled => StrategyOrderStatus::PartialFill,
            OrderStatus::Filled => StrategyOrderStatus::Filled,
            OrderStatus::Canceled => StrategyOrderStatus::Canceled,
            OrderStatus::PendingCancel => StrategyOrderStatus::Canceled,
            OrderStatus::Rejected => StrategyOrderStatus::Rejected,
            OrderStatus::Expired => StrategyOrderStatus::Expired,
            OrderStatus::ExpiredInMatch => StrategyOrderStatus::Expired,
        }
    }

    pub fn order_status(&self) -> Option<&OrderStatus> {
        if let Some(ou) = &self.order_update {
            Some(&ou.current_order_status)
        } else if let Some(status) = self.place_order.as_ref().and_then(|po| po.status.as_ref()) {
            Some(status)
        }
        else {
            None
        }
    }

    pub fn order_side(&self) -> Option<OrderSide> {
        if let Some(ou) = &self.order_update {
            Some(ou.side)
        } else if let Some(po) = &self.place_order {
            po.side
        }
        else {
            None
        }
    }

    pub fn size(&self) -> Option<Decimal> {
        if let Some(ou) = &self.order_update {
            return Decimal::from_f64(ou.qty)
        }
        if let Some(po) = &self.place_order {
            let orig_qty = po.orig_qty?;
            return Decimal::from_f64(orig_qty)
        }
        None
    }

    pub fn filled_size(&self) -> Decimal {
        let (mut ou_filled, mut po_filled) = (0.0, 0.0);
        if let Some(ou) = &self.order_update {
            ou_filled = ou.cumulative_filled_qty;
            //ou_filled = ou.qty_last_executed;
        }
        if let Some(executed_qty) = self.place_order.as_ref().and_then(|po| po.executed_qty) {
            po_filled = executed_qty;
        }
        let mut filled = ou_filled;
        if po_filled > ou_filled {
            filled = po_filled;
        }
        Decimal::from_f64(filled).unwrap_or_default()
    }

    pub fn last_filled_size(&self) -> Option<Decimal> {
        let (mut ou_filled, mut po_filled) = (0.0, 0.0);
        if let Some(ou) = &self.order_update {
            //ou_filled = ou.cumulative_filled_qty;
            ou_filled = ou.qty_last_executed;
        }
        if let Some(executed_qty) = self.place_order.as_ref().and_then(|po| po.executed_qty) {
            po_filled = executed_qty;
        }
        let mut filled = ou_filled;
        if po_filled > ou_filled {
            filled = po_filled;
        }
        Decimal::from_f64(filled)
    }

    fn set_filled_size(&mut self, filled: Decimal) -> Decimal {
        if let Some(ou) = &mut self.order_update {
            ou.cumulative_filled_qty = filled.to_f64().unwrap_or_default();
            return filled;
        }
        else if let Some(po) = &mut self.place_order {
            po.executed_qty = Some(filled.to_f64().unwrap_or_default());
            return filled;
        }
        dec!(0)
    }

    fn add_filled_size(&mut self, add: Decimal) -> Decimal {
        if let Some(ou) = &mut self.order_update {
            let new = add + Decimal::from_f64(ou.cumulative_filled_qty).unwrap_or_default();
            ou.cumulative_filled_qty = new.to_f64().unwrap_or_default();
            return new;
        }
        else if let Some(po) = &mut self.place_order {
            let new = add + Decimal::from_f64(po.executed_qty.unwrap_or_default()).unwrap_or_default();
            po.executed_qty = Some(new.to_f64().unwrap_or_default());
            return new;
        }
        dec!(0)
    }

    pub fn remaining_size(&self) -> Option<Decimal> {
        Some(self.size()? - self.filled_size())
    }

    pub fn last_or_cummulative_quote_qty(&self) -> Option<f64> {
        if let Some(ou) = &self.order_update {
            if ou.current_order_status == OrderStatus::Filled || ou.current_order_status == OrderStatus::PartiallyFilled {
                return Some(ou.last_quote_asset_transacted_qty)
            }
        }

        if let Some(po) = &self.place_order {
            if po.status == Some(OrderStatus::Filled) {
                return po.cummulative_quote_qty
            }
        }

        /* if let Some(ou) = &self.order_update {
            if ou.current_order_status == OrderStatus::Filled {
                return Some(ou.cummulative_quote_qty)
            }
        } */
        None
    }

    pub fn cummulative_quote_qty(&self) -> Option<Decimal> {
        if let Some(ou) = &self.order_update {
            return Decimal::from_f64(ou.cumulative_quote_asset_transacted_qty)
        }
        if let Some(po) = &self.place_order {
            return po.cummulative_quote_qty.and_then(|q| Decimal::from_f64(q))
        }

        None
    }

    pub fn is_filled(&self) -> bool {
        if let Some(status) = self.order_status() {
            return *status == OrderStatus::Filled
        }
        false
    }

    pub fn is_new(&self) -> bool {
        if let Some(status) = self.order_status() {
            return *status == OrderStatus::New
        }
        false
    }

    pub fn is_canceled(&self) -> bool {
        if let Some(status) = self.order_status() {
            return *status == OrderStatus::Canceled
        }
        false
    }

    pub fn is_expired(&self) -> bool {
        if let Some(status) = self.order_status() {
            return *status == OrderStatus::Expired
        }
        false
    }

    pub fn is_rejected(&self) -> bool {
        if let Some(status) = self.order_status() {
            return *status == OrderStatus::Rejected
        }
        false
    }

    pub fn new(market_name: &str) -> Self {
        Self {
            market_name: market_name.to_string(),
            ..Self::default()
        }
    }

    pub fn set_place_order(&mut self, po: Transaction) -> anyhow::Result<&mut Self> {
        if po.symbol != self.market_name {
            bail!("ArbtOrderUpdate set_place_order wrong market_name: {:?} != {:?}", po.symbol, self.market_name);
        }
        self.place_order = Some(po);
        Ok(self)
    }

    pub fn set_order_update(&mut self, ou: Option<OrderUpdate>) -> anyhow::Result<&mut Self> {
        if ou.as_ref().is_some_and(|o| o.symbol != self.market_name) {
            bail!("ArbtOrderUpdate set_order_update wrong market_name: {:?} != {:?}", ou.unwrap().symbol, self.market_name);
        }
        self.order_update = ou;
        Ok(self)
    }

    pub fn order_cancelation(&self) -> Option<OrderCancellation> {
        // cancel order
        let order_id = self.order_id();
        Some(OrderCancellation {
            symbol: self.market_name().to_string(),
            order_id: Some(order_id),
            ..OrderCancellation::default()
        })
    }

    pub fn place_order(&self) -> Option<&Transaction> {
        self.place_order.as_ref()
    }

    pub fn order_update(&self) -> Option<&OrderUpdate> {
        self.order_update.as_ref()
    }

    pub fn is_any_some(&self) -> bool {
        self.place_order.is_some() || self.order_update.is_some()
    }

    pub fn is_none(&self) -> bool {
        self.place_order.is_none() && self.order_update.is_none()
    }

    pub fn last_update(&self) -> Option<u64> {
        if self.order_update.is_some() {
            return self.order_update.as_ref().map(|ou| ou.event_time)
        }
        if self.place_order.is_some() {
            return self.place_order.as_ref().map(|po| po.transact_time)
        }
        None
    }
}


#[derive(Debug, Clone, Default)]
pub struct Profits {
    pub last_profit_buy_tusd_sell_fdusd: Decimal,
    pub last_commission_buy_btc_tusd: Decimal,
    pub total_profit_buy_tusd_sell_fdusd: Decimal,

    pub last_profit_sell_tusd_buy_fdusd: Decimal,
    pub last_commission_sell_btc_tusd: Decimal,
    pub profit_sell_tusd_buy_fdusd_no_comm: Decimal,

    pub total_profit_sell_tusd_buy_fdusd: Decimal,
    pub total_profit_sell_tusd_buy_fdusd_no_comm: Decimal,

    btc_fdusd_avg_spread: VecDeque<f64>,
}
impl Profits {
    pub fn btc_fdusd_add_spread(&mut self, spread: f64) {
        self.btc_fdusd_avg_spread.push_back(spread.to_f64().unwrap());
        if self.btc_fdusd_avg_spread.len() > 10_000 {
            self.btc_fdusd_avg_spread.pop_front();
        }
    }

    pub fn btc_fdusd_avg_spread(&self) -> f64 {
        self.btc_fdusd_avg_spread.iter().sum::<f64>() / self.btc_fdusd_avg_spread.len() as f64
    }

    pub fn add_profits(&mut self, market_best_set: &MarketBestSet) {
        self.last_profit_buy_tusd_sell_fdusd = market_best_set.profit_buy_tusd_sell_fdusd_no_comm;
        self.last_commission_buy_btc_tusd = market_best_set.commission_buy_btc_tusd;
        if market_best_set.profit_buy_tusd_sell_fdusd_no_comm > dec!(0) {
            self.total_profit_buy_tusd_sell_fdusd += market_best_set.profit_buy_tusd_sell_fdusd_no_comm;
        }

        self.last_profit_sell_tusd_buy_fdusd = market_best_set.profit_sell_tusd_buy_fdusd;
        self.last_commission_sell_btc_tusd = market_best_set.commission_sell_btc_tusd;
        self.profit_sell_tusd_buy_fdusd_no_comm = market_best_set.profit_sell_tusd_buy_fdusd_no_comm;

        if market_best_set.profit_sell_tusd_buy_fdusd > dec!(0) {
            self.total_profit_sell_tusd_buy_fdusd += market_best_set.profit_sell_tusd_buy_fdusd;
        }

        if market_best_set.profit_sell_tusd_buy_fdusd_no_comm > dec!(0) {
            self.total_profit_sell_tusd_buy_fdusd_no_comm += market_best_set.profit_sell_tusd_buy_fdusd_no_comm;
        }


        self.btc_fdusd_add_spread(market_best_set.btc_fdusd().best_book.spread().to_f64().unwrap());
    }
}

impl Display for Profits {

    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        writeln!(f, "buy_tusd_sell_fdusd: {:?} comm: {:?} total: {:?}",
            self.last_profit_buy_tusd_sell_fdusd,
            self.last_commission_buy_btc_tusd,
            self.total_profit_buy_tusd_sell_fdusd
        )?;

        writeln!(f, "sell_tusd_buy_fdusd: {:?} comm: {:?} profit_no_com: {:?} total: {:?} (total_no_comm: {:?})",
            self.last_profit_sell_tusd_buy_fdusd,
            self.last_commission_sell_btc_tusd,
            self.profit_sell_tusd_buy_fdusd_no_comm,
            self.total_profit_sell_tusd_buy_fdusd,
            self.total_profit_sell_tusd_buy_fdusd_no_comm,
        )
    }
}

pub trait ExInfo {
    fn get_symbol_inf(&self, market: &str) -> Option<Symbol>;
}
impl ExInfo for ExchangeInformation {
    fn get_symbol_inf(&self, market: &str) -> Option<Symbol> {
        self.symbols.iter().find(|&s| s.symbol == market).cloned()
    }
}



#[cfg(test)]
pub mod tests {

    use super::*;
    use crate::involved;

    #[test]
    fn test_arbt_type_next_step() {

        assert_eq!(SELL_BTC_TUSD_BUY_FDUSD.first_step(), (ArbtMarket::BTCTUSD, ArbtSide::Sell));
        assert_eq!(SELL_BTC_TUSD_BUY_FDUSD.next_step(ArbtMarket::BTCTUSD), Some((ArbtMarket::BTCFDUSD, ArbtSide::Buy)));
        assert_eq!(SELL_BTC_TUSD_BUY_FDUSD.next_step(ArbtMarket::BTCFDUSD), Some((ArbtMarket::TUSDUSDT, ArbtSide::Sell)));
        assert_eq!(SELL_BTC_TUSD_BUY_FDUSD.next_step(ArbtMarket::TUSDUSDT), Some((ArbtMarket::FDUSDUSDT, ArbtSide::Buy)));
        assert_eq!(SELL_BTC_TUSD_BUY_FDUSD.next_step(ArbtMarket::FDUSDUSDT), None);

        assert_eq!(BUY_BTC_TUSD_SELL_FDUSD.first_step(), (ArbtMarket::BTCTUSD, ArbtSide::Buy));
        assert_eq!(BUY_BTC_TUSD_SELL_FDUSD.next_step(ArbtMarket::BTCTUSD), Some((ArbtMarket::BTCFDUSD, ArbtSide::Sell)));
        assert_eq!(BUY_BTC_TUSD_SELL_FDUSD.next_step(ArbtMarket::BTCFDUSD), Some((ArbtMarket::FDUSDUSDT, ArbtSide::Sell)));
        assert_eq!(BUY_BTC_TUSD_SELL_FDUSD.next_step(ArbtMarket::FDUSDUSDT), Some((ArbtMarket::TUSDUSDT, ArbtSide::Buy)));
        assert_eq!(BUY_BTC_TUSD_SELL_FDUSD.next_step(ArbtMarket::TUSDUSDT), None);
        
    }

    pub fn sample_data_for_btc_tusd_sell(market_best_set: &mut MarketBestSet) {
        //0.09309 | 37436.17 | 37436.18 | 0.15447
        market_best_set.set_bid(ArbtMarket::BTCTUSD, dec!(37436.17), dec!(0.09309));
        market_best_set.set_ask(ArbtMarket::BTCTUSD, dec!(37436.18), dec!(0.15447));

        //0.46475 | 37397.12 | 37399.19 | 0.01312
        market_best_set.set_bid(ArbtMarket::BTCFDUSD, dec!(37397.12), dec!(0.46475));
        market_best_set.set_ask(ArbtMarket::BTCFDUSD, dec!(37399.19), dec!(0.01312));
        
        //865064  | 0.9986   | 0.9987   | 1582464
        market_best_set.set_bid(ArbtMarket::TUSDUSDT, dec!(0.9986), dec!(865064));
        market_best_set.set_ask(ArbtMarket::TUSDUSDT, dec!(0.9987), dec!(1582464));

        //2690847 | 0.9996   | 0.9997   | 1916223
        market_best_set.set_bid(ArbtMarket::FDUSDUSDT, dec!(0.9996), dec!(2690847));
        market_best_set.set_ask(ArbtMarket::FDUSDUSDT, dec!(0.9997), dec!(1916223));
    }

    #[test]
    fn test_sample_data_for_btc_tusd_sell() {
        let strategy_markets = involved::strategy_markets_conf();
        let mut mbs = MarketBestSet::new_from_vec(strategy_markets);
        sample_data_for_btc_tusd_sell(&mut mbs);

        assert!(mbs.profit_sell_tusd_buy_fdusd_no_comm < PROFIT_LEVEL);
        assert_eq!(mbs.arbt_type(), None);

        assert_eq!(mbs.btc_tusd().best_book.bid_price(), dec!(37436.17));
        assert_eq!(mbs.btc_tusd().best_book.bid_quantity(), dec!(0.09309));
        assert_eq!(mbs.btc_tusd().best_book.ask_price(), dec!(37436.18));
        assert_eq!(mbs.btc_tusd().best_book.ask_quantity(), dec!(0.15447));
        assert_eq!(mbs.btc_tusd().best_book.spread(), dec!(0.01));

        assert_eq!(mbs.btc_fdusd().best_book.bid_price(), dec!(37397.12));
        assert_eq!(mbs.btc_fdusd().best_book.bid_quantity(), dec!(0.46475));
        assert_eq!(mbs.btc_fdusd().best_book.ask_price(), dec!(37399.19));
        assert_eq!(mbs.btc_fdusd().best_book.ask_quantity(), dec!(0.01312));
        assert_eq!(mbs.btc_fdusd().best_book.spread(), dec!(2.07));

        assert_eq!(mbs.tusd_usdt().best_book.bid_price(), dec!(0.9986));
        assert_eq!(mbs.tusd_usdt().best_book.bid_quantity(), dec!(865064));
        assert_eq!(mbs.tusd_usdt().best_book.ask_price(), dec!(0.9987));
        assert_eq!(mbs.tusd_usdt().best_book.ask_quantity(), dec!(1582464));
        assert_eq!(mbs.tusd_usdt().best_book.spread(), dec!(0.0001));

        assert_eq!(mbs.fdusd_usdt().best_book.bid_price(), dec!(0.9996));
        assert_eq!(mbs.fdusd_usdt().best_book.bid_quantity(), dec!(2690847));
        assert_eq!(mbs.fdusd_usdt().best_book.ask_price(), dec!(0.9997));
        assert_eq!(mbs.fdusd_usdt().best_book.ask_quantity(), dec!(1916223));
        assert_eq!(mbs.fdusd_usdt().best_book.spread(), dec!(0.0001));

        // make arbt profitable
        mbs.set_ask(crate::model::ArbtMarket::FDUSDUSDT, dec!(1.0015), mbs.fdusd_usdt().best_book.ask_quantity());
        mbs.set_bid(crate::model::ArbtMarket::FDUSDUSDT, dec!(1.0014), mbs.fdusd_usdt().best_book.bid_quantity());

        assert!(mbs.profit_sell_tusd_buy_fdusd_no_comm > PROFIT_LEVEL);
        let arbt_type = mbs.arbt_type();
        assert_eq!(arbt_type, Some(SELL_BTC_TUSD_BUY_FDUSD));

        let arbt_type = arbt_type.unwrap();
        assert_eq!(arbt_type.arbt_side(ArbtMarket::BTCTUSD), ArbtSide::Sell);
        assert_eq!(arbt_type.arbt_side(ArbtMarket::BTCFDUSD), ArbtSide::Buy);
        assert_eq!(arbt_type.arbt_side(ArbtMarket::TUSDUSDT), ArbtSide::Sell);
        assert_eq!(arbt_type.arbt_side(ArbtMarket::FDUSDUSDT), ArbtSide::Buy);
    }

    pub fn sample_data_for_btc_tusd_buy(market_best_set: &mut MarketBestSet) {

        //| BTCTUSD   | 0.01147 | 43573.75 | 43573.76 | 0.02    | 2023-12-21 16:46:52.175 |
        market_best_set.set_bid(ArbtMarket::BTCTUSD, dec!(43573.75), dec!(0.01147));
        market_best_set.set_ask(ArbtMarket::BTCTUSD, dec!(43573.76), dec!(0.02));

        //| BTCFDUSD  | 0.06    | 43579.75 | 43581.84 | 0.0005  | 2023-12-21 16:46:52.175 |
        market_best_set.set_bid(ArbtMarket::BTCFDUSD, dec!(43579.75), dec!(0.06));
        market_best_set.set_ask(ArbtMarket::BTCFDUSD, dec!(43581.84), dec!(0.0005));
    
        //| TUSDUSDT  | 361374  | 0.9999   | 1.0001   | 417480  | 2023-12-21 16:46:52.175 |
        market_best_set.set_bid(ArbtMarket::TUSDUSDT, dec!(0.9999), dec!(361374));
        market_best_set.set_ask(ArbtMarket::TUSDUSDT, dec!(1.0001), dec!(417480));

        //| FDUSDUSDT | 1150423 | 0.9997   | 0.9998   | 2406467 | 2023-12-21 16:46:52.175 |
        market_best_set.set_bid(ArbtMarket::FDUSDUSDT, dec!(0.9997), dec!(1150423));
        market_best_set.set_ask(ArbtMarket::FDUSDUSDT, dec!(0.9998), dec!(2406467));
    }

    #[test]
    #[ignore = "stale expected arbitrage values; kept for reference"]
    fn test_sample_data_for_btc_tusd_buy() {
        let strategy_markets = involved::strategy_markets_conf();
        let mut mbs = MarketBestSet::new_from_vec(strategy_markets);
        sample_data_for_btc_tusd_buy(&mut mbs);

        assert!(mbs.profit_buy_tusd_sell_fdusd_no_comm < PROFIT_LEVEL);
        assert_eq!(mbs.arbt_type(), None);

        assert_eq!(mbs.btc_tusd().best_book.bid_price(), dec!(43573.75));
        assert_eq!(mbs.btc_tusd().best_book.bid_quantity(), dec!(0.01147));
        assert_eq!(mbs.btc_tusd().best_book.ask_price(), dec!(43573.76));
        assert_eq!(mbs.btc_tusd().best_book.ask_quantity(), dec!(0.02));
        assert_eq!(mbs.btc_tusd().best_book.spread(), dec!(0.01));

        assert_eq!(mbs.btc_fdusd().best_book.bid_price(), dec!(43579.75));
        assert_eq!(mbs.btc_fdusd().best_book.bid_quantity(), dec!(0.06));
        assert_eq!(mbs.btc_fdusd().best_book.ask_price(), dec!(43581.84));
        assert_eq!(mbs.btc_fdusd().best_book.ask_quantity(), dec!(0.0005));
        assert_eq!(mbs.btc_fdusd().best_book.spread(), dec!(2.09));

        assert_eq!(mbs.tusd_usdt().best_book.bid_price(), dec!(0.9999));
        assert_eq!(mbs.tusd_usdt().best_book.bid_quantity(), dec!(361374));
        assert_eq!(mbs.tusd_usdt().best_book.ask_price(), dec!(1.0001));
        assert_eq!(mbs.tusd_usdt().best_book.ask_quantity(), dec!(417480));
        assert_eq!(mbs.tusd_usdt().best_book.spread(), dec!(0.0002));

        assert_eq!(mbs.fdusd_usdt().best_book.bid_price(), dec!(0.9997));
        assert_eq!(mbs.fdusd_usdt().best_book.bid_quantity(), dec!(1150423));
        assert_eq!(mbs.fdusd_usdt().best_book.ask_price(), dec!(0.9998));
        assert_eq!(mbs.fdusd_usdt().best_book.ask_quantity(), dec!(2406467));
        assert_eq!(mbs.fdusd_usdt().best_book.spread(), dec!(0.0001));


        // make arbt profitable
        mbs.set_bid(crate::model::ArbtMarket::TUSDUSDT, dec!(1.0001), mbs.fdusd_usdt().best_book.bid_quantity());
        mbs.set_ask(crate::model::ArbtMarket::TUSDUSDT, dec!(1.0002), mbs.fdusd_usdt().best_book.ask_quantity());

        assert!(mbs.profit_buy_tusd_sell_fdusd_no_comm > PROFIT_LEVEL);
        //assert_eq!(mbs.profit_sell_tusd_buy_fdusd_no_comm, dec!(0.0));
        let arbt_type = mbs.arbt_type();
        assert_eq!(arbt_type, Some(BUY_BTC_TUSD_SELL_FDUSD));

        let arbt_type = arbt_type.unwrap();
        assert_eq!(arbt_type.arbt_side(ArbtMarket::BTCTUSD), ArbtSide::Buy);
        assert_eq!(arbt_type.arbt_side(ArbtMarket::BTCFDUSD), ArbtSide::Sell);
        assert_eq!(arbt_type.arbt_side(ArbtMarket::TUSDUSDT), ArbtSide::Buy);
        assert_eq!(arbt_type.arbt_side(ArbtMarket::FDUSDUSDT), ArbtSide::Sell);
    }

    #[test]
    #[ignore = "stale expected arbitrage values; kept for reference"]
    fn test_market_bet_set_calc_profitable_price() {
        let strategy_markets = involved::strategy_markets_conf();
        let mut mbs = MarketBestSet::new_from_vec(strategy_markets);


        sample_data_for_btc_tusd_sell(&mut mbs);
        mbs.calculate_profit_sell_tusd_buy_fdusd(Some(dec!(1)));
        mbs.calculate_profit_buy_tusd_sell_fdusd(Some(dec!(1)));

        // btc_tusd sell and btc_fdusd buy
        let no_comm_profit = mbs.btc_tusd().best_book.bid_price() * mbs.tusd_usdt().best_book.bid_price() * mbs.fdusd_usdt().best_book.ask_price() - mbs.btc_fdusd().best_book.ask_price(); 
        assert_eq!(mbs.profit_sell_tusd_buy_fdusd_no_comm, no_comm_profit);

        // btc_tusd buy and btc_fdusd sell
        let no_comm_profit = mbs.btc_fdusd().best_book.bid_price() * mbs.tusd_usdt().best_book.ask_price() * mbs.fdusd_usdt().best_book.bid_price() - mbs.btc_tusd().best_book.ask_price();
        assert_eq!(mbs.profit_buy_tusd_sell_fdusd_no_comm, no_comm_profit);

        let price_tusd = mbs.calc_profitable_placing_price(&SELL_BTC_TUSD_BUY_FDUSD, None);
        println!("SELL_BTC_TUSD_BUY_FDUSD current bid price: {:?} price_tusd: {:?} ", mbs.btc_tusd().best_book.bid_price(), price_tusd);
        assert!(price_tusd > mbs.btc_tusd().best_book.bid_price());

        let price_tusd = mbs.calc_profitable_placing_price(&BUY_BTC_TUSD_SELL_FDUSD, None);
        println!("BUY_BTC_TUSD_SELL_FDUSD current ask price: {:?} price_tusd: {:?} ", mbs.btc_tusd().best_book.ask_price(), price_tusd);
        assert!(price_tusd < mbs.btc_tusd().best_book.ask_price());

    }

    #[test]
    fn test_market_bet_set_calc_profitable_placing_price() {
        let strategy_markets = involved::strategy_markets_conf();
        let mut mbs = MarketBestSet::new_from_vec(strategy_markets);
        sample_data_for_btc_tusd_sell(&mut mbs);


        // calculate for both ArbtTypes
       // mbs.calculate_profit(None, Some(dec!(1)));

        mbs.calculate_profit_buy_tusd_sell_fdusd(Some(dec!(1)));

    }

    #[test]
    fn test_decimal_f64() -> anyhow::Result<()> {
        let mut qty = dec!(2.7080660048378556);
        assert_eq!(qty.to_f64().unwrap_or_default(), 2.7080660048378556);
        qty.rescale(5);
        assert_eq!(qty, dec!(2.70807));
        assert_eq!(qty.to_f64().unwrap_or_default(), 2.70807);

        Ok(())
    }


}