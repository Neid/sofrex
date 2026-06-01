use std::{
    str::FromStr, time::SystemTime
};

use crate::model::{
    Command, ExchangeName, ExtendBalance, MarketType, MmOrderCancel, OrderId, OrderMergeChanges, StrategyBracket, StrategyMarket, StrategyOrder, StrategyOrderStatus, StrategySide, StrategyTimeInForce, StrategyTrade
};
use chrono::{DateTime, Utc};
use num::ToPrimitive;
use rust_decimal::{prelude::FromPrimitive, Decimal};
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};

use binance::{
    account::{CancelReplaceRequest, OrderCancellation, OrderRequest}, rest_model::{
        AccountInformation, AccountType, Balance, ExecutionType, OrderCanceled,
        OrderCanceledReplaced, OrderSide, OrderStatus, OrderType, TimeInForce, Transaction,
    }, ws_model::{BookTickerEvent, DepthOrderBookEvent, OrderUpdate, TradeEvent}
};

pub mod api;
pub mod model;
pub mod bnc_streams;

pub type BncCommand = Command<OrderUpdate, TradeEvent>;
pub type BncBracket = StrategyBracket<OrderUpdate, TradeEvent>;

// impl From<BncCommand> for MmCommand {
//     fn from(command: BncCommand) -> Self {
//         match command {
//             BncCommand::IntervalTick => MmCommand::IntervalTick,
//             BncCommand::OrderInfo(_) => MmCommand::,
//             BncCommand::OrderFilled(_) => MmCommand::,
//             BncCommand::DoneWaitingForSecondFill => MmCommand::,
//             BncCommand::BestBook(best_book) => MmCommand::,
//             BncCommand::BidsAsks(limit_order_book) => MmCommand::,
//             BncCommand::PositionBalance(balances) => MmCommand::,
//             BncCommand::CommunicationError => MmCommand::,
//         }
//     }
// }

impl From<StrategySide> for OrderSide {
    fn from(side: StrategySide) -> Self {
        match side {
            StrategySide::Buy => OrderSide::Buy,
            StrategySide::Sell => OrderSide::Sell,
        }
    }
}

impl From<OrderSide> for StrategySide {
    fn from(side: OrderSide) -> Self {
        match side {
            OrderSide::Buy => StrategySide::Buy,
            OrderSide::Sell => StrategySide::Sell,
        }
    }
}

impl From<OrderStatus> for StrategyOrderStatus {
    fn from(status: OrderStatus) -> Self {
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
}

impl From<crate::model::MmOrder> for OrderRequest {
    fn from(order: crate::model::MmOrder) -> Self {
        OrderRequest {
            symbol: order.market_name,
            side: order.side.into(),
            order_type: order.order_type.into(),
            time_in_force: order.time_in_force.map(|tif| tif.into()),
            quantity: Some(order.size.to_f64().unwrap_or_default()),
            quote_order_qty: None,
            price: Some(order.price.to_f64().unwrap_or_default()),
            new_client_order_id: order.client_order_id,
            stop_price: None,
            iceberg_qty: None,
            new_order_resp_type: None,
            recv_window: None,
        }
    }
}

impl From<OrderUpdate> for crate::model::MmOrder {
    fn from(order_update: OrderUpdate) -> Self {
        crate::model::MmOrder {
            order_id: OrderId::from_i64(order_update.order_id),
            market_name: order_update.symbol,
            side: order_update.side.into(),
            order_type: order_update.order_type.into(),
            time_in_force: Some(order_update.time_in_force.into()),
            price: Decimal::from_f64(order_update.price).unwrap_or_default(),
            size: Decimal::from_f64(order_update.qty).unwrap_or_default(),
            last_filled_size: Decimal::from_f64(order_update.qty_last_executed).unwrap_or_default(),
            cumulative_size: Decimal::from_f64(order_update.cumulative_filled_qty).unwrap_or_default(),
            cumulative_amount: Decimal::from_f64(order_update.cumulative_quote_asset_transacted_qty).unwrap_or_default(),
            status: order_update.current_order_status.into(),
            client_order_id: order_update.client_order_id,
            creation_time: DateTime::from_timestamp_millis(order_update.order_creation_time),
            remaining_size: Decimal::from_f64(order_update.qty - order_update.cumulative_filled_qty).unwrap_or_default(),
            fee: Decimal::from_f64(order_update.commission).unwrap_or_default(),
            trade_time: DateTime::from_timestamp_millis(order_update.trade_order_time as i64),
            event_time: DateTime::from_timestamp_millis(order_update.event_time as i64),
            reduce_only: false,
        }
    }
}

impl From<crate::model::StrategyOrderType> for OrderType {
    fn from(order_type: crate::model::StrategyOrderType) -> Self {
        match order_type {
            crate::model::StrategyOrderType::Limit => OrderType::Limit,
            crate::model::StrategyOrderType::LimitMaker => OrderType::LimitMaker,
            crate::model::StrategyOrderType::Market => OrderType::Market,
            crate::model::StrategyOrderType::Stop => OrderType::StopLoss,
            crate::model::StrategyOrderType::StopLimit => OrderType::StopLossLimit,
            crate::model::StrategyOrderType::TakeProfit => OrderType::TakeProfit,
            crate::model::StrategyOrderType::TakeProfitLimit => OrderType::TakeProfitLimit,
            crate::model::StrategyOrderType::Other => OrderType::Other,
            crate::model::StrategyOrderType::Trail => unimplemented!("Trail order type is not supported in Binance"),
            crate::model::StrategyOrderType::TrailLimit => unimplemented!("TrailLimit order type is not supported in Binance"),
        }
    }
}

impl From<OrderType> for crate::model::StrategyOrderType {
    fn from(order_type: OrderType) -> Self {
        match order_type {
            OrderType::Limit => crate::model::StrategyOrderType::Limit,
            OrderType::LimitMaker => crate::model::StrategyOrderType::LimitMaker,
            OrderType::Market => crate::model::StrategyOrderType::Market,
            OrderType::StopLoss => crate::model::StrategyOrderType::Stop,
            OrderType::StopLossLimit => crate::model::StrategyOrderType::StopLimit,
            OrderType::TakeProfit => crate::model::StrategyOrderType::TakeProfit,
            OrderType::TakeProfitLimit => crate::model::StrategyOrderType::TakeProfitLimit,
            OrderType::Other => crate::model::StrategyOrderType::Other,
        }
    }
}
impl From<StrategyOrderStatus> for OrderStatus {
    fn from(status: StrategyOrderStatus) -> Self {
        match status {
            StrategyOrderStatus::New => OrderStatus::New,
            StrategyOrderStatus::PartialFill => OrderStatus::PartiallyFilled,
            StrategyOrderStatus::Filled => OrderStatus::Filled,
            StrategyOrderStatus::Canceled => OrderStatus::Canceled,
            StrategyOrderStatus::Rejected => OrderStatus::Rejected,
            StrategyOrderStatus::Expired => OrderStatus::Expired,
            StrategyOrderStatus::Open => OrderStatus::New, // Open is treated as New in Binance
            StrategyOrderStatus::Closed => OrderStatus::Filled, // Closed is treated as Filled in Binance
            StrategyOrderStatus::Unknown => unimplemented!("Unknown order status is not supported in Binance"),
        }
    }
}

impl From<StrategyTimeInForce> for TimeInForce {
    fn from(time_in_force: StrategyTimeInForce) -> Self {
        match time_in_force {
            StrategyTimeInForce::GTC => TimeInForce::GTC,
            StrategyTimeInForce::IOC => TimeInForce::IOC,
            StrategyTimeInForce::FOK => TimeInForce::FOK,
            StrategyTimeInForce::PO => unimplemented!("PO is not supported in Binance"),
            StrategyTimeInForce::GTT => unimplemented!("GTT is not supported in Binance"),

        }
    }
}

impl From<TimeInForce> for StrategyTimeInForce {
    fn from(time_in_force: TimeInForce) -> Self {
        match time_in_force {
            TimeInForce::GTC => StrategyTimeInForce::GTC,
            TimeInForce::IOC => StrategyTimeInForce::IOC,
            TimeInForce::FOK => StrategyTimeInForce::FOK,
            TimeInForce::GTX => unimplemented!("GTX is not supported by sofreo"),
            TimeInForce::Other => unimplemented!("Other is not supported by sofreo"),
        }
    }
}

impl From<MmOrderCancel> for OrderCancellation {
    fn from(order_cancel: MmOrderCancel) -> Self {
        // Convert OrderCancel to OrderCancellation
        
        OrderCancellation {
            order_id: Some(order_cancel.order_id.to_i64().unwrap_or_default()),
            symbol: order_cancel.market_name,
            ..Default::default()
        }
    }
}

impl From<crate::model::MmOrderModify> for CancelReplaceRequest {
    fn from(order_modify: crate::model::MmOrderModify) -> Self {
        // Convert OrderModify to CancelReplaceRequest
        
        CancelReplaceRequest {
            cancel_order_id: Some(order_modify.order_id.to_i64().unwrap_or_default()),
            quantity: Some(order_modify.size.to_f64().unwrap_or_default()),
            price: Some(order_modify.price.to_f64().unwrap_or_default()),
            symbol: order_modify.market_name,
            side: order_modify.order_side.into(),
            order_type: order_modify.order_type.into(),
            cancel_orig_client_order_id: order_modify.client_order_id,
            .. Default::default()
        }
    }
}

pub fn strategy_market_btctusd() -> StrategyMarket {
    StrategyMarket {
        base: "BTC".to_string(),
        quote: "TUSD".to_string(),
        name: "BTCTUSD".to_string(),
        market_type: MarketType::Spot,
        exchange: ExchangeName::Binance,
        price_increment: dec!(0.01),
        min_provide_size: dec!(0.00001),
        min_qty_value: dec!(5),
        maker_fee: dec!(0.00075),
        maker_fee_f64: 0.00075,
        taker_fee: dec!(0.00075), // with BNB rebate
        qty_precision: 5,         //btc_tusd_inf.base_asset_precision as u32,
        price_precision: 2,       //btc_tusd_inf.quote_precision as u32,
        market_info_db_id: None,
    }
}
pub fn strategy_market_btcusdt() -> StrategyMarket {
    StrategyMarket {
        base: "BTC".to_string(),
        quote: "USDT".to_string(),
        name: "BTCUSDT".to_string(),
        market_type: MarketType::Spot,
        exchange: ExchangeName::Binance,
        price_increment: dec!(0.01),
        min_provide_size: dec!(0.00001),
        min_qty_value: dec!(5),
        maker_fee: dec!(0.00075),
        maker_fee_f64: 0.00075,
        taker_fee: dec!(0.00075),
        qty_precision: 5,   //btc_fdusd_inf.base_asset_precision as u32,
        price_precision: 2, //btc_fdusd_inf.quote_precision as u32,
        market_info_db_id: None,
    }
}
pub fn strategy_market_btcfdusd() -> StrategyMarket {
    StrategyMarket {
        base: "BTC".to_string(),
        quote: "FDUSD".to_string(),
        name: "BTCFDUSD".to_string(),
        market_type: MarketType::Spot,
        exchange: ExchangeName::Binance,
        price_increment: dec!(0.01),
        min_provide_size: dec!(0.00001),
        min_qty_value: dec!(5),
        maker_fee: dec!(0.0),
        maker_fee_f64: 0.0,
        taker_fee: dec!(0.00075),
        qty_precision: 5,   //btc_fdusd_inf.base_asset_precision as u32,
        price_precision: 2, //btc_fdusd_inf.quote_precision as u32,
        market_info_db_id: None,
    }
}

pub fn strategy_market_btcusdc() -> StrategyMarket {
    StrategyMarket {
        base: "BTC".to_string(),
        quote: "USDC".to_string(),
        name: "BTCUSDC".to_string(),
        market_type: MarketType::Spot,
        exchange: ExchangeName::Binance,
        price_increment: dec!(0.01),
        min_provide_size: dec!(0.00001),
        min_qty_value: dec!(5),
        maker_fee: dec!(0.00075),
        maker_fee_f64: 0.00075,
        taker_fee: dec!(0.000712),
        qty_precision: 5,   //btc_fdusd_inf.base_asset_precision as u32,
        price_precision: 2, //btc_fdusd_inf.quote_precision as u32,
        market_info_db_id: None,
    }
}

//PriceFilter { min_price: 0.0001, max_price: 1000.0, tick_size: 0.0001 },
//LotSize { min_qty: 1.0, max_qty: 10000000.0, step_size: 1.0 }
pub fn strategy_market_tusdusdt() -> StrategyMarket {
    StrategyMarket {
        base: "TUSD".to_string(),
        quote: "USDT".to_string(),
        name: "TUSDUSDT".to_string(),
        market_type: MarketType::Spot,
        exchange: ExchangeName::Binance,
        price_increment: dec!(0.0001),
        min_provide_size: dec!(1),
        min_qty_value: dec!(5),
        maker_fee: dec!(0.0),
        maker_fee_f64: 0.0,
        taker_fee: dec!(0.0),
        qty_precision: 0,   //tusd_usdt_inf.base_asset_precision as u32,
        price_precision: 4, //tusd_usdt_inf.quote_precision as u32,
        market_info_db_id: None,
    }
}
//PriceFilter { min_price: 0.0001, max_price: 1000.0, tick_size: 0.0001 },
//LotSize { min_qty: 1.0, max_qty: 10000000.0, step_size: 1.0 }
pub fn strategy_market_fdusdusdt() -> StrategyMarket {
    StrategyMarket {
        base: "FDUSD".to_string(),
        quote: "USDT".to_string(),
        name: "FDUSDUSDT".to_string(),
        market_type: MarketType::Spot,
        exchange: ExchangeName::Binance,
        price_increment: dec!(0.0001),
        min_provide_size: dec!(1),
        min_qty_value: dec!(5),
        maker_fee: dec!(0.0),
        maker_fee_f64: 0.0,
        taker_fee: dec!(0.0),
        qty_precision: 0,   //fdusd_usdt_inf.base_asset_precision as u32,
        price_precision: 4, //fdusd_usdt_inf.quote_precision as u32,
        market_info_db_id: None,
    }
}

pub fn strategy_market_fdusdusdc() -> StrategyMarket {
    StrategyMarket {
        base: "FDUSD".to_string(),
        quote: "USDC".to_string(),
        name: "FDUSDUSDC".to_string(),
        market_type: MarketType::Spot,
        exchange: ExchangeName::Binance,
        price_increment: dec!(0.0001),
        min_provide_size: dec!(1),
        min_qty_value: dec!(5),
        maker_fee: dec!(0.0),
        maker_fee_f64: 0.0,
        taker_fee: dec!(0.0),
        qty_precision: 0,   //fdusd_usdt_inf.base_asset_precision as u32,
        price_precision: 4, //fdusd_usdt_inf.quote_precision as u32,
        market_info_db_id: None,
    }
}

pub fn strategy_market_solfdusd() -> StrategyMarket {
    StrategyMarket {
        base: "SOL".to_string(),
        quote: "FDUSD".to_string(),
        name: "SOLFDUSD".to_string(),
        market_type: MarketType::Spot,
        exchange: ExchangeName::Binance,
        price_increment: dec!(0.01),
        min_provide_size: dec!(0.001),
        min_qty_value: dec!(5),
        maker_fee: dec!(0.0),
        maker_fee_f64: 0.0,
        taker_fee: dec!(0.00075),
        qty_precision: 3,   //sol_fdusd_inf.base_asset_precision as u32,
        price_precision: 2, //sol_fdusd_inf.quote_precision as u32,
        market_info_db_id: None,
    }
}

pub fn strategy_market_linkfdusd() -> StrategyMarket {
    StrategyMarket {
        base: "LINK".to_string(),
        quote: "FDUSD".to_string(),
        name: "LINKFDUSD".to_string(),
        market_type: MarketType::Spot,
        exchange: ExchangeName::Binance,
        price_increment: dec!(0.01),
        min_provide_size: dec!(0.01),
        min_qty_value: dec!(5),
        maker_fee: dec!(0.0),
        maker_fee_f64: 0.0,
        taker_fee: dec!(0.00075),
        qty_precision: 2,   //sol_fdusd_inf.base_asset_precision as u32,
        price_precision: 2, //sol_fdusd_inf.quote_precision as u32,
        market_info_db_id: None,
    }
}

pub fn strategy_market_solusdc() -> StrategyMarket {
    StrategyMarket {
        base: "SOL".to_string(),
        quote: "USDC".to_string(),
        name: "SOLUSDC".to_string(),
        market_type: MarketType::Spot,
        exchange: ExchangeName::Binance,
        price_increment: dec!(0.01),
        min_provide_size: dec!(0.001),
        min_qty_value: dec!(5),
        maker_fee: dec!(0.00075),
        maker_fee_f64: 0.00075,
        taker_fee: dec!(0.000712),
        qty_precision: 3,   //sol_fdusd_inf.base_asset_precision as u32,
        price_precision: 2, //sol_fdusd_inf.quote_precision as u32,
        market_info_db_id: None,
    }
}

pub fn strategy_market_solusdt() -> StrategyMarket {
    StrategyMarket {
        base: "SOL".to_string(),
        quote: "USDT".to_string(),
        name: "SOLUSDT".to_string(),
        market_type: MarketType::Spot,
        exchange: ExchangeName::Binance,
        price_increment: dec!(0.01),
        min_provide_size: dec!(0.001),
        min_qty_value: dec!(5),
        maker_fee: dec!(0.000712),
        maker_fee_f64: 0.000712,
        taker_fee: dec!(0.000712),
        qty_precision: 3,   //sol_fdusd_inf.base_asset_precision as u32,
        price_precision: 2, //sol_fdusd_inf.quote_precision as u32,
        market_info_db_id: None,
    }
}

pub fn strategy_market_solusdc_perp() -> StrategyMarket {
    StrategyMarket {
        base: "SOL".to_string(),
        quote: "USDC".to_string(),
        name: "SOLUSDC".to_string(),
        market_type: MarketType::Perpetual,
        exchange: ExchangeName::Binance,
        price_increment: dec!(0.01),
        min_provide_size: dec!(0.04),
        min_qty_value: dec!(5),
        maker_fee: dec!(0.0),     //dec!(0.0002),
        maker_fee_f64: 0.0,       //0.0002,
        taker_fee: dec!(0.00036), //dec!(0.0005),
        qty_precision: 2,
        price_precision: 2, //sol_fdusd_inf.quote_precision as u32,
        market_info_db_id: None,
    }
}

pub fn strategy_market_solusdt_perp() -> StrategyMarket {
    StrategyMarket {
        base: "SOL".to_string(),
        quote: "USDT".to_string(),
        name: "SOLUSDT".to_string(),
        market_type: MarketType::Perpetual,
        exchange: ExchangeName::Binance,
        price_increment: dec!(0.01),
        min_provide_size: dec!(0.04),
        min_qty_value: dec!(5),
        maker_fee: dec!(0.0),     //dec!(0.0002),
        maker_fee_f64: 0.0,       //0.0002,
        taker_fee: dec!(0.00036), //dec!(0.0005),
        qty_precision: 2,
        price_precision: 2, //sol_fdusd_inf.quote_precision as u32,
        market_info_db_id: None,
    }
}

pub fn strategy_market_ethusdt_perp() -> StrategyMarket {
    StrategyMarket {
        base: "ETH".to_string(),
        quote: "USDT".to_string(),
        name: "ETHUSDT".to_string(),
        market_type: MarketType::Perpetual,
        exchange: ExchangeName::Binance,
        price_increment: dec!(0.01),
        min_provide_size: dec!(0.001),
        min_qty_value: dec!(5),
        maker_fee: dec!(0.0),
        maker_fee_f64: 0.0,
        taker_fee: dec!(0.00036),
        qty_precision: 3,
        price_precision: 2,
        market_info_db_id: None,
    }
}

pub fn strategy_market_btcusdt_perp() -> StrategyMarket {
    StrategyMarket {
        base: "BTC".to_string(),
        quote: "USDT".to_string(),
        name: "BTCUSDT".to_string(),
        market_type: MarketType::Perpetual,
        exchange: ExchangeName::Binance,
        price_increment: dec!(0.01),
        min_provide_size: dec!(0.00001),
        min_qty_value: dec!(5),
        maker_fee: dec!(0.00075),
        maker_fee_f64: 0.00075,
        taker_fee: dec!(0.00075), // with BNB rebate
        qty_precision: 5,         //btc_tusd_inf.base_asset_precision as u32,
        price_precision: 2,       //btc_tusd_inf.quote_precision as u32,
        market_info_db_id: None,
    }
}

impl ExtendBalance for AccountInformation {
    fn empty() -> Self where Self: Sized {
        Self {
            maker_commission: 0.0,
            taker_commission: 0.0,
            buyer_commission: 0.0,
            seller_commission: 0.0,
            can_trade: true,
            can_withdraw: true,
            can_deposit: true,
            update_time: 0,
            account_type: AccountType::Spot,
            balances: Vec::new(),
            permissions: Vec::new(),
        }
    }
    fn get_balance(&self, asset: &str) -> Option<Decimal> {
        self.balances
            .iter()
            .find(|&b| b.asset == asset)
            .and_then(|b| Decimal::from_f64(b.free))
    }

    fn format(&self) -> String {
        format!(
            "BTC:{:?} TUSD:{:?} FDUSD:{:?} USDT:{:?} USDC:{:?} SOL:{:?} BNB:{:?} BNFCR: {:?}",
            self.get_balance("BTC").unwrap_or_default(),
            self.get_balance("TUSD").unwrap_or_default(),
            self.get_balance("FDUSD").unwrap_or_default(),
            self.get_balance("USDT").unwrap_or_default(),
            self.get_balance("USDC").unwrap_or_default(),
            self.get_balance("SOL").unwrap_or_default(),
            self.get_balance("BNB").unwrap_or_default(),
            self.get_balance("BNFCR").unwrap_or_default(),
        )
    }

    fn update_asset(&mut self, asset: &str, new_balance: f64) {
        let mut found = false;
        for b in self.balances.iter_mut() {
            if b.asset == asset {
                b.free = new_balance;
                found = true;
                break;
            }
        }
        if !found {
            self.balances.push(Balance {
                asset: asset.to_string(),
                free: new_balance.to_f64().unwrap_or_default(),
                locked: 0.0,
            });
        }
    }
    fn update_balance(&mut self, balance: &crate::model::Balance) {
        self.balances
            .iter_mut()
            .find(|b| b.asset == balance.name)
            .map(|b| {
                b.free = balance.position.to_f64().unwrap_or_default();
            })
            .unwrap_or_else(|| {
                self.balances.push(Balance {
                    asset: balance.name.clone(),
                    free: balance.position.to_f64().unwrap_or_default(),
                    locked: 0.0,
                });
            });
    }

    // fn balances(&mut self) -> &mut Vec<Balance> {
    //     &mut self.balances
    // }
}


/// Struct for sending over channel and bela ble to log Serialized HftEvents
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BinanceChannelError {
    pub binance_content_error: Option<binance::errors::BinanceContentError>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
#[repr(i32)]
pub enum BinanceContentError {
    NewOrderRejected = -2010,
    CancelRejected = -2011,
    CancelReplaceFailed = -2022,
    QuantityHasTooMuchPrecision = -1111, // msg: "Parameter 'quantity' has too much precision."
    OrderValueTooSmall = -1013,          // msg: "Filter failure: NOTIONAL"
    // Remeber to update error_code() function as well (if adding new error code) -  TODO how to do this on compiler level?
    Other(i32) = 666,
}
impl BinanceContentError {
    pub fn to_i32(&self) -> i32 {
        match self {
            BinanceContentError::Other(code) => *code,
            _ => unsafe { *(self as *const Self as *const i32) }, // taken as advice from compiler, from https://doc.rust-lang.org/reference/items/enumerations.html#casting
        }
    }
}

impl BinanceChannelError {
    pub fn new(binance_error: binance::errors::BinanceContentError, error: Option<String>) -> Self {
        Self {
            binance_content_error: Some(binance_error),
            error,
        }
    }
    pub fn is_order_would_immediately_match_and_take(&self) -> bool {
        // can differentiate only based on msg

        if self.error_code().is_some_and(|e| {
            e == BinanceContentError::NewOrderRejected
                && self.error_msg() == "Order would immediately match and take."
        }) {
            return true;
        }
        false
    }

    pub fn binance_content_error_msg(&self) -> Option<&str> {
        self.binance_content_error.as_ref().map(|e| e.msg.as_str())
    }

    pub fn error_msg(&self) -> &str {
        self.binance_content_error_msg().unwrap_or_default()
    }

    pub fn binance_content_error_code(&self) -> Option<i32> {
        self.binance_content_error.as_ref().map(|e| e.code)
    }

    pub fn error_code(&self) -> Option<BinanceContentError> {
        let code = self.binance_content_error_code()?;
        match code {
            -2010 => Some(BinanceContentError::NewOrderRejected),
            -2011 => Some(BinanceContentError::CancelRejected),
            -2022 => Some(BinanceContentError::CancelReplaceFailed),
            -1013 => Some(BinanceContentError::OrderValueTooSmall),
            e => Some(BinanceContentError::Other(e)),
        }
    }
}

impl From<binance::errors::Error> for BinanceChannelError {
    fn from(binance_error: binance::errors::Error) -> Self {
        if let binance::errors::Error::BinanceError {
            response: binance_content_error,
        } = binance_error
        {
            Self {
                binance_content_error: Some(binance_content_error),
                error: None,
            }
        } else {
            Self {
                binance_content_error: None,
                error: Some(format!("{:?}", binance_error)),
            }
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlaceOrderUpdate {
    pub sent_at: u128,
    pub order_request: OrderRequest,
    pub result: Result<Transaction, BinanceChannelError>,
}

impl PlaceOrderUpdate {
    pub fn new(
        order_request: OrderRequest,
        result: Result<Transaction, binance::errors::Error>,
    ) -> Self {
        Self {
            sent_at: SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_millis(),
            order_request,
            result: result.map_err(|e| e.into()),
        }
    }
    pub fn market_name(&self) -> &str {
        &self.order_request.symbol
    }
}

pub type CancelReplaceResult = Result<OrderCanceledReplaced, BinanceChannelError>;
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum CombinedOrderUpdateEvent {
    PlaceOrderUpdate(PlaceOrderUpdate),
    UserStreamUpdate(OrderUpdate),
    OrderCanceled(OrderCanceled),
    CancelReplace(CancelReplaceRequest, CancelReplaceResult),
}


impl StrategyOrder for OrderUpdate {
    fn new_fake_filled(market_name: &str, side: StrategySide) -> Self {
        OrderUpdate {
            event_time: 1700582128436,
            symbol: market_name.to_string(),
            client_order_id: Some("14976568222375358655_1".to_string()),
            side: side.into(),
            order_type: OrderType::LimitMaker,
            time_in_force: TimeInForce::GTC,
            qty: 0.00027,
            price: 37090.34,
            stop_price: 0.0,
            iceberg_qty: 0.0,
            order_list_id: -1,
            origin_client_id: Some("".to_string()),
            execution_type: ExecutionType::Trade,
            current_order_status: OrderStatus::Filled,
            order_reject_reason: "NONE".to_string(),
            order_id: 3263327953,
            qty_last_executed: 5e-5,
            cumulative_filled_qty: 0.00027,
            last_executed_price: 37090.34,
            commission: 0.0,
            commission_asset: Some("BNB".to_string()),
            trade_order_time: 1700582128435,
            trade_id: 378205038,
            i_ignore: 0,
            is_order_on_the_book: false,
            is_buyer_maker: true,
            m_ignore: false,
            order_creation_time: 1700582093792,
            cumulative_quote_asset_transacted_qty: 10.0143918,
            last_quote_asset_transacted_qty: 1.854517,
            quote_order_qty: 0.0,
        }
    }

    fn new_empty(market_name: &str, side: StrategySide) -> Self {
        OrderUpdate {
            event_time: 0,
            symbol: market_name.to_string(),
            client_order_id: Some("0".to_string()),
            side: side.into(),
            order_type: OrderType::LimitMaker,
            time_in_force: TimeInForce::GTC,
            qty: 0.0,
            price: 0.0,
            stop_price: 0.0,
            iceberg_qty: 0.0,
            order_list_id: -1,
            origin_client_id: Some("".to_string()),
            execution_type: ExecutionType::Trade,
            current_order_status: OrderStatus::New,
            order_reject_reason: "NONE".to_string(),
            order_id: 0,
            qty_last_executed: 0.0,
            cumulative_filled_qty: 0.0,
            last_executed_price: 0.0,
            commission: 0.0,
            commission_asset: Some("".to_string()),
            trade_order_time: 0,
            trade_id: 0,
            i_ignore: 0,
            is_order_on_the_book: false,
            is_buyer_maker: true,
            m_ignore: false,
            order_creation_time: 0,
            cumulative_quote_asset_transacted_qty: 0.0,
            last_quote_asset_transacted_qty: 0.0,
            quote_order_qty: 0.0,
        }
    }

    fn market_name(&self) -> &str {
        &self.symbol
    }

    fn order_id(&self) -> OrderId {
        OrderId::from_i64(self.order_id)
    }

    fn creation_time(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        chrono::DateTime::from_timestamp_millis(self.order_creation_time)
    }

    fn trade_time(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        chrono::DateTime::from_timestamp_millis(self.trade_order_time as i64)
    }

    fn event_time(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        chrono::DateTime::from_timestamp_millis(self.event_time as i64)
    }

    fn price(&self) -> rust_decimal::Decimal {
        Decimal::from_f64(self.price).unwrap_or_default()
    }

    fn side(&self) -> StrategySide {
        self.side.into()
    }

    fn status(&self) -> StrategyOrderStatus {
        self.current_order_status.into()
    }

    fn size(&self) -> rust_decimal::Decimal {
        Decimal::from_f64(self.qty).unwrap_or_default()
    }

    fn cumulative_size(&self) -> rust_decimal::Decimal {
        Decimal::from_f64(self.cumulative_filled_qty).unwrap_or_default()
    }

    fn last_filled_size(&self) -> Decimal {
        Decimal::from_f64(self.qty_last_executed).unwrap_or_default()
    }

    fn cumulative_amount(&self) -> rust_decimal::Decimal {
        Decimal::from_f64(self.cumulative_quote_asset_transacted_qty).unwrap_or_default()
    }

    fn fee(&self) -> Decimal {
        Decimal::from_f64(self.commission).unwrap_or_default()
    }

    fn set_filled_size(&mut self, _filled: rust_decimal::Decimal) -> rust_decimal::Decimal {
        todo!()
    }

    fn add_filled_size(&mut self, _add: rust_decimal::Decimal) -> rust_decimal::Decimal {
        todo!()
    }

    fn remaining_size(&self) -> rust_decimal::Decimal {
        Decimal::from_f64(self.qty - self.cumulative_filled_qty).unwrap_or_default()
    }
    
    fn client_order_id(&self) -> Option<&str> {
        self.client_order_id.as_deref()
    }
}

impl OrderMergeChanges for OrderUpdate {
    fn merge_changes(&mut self, changes: &OrderUpdate) -> &OrderUpdate {
        if changes.order_id == self.order_id {
            *self = changes.clone();
        }
        self

        // no need to implement this, BNC returns qty_last_executed and cumulative_filled_qty in OrderUpdate
        // so simple clone solves the problem
        //todo!("BNC OrderUpdate merge_changes - use simple clone");
        /* if changes.order_id == self.order_id {
            self.cumulative_filled_qty = changes.cumulative_filled_qty;
            self.current_order_status = changes.current_order_status;
            self.qty_last_executed = changes.qty_last_executed;
            self.price = changes.price;
            self.qty = changes.qty;
            self.side = changes.side;
            self.event_time = changes.event_time;
            self.trade_id = changes.trade_id;
        } */
        //self
    }
}

impl StrategyTrade for TradeEvent {
    fn market_name(&self) -> &str {
        &self.symbol
    }

    fn id(&self) -> String {
        self.trade_id.to_string()
    }

    fn order_id(&self) -> Option<OrderId> {
        self.buyer_order_id.map(|id| OrderId::from_i64(id as i64))
    }

    fn price(&self) -> rust_decimal::Decimal {
        Decimal::from_str(&self.price).unwrap_or_default()
    }

    fn size(&self) -> rust_decimal::Decimal {
        Decimal::from_str(&self.qty).unwrap_or_default()
    }

    fn side(&self) -> Option<StrategySide> {
        match self.is_buyer_maker {
            true => Some(StrategySide::Sell), // if buyer is maker, then this trade is a sell for us
            false => Some(StrategySide::Buy), // if buyer is taker, then this trade is a buy for us
        }
    }

    fn fee(&self) -> rust_decimal::Decimal {
        panic!("not possible")
    }

    fn trade_time(&self) -> chrono::DateTime<Utc> {
        DateTime::from_timestamp_millis(self.trade_order_time as i64).unwrap()
    }

    fn set_trade_time(&mut self, time: chrono::DateTime<Utc>) -> chrono::DateTime<Utc> {
        self.trade_order_time = time.timestamp_millis() as u64;
        self.trade_time()
    }

    fn is_buyer_maker(&self) -> bool {
        self.is_buyer_maker
    }
}

pub trait DateTimeFromEventTime {
    fn event_time(&self) -> Option<DateTime<Utc>>;
    fn event_time_micro(&self) -> Option<DateTime<Utc>>;
}

impl DateTimeFromEventTime for OrderUpdate {
    fn event_time(&self) -> Option<DateTime<Utc>> {
        DateTime::from_timestamp_millis(self.event_time as i64)
    }
    fn event_time_micro(&self) -> Option<DateTime<Utc>> {
        DateTime::from_timestamp_micros(self.event_time as i64)
    }
}
impl DateTimeFromEventTime for TradeEvent {
    fn event_time(&self) -> Option<DateTime<Utc>> {
        DateTime::from_timestamp_millis(self.event_time as i64)
    }
    fn event_time_micro(&self) -> Option<DateTime<Utc>> {
        DateTime::from_timestamp_micros(self.event_time as i64)
    }
}
impl DateTimeFromEventTime for DepthOrderBookEvent {
    fn event_time(&self) -> Option<DateTime<Utc>> {
        DateTime::from_timestamp_millis(self.event_time as i64)
    }
    fn event_time_micro(&self) -> Option<DateTime<Utc>> {
        DateTime::from_timestamp_micros(self.event_time as i64)
    }
}

impl DateTimeFromEventTime for BookTickerEvent {
    fn event_time(&self) -> Option<DateTime<Utc>> {
        self.event_time
            .and_then(|et| DateTime::from_timestamp_millis(et as i64))
    }
    fn event_time_micro(&self) -> Option<DateTime<Utc>> {
        self.event_time
            .and_then(|et| DateTime::from_timestamp_micros(et as i64))
    }
}
