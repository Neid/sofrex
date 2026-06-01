use std::str::FromStr;
use std::sync::Arc;

use chrono::DateTime;
use mexc_pb::pb::websocket::PrivateOrdersV3Api;
use mexc_rs::spot::v3::enums::{OrderSide, OrderType, OrderStatus};
use mexc_rs::spot::ws::message::account_deals::AccountDealsMessage;
use mexc_rs::spot::ws::message::account_orders::{AccountOrdersMessage, OrderKind, StopLimitOrderState};
use mexc_rs::spot::ws::message::deals::{SpotDeal, SpotDealTradeType};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;

use crate::model::{ExchangeName, FlowSource, MarketType, OrderId, StrategyMarket, StrategyOrderStatus, StrategyOrderType, StrategySide};


impl From<crate::model::StrategySide> for OrderSide {
    fn from(side: crate::model::StrategySide) -> Self {
        match side {
            crate::model::StrategySide::Buy => OrderSide::Buy,
            crate::model::StrategySide::Sell => OrderSide::Sell,
        }
    }
}

impl From<OrderSide> for crate::model::StrategySide {
    fn from(side: OrderSide) -> Self {
        match side {
            OrderSide::Buy => crate::model::StrategySide::Buy,
            OrderSide::Sell => crate::model::StrategySide::Sell,
        }
    }
}

impl From<crate::model::StrategyOrderType> for OrderType {
    fn from(order_type: crate::model::StrategyOrderType) -> Self {
        match order_type {
            crate::model::StrategyOrderType::Limit => OrderType::Limit,
            crate::model::StrategyOrderType::Market => OrderType::Market,
            crate::model::StrategyOrderType::LimitMaker => OrderType::LimitMaker,
            // we use separate data structure for IOC and FOK
            //crate::model::StrategyTimeInForce::IOC => OrderType::ImmediateOrCancel,
            //crate::model::StrategyTimeInForce::FOK => OrderType::FillOrKill,
            other => unimplemented!("Missing Mexc OrderType conversion for {:?}", other),
        }
    }
}



impl From<OrderStatus> for crate::model::StrategyOrderStatus {
    fn from(status: OrderStatus) -> Self {
        match status {
            OrderStatus::New => crate::model::StrategyOrderStatus::New,
            OrderStatus::PartiallyFilled => crate::model::StrategyOrderStatus::PartialFill,
            OrderStatus::Filled => crate::model::StrategyOrderStatus::Filled,
            OrderStatus::Canceled => crate::model::StrategyOrderStatus::Canceled,
            OrderStatus::PartiallyCanceled => crate::model::StrategyOrderStatus::Canceled

        }
    }
}

impl From<StopLimitOrderState> for crate::model::StrategyOrderStatus {
    fn from(state: StopLimitOrderState) -> Self {
        match state {
            StopLimitOrderState::New => crate::model::StrategyOrderStatus::New,
            StopLimitOrderState::Canceled => crate::model::StrategyOrderStatus::Canceled,
            StopLimitOrderState::Executed => crate::model::StrategyOrderStatus::Filled,
            StopLimitOrderState::Failed => crate::model::StrategyOrderStatus::Rejected,
        }
    }
}

impl From<&AccountOrdersMessage> for crate::model::MmOrder {
    fn from(order: &AccountOrdersMessage) -> Self {

        match order {
            AccountOrdersMessage::LimitOrMarket(lomo) => {

                let order_type = match lomo.order_kind {
                    OrderKind::LimitOrder => crate::model::StrategyOrderType::Limit,
                    OrderKind::PostOnly => crate::model::StrategyOrderType::LimitMaker,
                    OrderKind::ImmediateOrCancel => unimplemented!("ImmediateOrCancel order type is not supported in Mexc"),
                    OrderKind::FillOrKill => unimplemented!("FillOrKill order type is not supported in Mexc"),
                    OrderKind::MarketOrder => crate::model::StrategyOrderType::Market,
                    OrderKind::StopLimit => crate::model::StrategyOrderType::StopLimit,
                };

                // It realy looks like string "C02__505979017439002624115"
                let order_id = OrderId::from_string(lomo.order_id.clone());
                crate::model::MmOrder {
                    market_name: lomo.symbol.clone(),
                    order_id,
                    client_order_id: Some(lomo.client_order_id.clone()),
                    price: lomo.price,
                    side: lomo.trade_type.into(),
                    status: lomo.status.into(),
                    size: lomo.quantity,
                    last_filled_size: lomo.cumulative_quantity,
                    cumulative_size: lomo.cumulative_quantity,
                    remaining_size: lomo.remain_quantity,
                    cumulative_amount: lomo.cumulative_amount,
                    fee: dec!(0.0), // Fee is not provided in the message
                    order_type,
                    time_in_force: None,
                    creation_time: Some(lomo.create_time),
                    trade_time: Some(lomo.timestamp),
                    event_time: Some(lomo.timestamp), // Assuming event time is the same as trade time
                    reduce_only: false,
                }
            },
            AccountOrdersMessage::StopLimit(slom) => {
                let order_type = match slom.order_kind {
                    OrderKind::StopLimit => crate::model::StrategyOrderType::StopLimit,
                    _ => unimplemented!("Only StopLimit order type is supported in Mexc"),
                };

                // It realy looks like string "C02__505979017439002624115"
                let order_id = OrderId::from_string(slom.order_id.clone());
                crate::model::MmOrder {
                    market_name: slom.symbol.clone(),
                    order_id,
                    client_order_id: None,
                    price: slom.price,
                    side: slom.trade_type.into(),
                    status: slom.state.into(),
                    size: slom.quantity,
                    last_filled_size: slom.quantity,
                    cumulative_size: slom.quantity,
                    remaining_size: dec!(0.0), // Remaining size is not provided in the message
                    cumulative_amount: slom.quantity * slom.price,
                    fee: dec!(0.0), // Fee is not provided in the message
                    order_type,
                    time_in_force: None,
                    creation_time: Some(slom.create_time),
                    trade_time: Some(slom.timestamp),
                    event_time: Some(slom.timestamp), // Assuming event time is the same as trade time
                    reduce_only: false,
                }
            },
        }
    }
}


fn ws_trade_type_to_strategy_side(trade_type: i32) -> StrategySide {
    match trade_type {
        1 => StrategySide::Buy,
        2 => StrategySide::Sell,
        _ => panic!("Unknown trade type: {}", trade_type),
    }
}
fn ws_order_type_to_strategy_order_type(order_type: i32) -> StrategyOrderType {
    match order_type {
        1 => StrategyOrderType::Limit,
        2 => StrategyOrderType::LimitMaker,
        3 => unimplemented!("ImmediateOrCancel is a separate time in force for us"),
        4 => unimplemented!("FillOrKill is a separate time in force for us"),
        5 => StrategyOrderType::Market,
        100 => StrategyOrderType::StopLimit,
        _ => panic!("Unknown order type: {}", order_type),
    }
}

//Order status: 1: Not traded, 2: Fully traded, 3: Partially traded, 4: Canceled, 5: Partially canceled
fn ws_order_status_to_strategy_order_status(order_status: i32) -> StrategyOrderStatus {
    match order_status {
        1 => StrategyOrderStatus::New,
        2 => StrategyOrderStatus::Filled,
        3 => StrategyOrderStatus::PartialFill,
        4 => StrategyOrderStatus::Canceled,
        5 => StrategyOrderStatus::Canceled,
        _ => panic!("Unknown order status: {}", order_status),
    }
}

impl From<PrivateOrdersV3Api> for crate::model::MmOrder {
    fn from(value: PrivateOrdersV3Api) -> Self {
        let create_time = DateTime::from_timestamp_millis(value.create_time).unwrap_or_default();
        crate::model::MmOrder {
            market_name: value.market.unwrap_or_default(),
            order_id: OrderId::from_str(&value.id),
            client_order_id: Some(value.client_id),
            price: Decimal::from_str(&value.price).unwrap_or_default(),
            side: ws_trade_type_to_strategy_side(value.trade_type),
            status: ws_order_status_to_strategy_order_status(value.status),
            size: Decimal::from_str(&value.quantity).unwrap_or_default(),
            last_filled_size: value.last_deal_quantity.map(|q| Decimal::from_str(&q).unwrap_or_default()).unwrap_or_default(),
            cumulative_size: Decimal::from_str(&value.cumulative_quantity).unwrap_or_default(),
            remaining_size: Decimal::from_str(&value.remain_quantity).unwrap_or_default(),
            cumulative_amount: Decimal::from_str(&value.cumulative_amount).unwrap_or_default(),
            fee: dec!(0.0), // Fee is not provided in the message
            order_type: ws_order_type_to_strategy_order_type(value.order_type),
            time_in_force: None,
            creation_time: Some(create_time),
            trade_time: None,
            event_time: Some(create_time), // Assuming event time is the same as trade time
            reduce_only: false,
        }
    }
}

impl From<&AccountDealsMessage> for crate::model::MmTrade {
    fn from(deal: &AccountDealsMessage) -> Self {
        // TODO what about deal.is_maker
        let is_buyer_maker = match deal.trade_type {
            OrderSide::Buy => false,
            OrderSide::Sell => true,
        };

        // It realy looks like string "C02__505979017439002624115"
        let order_id = OrderId::from_string(deal.order_id.clone());
        crate::model::MmTrade {
            market_name: Arc::from(deal.asset.as_str()),
            id: deal.trade_id.clone(),
            order_id: Some(order_id),
            price: deal.price,
            size: deal.quantity,
            side: Some(deal.trade_type.into()),
            fee: deal.commission_fee,
            fee_currency: Some(Arc::from(deal.commission_asset.as_str())),
            time: deal.trade_time,
            is_buyer_maker,
            flow_source: FlowSource::SelfTrade,
        }
    }
}

// Can't implement this because of the lifetime issue with `&str`
// impl From<crate::model::MmOrder> for OrderParams<'_> {
//     fn from(order: crate::model::MmOrder) -> Self {
//         OrderParams {
//             symbol: &order.market_name,
//             side: order.side.into(),
//             order_type: order.order_type.into(),
//             quantity: Some(order.size),
//             quote_order_quantity: None,
//             price: Some(order.price),
//             new_client_order_id: order.client_order_id.as_deref(),
//         }
//     }
// }


impl From<SpotDeal> for crate::model::MmTrade {
    fn from(deal: SpotDeal) -> Self {
        let is_buyer_maker = match deal.trade_type {
                SpotDealTradeType::Buy => false,
                SpotDealTradeType::Sell => true,
                SpotDealTradeType::Unknown(other) => unimplemented!(
                    "Unknown trade type in Mexc SpotDeal: {}",
                    other
                ),
        };

        crate::model::MmTrade {
            market_name: Arc::from(deal.symbol.as_str()),
            // Assuming `id` is a unique identifier for the trade, here we use the timestamp in milliseconds, because nothing else is provided
            id: deal.timestamp.timestamp_millis().to_string(),
            order_id: None,
            price: deal.price,
            size: deal.quantity,
            side: Some(match deal.trade_type {
                SpotDealTradeType::Buy => crate::model::StrategySide::Buy,
                SpotDealTradeType::Sell => crate::model::StrategySide::Sell,
                SpotDealTradeType::Unknown(other) => unimplemented!(
                    "Unknown trade type in Mexc SpotDeal: {}",
                    other
                ),
            }),
            fee: dec!(0.0),
            fee_currency: None,
            time: deal.timestamp,
            is_buyer_maker,
            flow_source: FlowSource::Market,
        }
    }
}

pub fn strategy_market_mexc_fut_solusdt() -> StrategyMarket {
    let mut market = StrategyMarket::new_fut(ExchangeName::Mexc, "SOLUSDT", "SOL", "USDT");
    market.price_increment = dec!(0.01);
    market.min_provide_size = dec!(0.01);
    market.min_qty_value = dec!(1);
    market.maker_fee = dec!(0.0);
    market.maker_fee_f64 = 0.0;
    market.taker_fee = dec!(0.00008);
    market.qty_precision = 2;
    market.price_precision = 2;
    market
}

pub fn strategy_market_mexc_fut_btcusdt() -> StrategyMarket {
    let mut market = StrategyMarket::new_fut(ExchangeName::Mexc, "BTCUSDT", "BTC", "USDT");
    market.price_increment = dec!(0.01);
    market.min_provide_size = dec!(0.01);
    market.min_qty_value = dec!(1);
    market.maker_fee = dec!(0.0);
    market.maker_fee_f64 = 0.0;
    market.taker_fee = dec!(0.00008);
    market.qty_precision = 2;
    market.price_precision = 2;
    market
}

pub fn strategy_market_mexc_spot_btcusdt() -> StrategyMarket {
    StrategyMarket {
        base: "BTC".to_string(),
        quote: "USDT".to_string(),
        name: "BTCUSDT".to_string(),
        market_type: MarketType::Spot,
        exchange: ExchangeName::Mexc,
        price_increment: dec!(0.01),
        min_provide_size: dec!(0.01),
        min_qty_value: dec!(1),
        maker_fee: dec!(0.0),
        maker_fee_f64: 0.00,
        taker_fee: dec!(0.0),
        qty_precision: 2,   //sol_fdusd_inf.base_asset_precision as u32,
        price_precision: 2, //sol_fdusd_inf.quote_precision as u32,
        market_info_db_id: None,
    }
}


pub fn strategy_market_mexc_spot_solusdt() -> StrategyMarket {
    StrategyMarket {
        base: "SOL".to_string(),
        quote: "USDT".to_string(),
        name: "SOLUSDT".to_string(),
        market_type: MarketType::Spot,
        exchange: ExchangeName::Mexc,
        price_increment: dec!(0.01),
        min_provide_size: dec!(0.01),
        min_qty_value: dec!(1),
        maker_fee: dec!(0.0),
        maker_fee_f64: 0.00,
        taker_fee: dec!(0.0),
        qty_precision: 2,   //sol_fdusd_inf.base_asset_precision as u32,
        price_precision: 2, //sol_fdusd_inf.quote_precision as u32,
        market_info_db_id: None,
    }
}

pub fn strategy_market_mexc_spot_ethusdt() -> StrategyMarket {
    StrategyMarket {
        base: "ETH".to_string(),
        quote: "USDT".to_string(),
        name: "ETHUSDT".to_string(),
        market_type: MarketType::Spot,
        exchange: ExchangeName::Mexc,
        price_increment: dec!(0.01),
        min_provide_size: dec!(0.0001),
        min_qty_value: dec!(1),
        maker_fee: dec!(0.0),
        maker_fee_f64: 0.00,
        taker_fee: dec!(0.0),
        qty_precision: 5,
        price_precision: 2,
        market_info_db_id: None,
    }
}

pub fn strategy_market_mexc_spot_solusdc() -> StrategyMarket {
    StrategyMarket {
        base: "SOL".to_string(),
        quote: "USDC".to_string(),
        name: "SOLUSDC".to_string(),
        market_type: MarketType::Spot,
        exchange: ExchangeName::Mexc,
        price_increment: dec!(0.01),
        min_provide_size: dec!(0.01),
        min_qty_value: dec!(1),
        maker_fee: dec!(0.0),
        maker_fee_f64: 0.00,
        taker_fee: dec!(0.0),
        qty_precision: 2,   //sol_fdusd_inf.base_asset_precision as u32,
        price_precision: 2, //sol_fdusd_inf.quote_precision as u32,
        market_info_db_id: None,
    }
}