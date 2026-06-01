

use entity::mm_order;
use sea_orm::Set;
use entity::sea_orm_active_enums::*;

use crate::model::MmOrder;


impl From<crate::model::StrategyOrderStatus> for StrategyOrderStatus {
    fn from(status: crate::model::StrategyOrderStatus) -> Self {
        match status {
            crate::model::StrategyOrderStatus::New => StrategyOrderStatus::New,
            crate::model::StrategyOrderStatus::PartialFill => StrategyOrderStatus::PartiallyFilled,
            crate::model::StrategyOrderStatus::Filled => StrategyOrderStatus::Filled,
            crate::model::StrategyOrderStatus::Canceled => StrategyOrderStatus::Canceled,
            //crate::model::StrategyOrderStatus::Canceled => StrategyOrderStatus::PendingCancel,
            crate::model::StrategyOrderStatus::Rejected => StrategyOrderStatus::Rejected,
            crate::model::StrategyOrderStatus::Expired => StrategyOrderStatus::Expired,
            //crate::model::StrategyOrderStatus::Filled => StrategyOrderStatus::Trade,
            crate::model::StrategyOrderStatus::Open => StrategyOrderStatus::New,
            crate::model::StrategyOrderStatus::Closed => StrategyOrderStatus::Filled,
            crate::model::StrategyOrderStatus::Unknown => unimplemented!("Unknown order status is not supported in StrategyOrderStatus"),
        }
    }
}

impl From<crate::model::StrategySide> for StrategySide {
    fn from(side: crate::model::StrategySide) -> Self {
        match side {
            crate::model::StrategySide::Buy => StrategySide::Buy,
            crate::model::StrategySide::Sell => StrategySide::Sell,
        }
    }
}
impl From<crate::model::StrategyOrderType> for StrategyOrderType {
    fn from(order_type: crate::model::StrategyOrderType) -> Self {
        match order_type {
            crate::model::StrategyOrderType::Limit => StrategyOrderType::Limit,
            crate::model::StrategyOrderType::Market => StrategyOrderType::Market,
            crate::model::StrategyOrderType::Stop => StrategyOrderType::StopLoss,
            crate::model::StrategyOrderType::StopLimit => StrategyOrderType::StopLossLimit,
            crate::model::StrategyOrderType::TakeProfit => StrategyOrderType::TakeProfit,
            crate::model::StrategyOrderType::TakeProfitLimit => StrategyOrderType::TakeProfitLimit,
            crate::model::StrategyOrderType::LimitMaker => StrategyOrderType::LimitMaker,
            crate::model::StrategyOrderType::Other => StrategyOrderType::Other,
            crate::model::StrategyOrderType::Trail => unimplemented!("Trail order type is not supported in StrategyOrderType"),
            crate::model::StrategyOrderType::TrailLimit => unimplemented!("TrailLimit order type is not supported in StrategyOrderType"),
        }
    }
}

impl From<crate::model::StrategyTimeInForce> for StrategyTimeInForce {
    fn from(time_in_force: crate::model::StrategyTimeInForce) -> Self {
        match time_in_force {
            crate::model::StrategyTimeInForce::FOK => StrategyTimeInForce::Fok,
            crate::model::StrategyTimeInForce::IOC => StrategyTimeInForce::Ioc,
            crate::model::StrategyTimeInForce::GTC => StrategyTimeInForce::Gtc,
            crate::model::StrategyTimeInForce::GTT => StrategyTimeInForce::Gtt,
            crate::model::StrategyTimeInForce::PO => StrategyTimeInForce::Po,
        }
    }
}

impl From<crate::model::MarketType> for entity::sea_orm_active_enums::MarketType {
    fn from(market_type: crate::model::MarketType) -> Self {
        match market_type {
            crate::model::MarketType::Spot => MarketType::Spot,
            crate::model::MarketType::Perpetual => MarketType::Perpetual,
        }
    }
}

impl From<crate::model::ExchangeName> for entity::sea_orm_active_enums::Exchange {
    fn from(exchange_name: crate::model::ExchangeName) -> Self {
        match exchange_name {
            crate::model::ExchangeName::IB => unimplemented!("InteractiveBrokers is not yet supported in Exchange enum"),
            crate::model::ExchangeName::Binance => Exchange::Binance,
            crate::model::ExchangeName::Kucoin => Exchange::KuCoin,
            crate::model::ExchangeName::Mexc => Exchange::Mexc,
            crate::model::ExchangeName::Hyperliquid => Exchange::Hyperliquid,
            crate::model::ExchangeName::Bitget => unimplemented!("Bitget is not yet supported in Exchange enum"),
        }
    }
}


impl From<MmOrder> for mm_order::ActiveModel {
    fn from(mm_order: MmOrder) -> Self {

        Self {
            //id: Set(mm_order.id),
            market_name: Set(mm_order.market_name),
            market_info_id: Set(None), //Set(mm_order.market_info_id),
            order_id: Set(mm_order.order_id.to_string()),
            client_order_id: Set(mm_order.client_order_id.unwrap_or_default()),
            price: Set(mm_order.price),
            side: Set(mm_order.side.into()),
            status: Set(mm_order.status.into()),
            size: Set(mm_order.size),
            // mm_order.filled_size is the TOTAL filled to date.
            // MmOrder::last_filled_size is the size of the most recent
            // fill chunk (zero for orderUpdates path); the total lives
            // in cumulative_size.  Was previously mapped from
            // last_filled_size and produced filled_size=0 for fully-
            // filled orders received via orderUpdates.
            filled_size: Set(mm_order.cumulative_size),
            remaining_size: Set(mm_order.remaining_size),
            fee: Set(mm_order.fee),
            order_type: Set(mm_order.order_type.into()),
            time_in_force: Set(mm_order.time_in_force.map(|t| t.into())),
            creation_time: Set(mm_order.creation_time.map(|t| t.naive_utc())),
            trade_time: Set(mm_order.trade_time.map(|t| t.naive_utc())),
            .. Default::default() // This is to ensure all fields are set, even if not used
        }
    }
}


