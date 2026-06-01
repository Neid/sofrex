
use std::str::FromStr;

use sea_orm::Set;
use sea_orm::prelude::Decimal;
use num::FromPrimitive;


use crate::order_request;
use crate::order_update;
use crate::sea_orm_active_enums::*;
use super::ArbtIdCounter;


impl From<binance::rest_model::OrderSide> for OrderSide {
    fn from(order_side: binance::rest_model::OrderSide) -> Self {
        match order_side {
            binance::rest_model::OrderSide::Buy => OrderSide::Buy,
            binance::rest_model::OrderSide::Sell => OrderSide::Sell,
        }
    }
}

impl From<binance::rest_model::OrderType> for OrderType {
    fn from(order_type: binance::rest_model::OrderType) -> Self {
        match order_type {
            binance::rest_model::OrderType::Limit => OrderType::Limit,
            binance::rest_model::OrderType::Market => OrderType::Market,
            binance::rest_model::OrderType::StopLoss => OrderType::StopLoss,
            binance::rest_model::OrderType::StopLossLimit => OrderType::StopLossLimit,
            binance::rest_model::OrderType::TakeProfit => OrderType::TakeProfit,
            binance::rest_model::OrderType::TakeProfitLimit => OrderType::TakeProfitLimit,
            binance::rest_model::OrderType::LimitMaker => OrderType::LimitMaker,
            binance::rest_model::OrderType::Other => OrderType::Other,
        }
    }
}

impl From<binance::rest_model::OrderStatus> for OrderStatus {
    fn from(order_status: binance::rest_model::OrderStatus) -> Self {
        match order_status {
            binance::rest_model::OrderStatus::New => OrderStatus::New,
            binance::rest_model::OrderStatus::PartiallyFilled => OrderStatus::PartiallyFilled,
            binance::rest_model::OrderStatus::Filled => OrderStatus::Filled,
            binance::rest_model::OrderStatus::Canceled => OrderStatus::Canceled,
            binance::rest_model::OrderStatus::PendingCancel => OrderStatus::PendingCancel,
            binance::rest_model::OrderStatus::Rejected => OrderStatus::Rejected,
            binance::rest_model::OrderStatus::Expired => OrderStatus::Expired,
            binance::rest_model::OrderStatus::ExpiredInMatch => OrderStatus::Expired,
        }
    }
}

impl From<binance::rest_model::OrderResponse> for OrderResponse {
    fn from(order_response: binance::rest_model::OrderResponse) -> Self {
        match order_response {
            binance::rest_model::OrderResponse::Ack => OrderResponse::Ack,
            binance::rest_model::OrderResponse::Result => OrderResponse::Result,
            binance::rest_model::OrderResponse::Full => OrderResponse::Full,
            binance::rest_model::OrderResponse::Other => OrderResponse::Other,
        }
    }
}

impl From<binance::rest_model::TimeInForce> for TimeInForce {
    fn from(time_in_force: binance::rest_model::TimeInForce) -> Self {
        match time_in_force {
            binance::rest_model::TimeInForce::GTC => TimeInForce::Gtc,
            binance::rest_model::TimeInForce::IOC => TimeInForce::Ioc,
            binance::rest_model::TimeInForce::FOK => TimeInForce::Fok,
            binance::rest_model::TimeInForce::GTX => TimeInForce::Gtx,
            binance::rest_model::TimeInForce::Other => TimeInForce::Other,
        }
    }
}

impl From<binance::rest_model::ExecutionType> for ExecutionType {
    fn from(execution_type: binance::rest_model::ExecutionType) -> Self {
        match execution_type {
            binance::rest_model::ExecutionType::New => ExecutionType::New,
            binance::rest_model::ExecutionType::Trade => ExecutionType::Trade,
            binance::rest_model::ExecutionType::Canceled => ExecutionType::Canceled,
            binance::rest_model::ExecutionType::Replaced => ExecutionType::Replaced,
            binance::rest_model::ExecutionType::Rejected => ExecutionType::Rejected,
            binance::rest_model::ExecutionType::Expired => ExecutionType::Expired,
            binance::rest_model::ExecutionType::TradePrevention => ExecutionType::TradePrevention,
        }
    }
}

impl From<binance::account::OrderRequest> for order_request::ActiveModel {
    fn from(order_request: binance::account::OrderRequest) -> Self {

        let arbt_id_counter = order_request.new_client_order_id.as_ref().and_then(|str| ArbtIdCounter::from_str(str).ok());
        let mut ret = Self {
            //id: 0,
            //arbt_id: 0,
            //arbt_id_counter: 0,
            symbol: Set(order_request.symbol),
            order_side: Set(order_request.side.into()),
            order_type: Set(order_request.order_type.into()),
            time_in_force: Set(order_request.time_in_force.map(|t| t.into())),
            quantity: Set(order_request.quantity.map(|q| Decimal::from_f64(q).unwrap_or_default())),
            quote_order_qty: Set(order_request.quote_order_qty.map(|q| Decimal::from_f64(q).unwrap_or_default())),
            price: Set(order_request.price.map(|p| Decimal::from_f64(p).unwrap_or_default())),
            new_client_order_id: Set(order_request.new_client_order_id),
            stop_price: Set(order_request.stop_price.map(|p| Decimal::from_f64(p).unwrap_or_default())),
            iceberg_qty: Set(order_request.iceberg_qty.map(|q| Decimal::from_f64(q).unwrap_or_default())),
            new_order_resp_type: Set(order_request.new_order_resp_type.map(|t| t.into())),
            recv_window: Set(order_request.recv_window.map(|r| r as i32)),
            ..Default::default()
        };


        if let Some(arbt_id_counter) = arbt_id_counter {
            ret.arbt_id = Set(Some(arbt_id_counter.arbt_id as i32));
            ret.arbt_id_counter = Set(Some(arbt_id_counter.counter as i32));
        }
        ret
    }

}

impl From<binance::ws_model::OrderUpdate> for order_update::ActiveModel {
    fn from(order_update: binance::ws_model::OrderUpdate) -> Self {

        //let arbt_id_counter = order_update.client_order_id.as_ref().and_then(|str| ArbtIdCounter::from_str(str).ok());
        let arbt_id_counter: Option<ArbtIdCounter> = None;

        let mut ret = Self {
            event_time: Set(order_update.event_time as i64),
            symbol: Set(order_update.symbol),
            client_order_id: Set(order_update.client_order_id),
            order_side: Set(order_update.side.into()),
            order_type: Set(order_update.order_type.into()),
            time_in_force: Set(order_update.time_in_force.into()),
            qty: Set(Decimal::from_f64(order_update.qty).unwrap_or_default()),
            price: Set(Decimal::from_f64(order_update.price).unwrap_or_default()),
            stop_price: Set(Decimal::from_f64(order_update.stop_price).unwrap_or_default()),
            iceberg_qty: Set(Decimal::from_f64(order_update.iceberg_qty).unwrap_or_default()),
            order_list_id: Set(order_update.order_list_id as i32),
            origin_client_id: Set(order_update.origin_client_id),
            execution_type: Set(order_update.execution_type.into()),
            current_order_status: Set(order_update.current_order_status.into()),
            order_reject_reason: Set(order_update.order_reject_reason),
            order_id: Set(order_update.order_id),
            qty_last_executed: Set(Decimal::from_f64(order_update.qty_last_executed).unwrap_or_default()),
            cumulative_filled_qty: Set(Decimal::from_f64(order_update.cumulative_filled_qty).unwrap_or_default()),
            last_executed_price: Set(Decimal::from_f64(order_update.last_executed_price).unwrap_or_default()),
            commission: Set(Decimal::from_f64(order_update.commission).unwrap_or_default()),
            commission_asset: Set(order_update.commission_asset),
            trade_order_time: Set(order_update.trade_order_time as i64),
            trade_id: Set(order_update.trade_id as i32),
            i_ignore: Set(order_update.i_ignore as i32),
            is_order_on_the_book: Set(order_update.is_order_on_the_book),
            is_buyer_maker: Set(order_update.is_buyer_maker),
            m_ignore: Set(order_update.m_ignore),
            order_creation_time: Set(order_update.order_creation_time),
            cumulative_quote_asset_transacted_qty: Set(Decimal::from_f64(order_update.cumulative_quote_asset_transacted_qty).unwrap_or_default()),
            last_quote_asset_transacted_qty: Set(Decimal::from_f64(order_update.last_quote_asset_transacted_qty).unwrap_or_default()),
            quote_order_qty: Set(Decimal::from_f64(order_update.quote_order_qty).unwrap_or_default()),
            ..Default::default()
        };

        if let Some(arbt_id_counter) = arbt_id_counter {
            ret.arbt_id = Set(Some(arbt_id_counter.arbt_id as i32));
            ret.arbt_id_counter = Set(Some(arbt_id_counter.counter as i32));
        }
        ret
    }
}

