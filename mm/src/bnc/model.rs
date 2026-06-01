use binance::{account::{CancelReplaceRequest, OrderCancellation, OrderRequest}, futures::{rest_model::{OrderType, PositionSide, WorkingType}, ws_model::PriceMatch}, rest_model::{OrderSide, TimeInForce}};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct WsPerpRequest<T: Default> {
    pub id: String,
    pub method: String,
    pub params: T,
}

impl<T: Default> Default for WsPerpRequest<T> {
    fn default() -> Self {
        Self {
            id: Uuid::now_v7().to_string(),
            method: "".to_string(),
            params: T::default(),
        }
    }
}

#[derive(Debug, Serialize, Deserialize, Clone)]
#[serde(rename_all = "camelCase")]
pub struct WsPerpEmpty {
    pub api_key: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub signature: Option<String>,
    pub timestamp: i64,
}

impl Default for WsPerpEmpty {
    fn default() -> Self {
        Self {
            api_key: "".to_string(),
            signature: None,
            timestamp: Utc::now().timestamp_millis(),
        }
    }
}

#[derive(Debug, Serialize, Deserialize, Clone, Default)]
#[serde(rename_all = "camelCase")]
pub struct WsPerpOrderPlace {
    // fields must be sorted alphabetically
    pub api_key: String,
    pub close_position: Option<bool>,
    pub new_order_resp_type: NewOrderRespType,
    #[serde(rename = "type")]
    pub order_type: OrderType,
    pub price: f64,
    pub quantity: f64,
    pub recv_window: Option<u64>,
    pub reduce_only: Option<bool>,
    pub side: OrderSide,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub signature: Option<String>,
    pub stop_price: Option<f64>,
    pub symbol: String,
    pub time_in_force: Option<TimeInForce>,
    pub timestamp: i64,
    pub working_type: Option<WorkingType>,
}

impl TryFrom<OrderRequest> for WsPerpOrderPlace {
    type Error = anyhow::Error;

    fn try_from(order: OrderRequest) -> Result<Self, Self::Error> {
        Ok(Self {
            api_key: "".to_string(),
            signature: None,
            price: order.price.ok_or(anyhow::anyhow!("price is required"))?,
            quantity: order.quantity.ok_or(anyhow::anyhow!("quantity is required"))?,
            recv_window: order.recv_window,
            side: order.side,
            symbol: order.symbol,
            time_in_force: order.time_in_force,
            timestamp: Utc::now().timestamp_millis(),
            order_type: order.order_type.futures_order_type(),
            new_order_resp_type: NewOrderRespType::RESULT,
            reduce_only: None,
            close_position: None,
            stop_price: order.stop_price,
            working_type: None,
        })
    }
}

#[derive(Debug, Default, Serialize, Deserialize, Clone, PartialEq)]
#[serde(rename_all = "UPPERCASE")]
pub enum NewOrderRespType {
    #[default]
    ACK,
    RESULT,
    //FULL
}

#[derive(Debug, Serialize, Deserialize, Clone, Default)]
#[serde(rename_all = "camelCase")]
pub struct WsPerpOrderModify {
    pub api_key: String,
    pub order_id: i64,
    pub orig_type: OrderType,
    pub position_side: Option<PositionSide>,
    pub price_match: Option<PriceMatch>,
    pub price: f64,
    pub quantity: f64,
    pub side: OrderSide,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub signature: Option<String>,
    pub symbol: String,
    pub timestamp: i64,
}

trait FromRestOrderTypeToFuturesOrderType {
    fn futures_order_type(&self) -> binance::futures::rest_model::OrderType;
}
impl FromRestOrderTypeToFuturesOrderType for binance::rest_model::OrderType {
    fn futures_order_type(&self) -> binance::futures::rest_model::OrderType {
        match self {
            binance::rest_model::OrderType::Limit => binance::futures::rest_model::OrderType::Limit,
            binance::rest_model::OrderType::Market => binance::futures::rest_model::OrderType::Market,
            binance::rest_model::OrderType::StopLoss => binance::futures::rest_model::OrderType::StopMarket,
            binance::rest_model::OrderType::StopLossLimit => binance::futures::rest_model::OrderType::Stop,
            binance::rest_model::OrderType::TakeProfit => binance::futures::rest_model::OrderType::TakeProfitMarket,
            binance::rest_model::OrderType::TakeProfitLimit => binance::futures::rest_model::OrderType::TakeProfit,
            binance::rest_model::OrderType::LimitMaker => binance::futures::rest_model::OrderType::Limit,
            binance::rest_model::OrderType::Other => todo!("Handle other order types"),
        }
    }
}

impl TryFrom<CancelReplaceRequest> for WsPerpOrderModify {
    type Error = anyhow::Error;
    
    fn try_from(value: CancelReplaceRequest) -> Result<Self, Self::Error> {
        Ok(Self {
            symbol: value.symbol,
            order_id: value.cancel_order_id.ok_or(anyhow::anyhow!("order_id is required"))?,
            orig_type: value.order_type.futures_order_type(),
            position_side: None,
            price: value.price.ok_or(anyhow::anyhow!("price is required"))?,
            price_match: None,
            quantity: value.quantity.ok_or(anyhow::anyhow!("quantity is required"))?,
            side: value.side,
            timestamp: Utc::now().timestamp_millis(),
            ..Default::default()
        })
    }

}

#[derive(Debug, Serialize, Deserialize, Clone, Default)]
#[serde(rename_all = "camelCase")]
pub struct WsPerpOrderCancel {
    pub api_key: String,
    pub order_id: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub signature: Option<String>,
    pub symbol: String,
    pub timestamp: i64,
}


impl TryFrom<OrderCancellation> for WsPerpOrderCancel {
    type Error = anyhow::Error;

    fn try_from(value: OrderCancellation) -> Result<Self, Self::Error> {
        Ok(Self {
            api_key: "".to_string(),
            signature: None,
            symbol: value.symbol,
            order_id: value.order_id.ok_or(anyhow::anyhow!("order_id is required"))?,
            timestamp: Utc::now().timestamp_millis(),
        })
    }
}

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
#[serde(untagged)]
pub enum WsPerpResponse {
    AccountBalance(WsPerpResult<WsPerpAccountResponse>),
    Order(WsPerpResult<WsPerpOrderResponse>),
    OrderCancel(WsPerpResult<WsPerpOrderCancelResponse>),
    OrderModify(WsPerpResult<WsPerpOrderModifyResponse>),
    Error(WsPerpErrorResponse)
}

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct WsPerpResult<T> {
    pub id: String,
    pub status: i32,
    pub result: Vec<T>,
    pub rate_limits: Vec<WsRateLimit>,
}

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct WsRateLimit {
    pub rate_limit_type: String,
    pub interval: String,
    pub interval_num: i32,
    pub limit: i32,
    pub count: i32,
}


#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct WsPerpErrorResponse {
    pub id: u32,
    pub status: i32,
    pub error: WsPerpError
}

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct WsPerpError {
    pub code: i32,
    pub message: String,
}

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct WsPerpAccountResponse {
    pub account_alias: String,
    pub asset: String,
    pub balance: String,
    pub cross_wallet_balance: String,
    pub cross_un_pnl: String,
    pub available_balance: String,
    pub max_withdraw_amount: String,
    pub margin_available: bool,
    pub update_time: i64,
}


#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct WsPerpOrderResponse {
    pub order_id: u64,
    pub symbol: String,
    pub status: String,
    pub client_order_id: String,
    pub price: String,
    pub avg_price: String,
    pub orig_qty: String,
    pub executed_qty: String,
    pub cum_qty: String,
    pub cum_quote: String,
    pub time_in_force: String,
    pub order_type: String,
    pub reduce_only: bool,
    pub close_position: bool,
    pub side: String,
    pub position_side: String,
    pub stop_price: String,
    pub working_type: String,
    pub price_protect: bool,
    pub orig_type: String,
    pub price_match: String,
    pub self_trade_prevention_mode: String,
    pub good_till_date: i64,
    pub update_time: i64
}

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct WsPerpOrderCancelResponse { 
    pub client_order_id: Option<String>,
    pub cum_qty: String,
    pub cum_quote: String,
    pub executed_qty: String,
    pub order_id: u64,
    pub orig_qty: String,
    pub orig_type: String,
    pub price: String,
    pub reduce_only: bool,
    pub side: String,
    pub position_side: String,
    pub status: String,
    pub stop_price: String,
    pub close_position: bool,
    pub symbol: String,
    pub time_in_force: String,
    #[serde(rename = "type")]
    pub order_type: String,
    pub activate_price: String,
    pub price_rate: String,
    pub update_time: i64,
    pub working_type: String,
    pub price_protect: bool,
    pub price_match: String,
    pub self_trade_prevention_mode: String,
    pub good_till_date: i64,
}

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct WsPerpOrderModifyResponse {
    // "orderId": 328971409,
    //     "symbol": "BTCUSDT",
    //     "status": "NEW",
    //     "clientOrderId": "xGHfltUMExx0TbQstQQfRX",
    //     "price": "43769.10",
    //     "avgPrice": "0.00",
    //     "origQty": "0.110",
    //     "executedQty": "0.000",
    //     "cumQty": "0.000",
    //     "cumQuote": "0.00000",
    //     "timeInForce": "GTC",
    //     "type": "LIMIT",
    //     "reduceOnly": false,
    //     "closePosition": false,
    //     "side": "SELL",
    //     "positionSide": "SHORT",
    //     "stopPrice": "0.00",
    //     "workingType": "CONTRACT_PRICE",
    //     "priceProtect": false,
    //     "origType": "LIMIT",
    //     "priceMatch": "NONE",
    //     "selfTradePreventionMode": "NONE",
    //     "goodTillDate": 0,
    //     "updateTime": 1703426756190
}