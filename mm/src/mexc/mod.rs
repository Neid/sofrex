use std::str::FromStr;
use std::sync::{Arc, atomic::{AtomicBool, Ordering}};
use crate::log_channel_capacity;
use crate::model::{Balance, BestBook, BlockingExchangeStreams, ExchangeCommunication, ExchangeDatabase, ExchangeName, ExchangeStreams, ExtendBalance, FlowSource, MmCommand, MmOrder, MmOrderCancel, MmOrderCancelResult, MmPlacingOrderError, MmTrade, OrderId, StrategyMarket, StrategyOrderStatus};
use crossbeam_channel::Sender as CrossbeamSender;
use prost::Message as ProstMessage;
use tungstenite::{Message as WsMessage, WebSocket, connect as ws_connect, stream::MaybeTlsStream};
use mexc_pb::pb::websocket::PushDataV3ApiWrapper;
use url::Url;

use chrono::{DateTime, Utc};
use futures::StreamExt;
use mexc_rs::spot::v3::book_ticker::BookTickerParams;
use mexc_rs::spot::ws::auth::WebsocketAuth;
use mexc_rs::spot::ws::stream::Stream;
use mexc_rs::spot::ws::subscribe::{Subscribe, SubscribeParams};
use mexc_rs::spot::ws::topic::{DealsTopic, DepthTopic, Topic};
use mexc_rs::spot::ws::MexcSpotWebsocketClient;

use mexc_pb::pb::websocket::push_data_v3_api_wrapper::Body;

use rust_decimal::Decimal;
use rust_decimal_macros::dec;
// use mm::model::BestBook;
// use mm::model::ExchangeName;
// use mm::model::MarketType;
// use mm::model::StrategyMarket;
use sea_orm::{Database, DatabaseConnection};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

use hmac::{Hmac, Mac};
use sha2::Sha256;
use tracing::debug;
use tracing::error;

pub mod model;
pub mod fut;

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ListenKeyQuery {
    #[serde(with = "chrono::serde::ts_milliseconds")]
    timestamp: DateTime<Utc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    listen_key: Option<String>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct CancelAllOrdersQuery {
    symbol: String,
    #[serde(with = "chrono::serde::ts_milliseconds")]
    timestamp: DateTime<Utc>,
}


#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ListenKey {
    pub listen_key: String,
}

#[derive(Debug, Clone)]
pub struct MexcApiSettings {
    pub endpoint: String,
    pub api_key: String,
    pub secret_key: String,
}
impl Default for MexcApiSettings {
    fn default() -> Self {
        Self {
            endpoint: "https://api.mexc.com".to_string(),
            api_key: std::env::var("MEXC_API_KEY").expect("MEXC_API_KEY not set in .env"),
            secret_key: std::env::var("MEXC_SECRET_KEY").expect("MEXC_SECRET_KEY not set in .env"),
        }
    }
}

#[derive(Debug, Clone)]
pub struct MexcApiBlocking {
    pub settings: MexcApiSettings,
    pub client: reqwest::blocking::Client,
}

impl MexcApiBlocking {
    pub fn new(settings: MexcApiSettings) -> Self {
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert(
            "X-MEXC-APIKEY",
            settings.api_key.parse().expect("Failed to parse api key"),
        );
        let client = reqwest::blocking::Client::builder()
            .default_headers(headers)
            // HTTP/2 is negotiated via ALPN during the TLS handshake; no extra config needed.
            // Keep idle connections alive so subsequent requests skip TCP+TLS entirely.
            .pool_idle_timeout(std::time::Duration::from_secs(90))
            .pool_max_idle_per_host(2)
            .tcp_keepalive(std::time::Duration::from_secs(30))
            .tcp_nodelay(true)    // disable Nagle — latency-sensitive path
            .build()
            .expect("Failed to build reqwest client");
        Self {
            settings,
            client,
        }
    }

    /// Establish the TCP+TLS connection (and HTTP/2 handshake) eagerly at startup,
    /// so the first real order does not pay that cost.
    pub fn pre_warm(&self) {
        let url = format!("{}/api/v3/ping", self.settings.endpoint);
        match self.client.get(&url).send() {
            Ok(_) => tracing::info!("MEXC HTTP/2 connection pre-warmed"),
            Err(e) => tracing::warn!("MEXC pre-warm failed (non-fatal): {}", e),
        }
    }

    pub fn sign_query<T>(&self, query: T) -> Result<mexc_rs::spot::QueryWithSignature<T>, mexc_rs::spot::SignQueryError>
    where
        T: serde::Serialize,
    {
        let query_string = serde_urlencoded::to_string(&query)?;
        let mut mac = Hmac::<Sha256>::new_from_slice(self.settings.secret_key.as_bytes())?;
        mac.update(query_string.as_bytes());
        let mac_result = mac.finalize();
        let mac_bytes = mac_result.into_bytes();
        let signature = hex::encode(mac_bytes);

        Ok(mexc_rs::spot::QueryWithSignature::new(query, signature))
    }

    pub fn get_listen_key(&self) -> anyhow::Result<ListenKey> {
        let url = format!("{}/api/v3/userDataStream", self.settings.endpoint);
        let listen_key_query = ListenKeyQuery {
            timestamp: Utc::now(),
            listen_key: None,
        };
        let signed_query = self.sign_query(listen_key_query)?;

        let request = self.client.post(&url)
            .query(&signed_query);
        let response = request
            .send()
            .map_err(|e| anyhow::anyhow!("HTTP request error: {}", e))?;
        if !response.status().is_success() {
            return Err(anyhow::anyhow!("Failed to get listen key: HTTP {:?}", response.text()));
        }
        let listen_key: ListenKey = response.json()
            .map_err(|e| anyhow::anyhow!("Failed to parse JSON response: {}", e))?;
        Ok(listen_key)
    }

    pub fn send_keep_alive_listen_key(&self, listen_key: &str) -> anyhow::Result<String> {
        let url = format!("{}/api/v3/userDataStream", self.settings.endpoint);
        let listen_key_query = ListenKeyQuery {
            timestamp: Utc::now(),
            listen_key: Some(listen_key.to_string()),
        };
        let signed_query = self.sign_query(listen_key_query)?;

        let response = self.client.put(&url)
            .query(&signed_query)
            .send()
            .map_err(|e| anyhow::anyhow!("HTTP request error: {}", e))?;
        if !response.status().is_success() {
            return Err(anyhow::anyhow!("Failed to keep alive listen key: HTTP {:?}", response.text()));
        }
        let msg = response.text().unwrap_or("no keepalive response body text".to_string());
        Ok(msg)
    }

    pub fn get_best_book(&self, market: &crate::model::StrategyMarket) -> anyhow::Result<BestBook> {
        let market_name = market.name_clone();
        let url = format!("{}/api/v3/ticker/bookTicker", self.settings.endpoint);
        let params = BookTickerParams {
            symbol: &market_name,
        };
        let signed_query = self.sign_query(params)?;

        let response = self.client.get(&url)
            .query(&signed_query)
            .send()
            .map_err(|e| anyhow::anyhow!("HTTP request error: {}", e))?;
        if !response.status().is_success() {
            return Err(anyhow::anyhow!("Failed to get best book: HTTP {:?}", response.text()));
        }
        let book_ticker_response = response.json::<mexc_rs::spot::v3::book_ticker::BookTickerOutput>()
            .map_err(|e| anyhow::anyhow!("Failed to parse JSON response: {}", e))?;

        let mut best_book = BestBook::new_spot(ExchangeName::Mexc, &market_name);
        best_book.set_bid(book_ticker_response.bid_price, book_ticker_response.bid_qty);
        best_book.set_ask(book_ticker_response.ask_price, book_ticker_response.ask_qty);
        Ok(best_book)
    }
}

impl<'a> From<&'a MmOrder> for mexc_rs::spot::v3::order::OrderQuery<'a> {
    fn from(order: &'a MmOrder) -> Self {
        Self {
            symbol: &order.market_name,
            side: order.side.into(),
            order_type: order.order_type.into(),
            quantity: Some(order.size),
            quote_order_quantity: None,
            price: if matches!(order.order_type, crate::model::StrategyOrderType::Market) { None } else { Some(order.price) },
            new_client_order_id: order.client_order_id.as_deref(),
            recv_window: None,
            timestamp: order.creation_time.unwrap_or(Utc::now()),
        }
    }
}

impl <'a> From<&'a MmOrderCancel> for mexc_rs::spot::v3::cancel_order::CancelOrderQuery<'a> {
    fn from(order_cancel: &'a MmOrderCancel) -> Self {
        Self {
            symbol: &order_cancel.market_name,
            order_id: Some(order_cancel.order_id.as_str()),
            original_client_order_id: order_cancel.client_order_id.as_deref(),
            // new_client_order_id is for cancel order id?
            new_client_order_id: None,
            recv_window: None,
            timestamp: Utc::now(),
        }
    }
}

impl ExchangeDatabase for MexcApiBlocking {
    fn db(&self) -> Arc<DatabaseConnection> {
        // use sea-orm-sync for blocking database access
        todo!("use sea-orm-sync for blocking database access")
    }
}

impl ExchangeCommunication for MexcApiBlocking {
    fn send_order_request(&self, mut order: MmOrder) -> Option<MmOrder> {
        let endpoint = format!("{}/api/v3/order", &self.settings.endpoint);
        let query: mexc_rs::spot::v3::order::OrderQuery = (&order).into();

        let result = || -> anyhow::Result<mexc_rs::spot::v3::order::OrderOutput> { //mexc_rs::spot::v3::ApiResult<mexc_rs::spot::v3::order::OrderOutput> {
            let query_with_signature = self.sign_query(query)?;

            let response = self
                .client
                .post(&endpoint)
                .query(&query_with_signature)
                .send()?;
            let api_response = response.json::<mexc_rs::spot::v3::ApiResponse<mexc_rs::spot::v3::order::OrderOutput>>()?;
            let output = api_response.into_api_result()?;
            Ok(output)
        };

        match result() {
            Ok(order_output) => {
                debug!("Order placed successfully: {:?}", order_output);
                order.order_id = OrderId::from_string(order_output.order_id);
                order.price = order_output.price;
                //order.order_type = order_output.order_type.into();
                order.size = order_output.orig_qty;
                // no info about status in mexc order output, but assume its New
                order.status = StrategyOrderStatus::New;
                order.creation_time = Some(order_output.transact_time);
                order.event_time = Some(order_output.transact_time);
            }
            Err(error) => {
                error!("Failed to place order: {:?} {}", order, error);
                // no info about status in mexc order output, but assume its Rejected
                order.status = StrategyOrderStatus::Rejected;
            }
        }
        Some(order)
    }

    fn cancel_order(&self, order_cancel: crate::model::MmOrderCancel) -> bool {

        let endpoint = format!("{}/api/v3/order", &self.settings.endpoint);
        let query: mexc_rs::spot::v3::cancel_order::CancelOrderQuery = (&order_cancel).into();

        let result = || -> anyhow::Result<mexc_rs::spot::v3::cancel_order::CancelOrderOutput> {
            let query_with_signature = self.sign_query(query)?;

            let response = self
                .client
                .delete(&endpoint)
                .query(&query_with_signature)
                .send()?;
            let api_response = response.json::<mexc_rs::spot::v3::ApiResponse<mexc_rs::spot::v3::cancel_order::CancelOrderOutput>>()?;
            let output = api_response.into_api_result()?;
            Ok(output)
        };

        match result() {
            Ok(cancel_output) => {
                debug!("Order canceled successfully: {:?}", cancel_output);
                true
            }
            Err(error) => {
                error!("Failed to cancel order: {:?} {}", order_cancel, error);
                false
            }
        }
    }

    fn cancel_replace_order(&self, _order_modify: crate::model::MmOrderModify) {
        unimplemented!("There is no official support for cancel replace order in Mexc API, use cancel_order and new order instead");
    }

    fn is_cancel_replace_atomic(&self) -> bool {
        false
    }

    fn request_account_balance_update(&self) -> Vec<Balance> {
        todo!()
    }

    fn get_best_book(&self, _market: &crate::model::StrategyMarket) -> tokio::task::JoinHandle<anyhow::Result<BestBook>> {
        unimplemented!("MexcApiBlocking::get_best_book will not be implemented in blocking mode");
    }
}

#[derive(Debug, Clone)]
pub struct MexcBalance {

}

impl ExtendBalance for MexcBalance {
    fn empty() -> Self where Self: Sized {
        unimplemented!("MexcBalance::empty is not implemented yet");
    }

    fn get_balance(&self, _asset: &str) -> Option<rust_decimal::Decimal> {
        unimplemented!("MexcBalance::get_balance is not implemented yet");
    }

    fn format(&self) -> String {
        unimplemented!("MexcBalance::format is not implemented yet");
    }
    
    fn update_asset(&mut self, _asset: &str, _new_balance: f64) {
        unimplemented!("MexcBalance::update_asset is not implemented yet");
    }
    
    fn update_balance(&mut self, _balance: &crate::model::Balance) {
        unimplemented!("MexcBalance::update_balance is not implemented yet");
    }
}

pub fn convert_protobuf_body_into_mm_command(body: Body, market_name: Arc<str>, event_time: DateTime<Utc>) -> anyhow::Result<Vec<MmCommand>> {

    match body {
        Body::PrivateAccount(account_update) => {
            let balance = Balance {
                name: account_update.vcoin_name,
                position: Decimal::from_str(&account_update.balance_amount)?,
            };

            Ok(vec![MmCommand::PositionBalance(Box::new(vec![balance]))])
        }
        Body::PrivateOrders(account_orders) => {
            let mut order: MmOrder = account_orders.into();
            order.market_name = market_name.to_string();
            Ok(vec![MmCommand::OrderInfo(Box::new(order))])
        }
        Body::PrivateDeals(deal) => {
            // It realy looks like string "C02__505979017439002624115"
            let order_id = OrderId::from_string(deal.order_id.clone());
            let is_buyer_maker = match deal.trade_type {
                1 => false, // trade type is Buy so assume maker is seller
                2 => true,  // trade type is Sell so assume maker is buyer
                _ => false, // unknown trade type, default to false
            };
            let trade = crate::model::MmTrade {
                market_name: market_name.clone(),
                id: deal.trade_id,
                order_id: Some(order_id),
                price: Decimal::from_str(&deal.price).unwrap_or_default(),
                size: Decimal::from_str(&deal.quantity).unwrap_or_default(),
                side: Some(match deal.trade_type {
                    1 => crate::model::StrategySide::Buy,
                    2 => crate::model::StrategySide::Sell,
                    _ => unimplemented!("Unknown trade type in Mexc PrivateDeal: {}", deal.trade_type),
                }),
                fee: Decimal::from_str(&deal.fee_amount).unwrap_or_default(),
                fee_currency: Some(Arc::from(deal.fee_currency.as_str())),
                time: DateTime::from_timestamp_millis(deal.time).unwrap_or_default(),
                is_buyer_maker,// deal.is_maker,
                flow_source: FlowSource::SelfTrade,
            };
            Ok(vec![MmCommand::OrderFilled(Box::new(trade))])
        }
        Body::PublicDeals(deals) => {
            //debug!("Mexc Deals: {:?}", deals);
            let mut mm_commands = vec![];
            for deal in deals.deals.iter() {
                //debug!("Mexc Deal(Trade): {:?}", deal);

                //deal.trade_type;// 1 for Buy, 2 for Sell, 0 for unknown
                let is_buyer_maker = match deal.trade_type {
                    1 => false, // trade type is Buy so assume maker is seller
                    2 => true,  // trade type is Sell so assume maker is buyer
                    _ => false, // unknown trade type, default to false
                };
                let trade: MmTrade = MmTrade {
                    market_name: market_name.clone(),
                    id: "".to_string(),
                    order_id: None,
                    price: Decimal::from_str(&deal.price).unwrap_or_default(),
                    size: Decimal::from_str(&deal.quantity).unwrap_or_default(),
                    side: Some(match deal.trade_type {
                        1 => crate::model::StrategySide::Buy,
                        2 => crate::model::StrategySide::Sell,
                        _ => unimplemented!("Unknown trade type in Mexc PublicDeal: {}", deal.trade_type),
                    }),
                    fee: dec!(0),
                    fee_currency: None,
                    time: DateTime::from_timestamp_millis(deal.time).unwrap_or_default(),
                    is_buyer_maker,
                    flow_source: FlowSource::Market,
                };
                mm_commands.push(MmCommand::OrderFilled(Box::new(trade)));
            }
            Ok(mm_commands)
        }
        Body::PublicAggreDeals(deals) => {
            //debug!("Mexc AggreDeals: {:?}", deals);
            let mut mm_commands = vec![];
            for deal in deals.deals.iter() {
                let is_buyer_maker = match deal.trade_type {
                    1 => false, // trade type is Buy so assume maker is seller
                    2 => true,  // trade type is Sell so assume maker is buyer
                    _ => false, // unknown trade type, default to false
                };
                //debug!("Mexc Deal(Trade): {:?}", deal);
                let trade: MmTrade = MmTrade {
                    market_name: market_name.clone(),
                    id: "".to_string(),
                    order_id: None,
                    price: Decimal::from_str(&deal.price).unwrap_or_default(),
                    size: Decimal::from_str(&deal.quantity).unwrap_or_default(),
                    side: Some(match deal.trade_type {
                        1 => crate::model::StrategySide::Buy,
                        2 => crate::model::StrategySide::Sell,
                        _ => unimplemented!("Unknown trade type in Mexc PublicAggreDeal: {}", deal.trade_type),
                    }),
                    fee: dec!(0),
                    fee_currency: None,
                    time: DateTime::from_timestamp_millis(deal.time).unwrap_or_default(),
                    is_buyer_maker,
                    flow_source: FlowSource::Market,
                };
                mm_commands.push(MmCommand::OrderFilled(Box::new(trade)));
            }
            Ok(mm_commands)
        }
        Body::PublicSpotKline(kline) => {
            Err(anyhow::anyhow!("Mexc Kline not handled: {:?}", kline))
        }
        Body::PublicBookTicker(book_ticker) => {
            let mut best_book = BestBook::new_spot(ExchangeName::Mexc, &market_name);
            best_book.set_server_time(event_time);
            best_book.set_bid(Decimal::from_str(&book_ticker.bid_price).unwrap_or_default(), Decimal::from_str(&book_ticker.bid_quantity).unwrap_or_default());
            best_book.set_ask(Decimal::from_str(&book_ticker.ask_price).unwrap_or_default(), Decimal::from_str(&book_ticker.ask_quantity).unwrap_or_default());

            Ok(vec![MmCommand::BestBook(Box::new(best_book))])
        }
        Body::PublicAggreBookTicker(book_ticker) => {
            //debug!("Mexc AggreBookTicker in stream subscription: {:?}", book_ticker);
            // WARNING it looks like Mexc BookTicker does not support multiple symbols in one websocket
            let mut best_book = BestBook::new_spot(ExchangeName::Mexc, &market_name);
            best_book.set_server_time(event_time);
            best_book.set_bid(Decimal::from_str(&book_ticker.bid_price).unwrap_or_default(), Decimal::from_str(&book_ticker.bid_quantity).unwrap_or_default());
            best_book.set_ask(Decimal::from_str(&book_ticker.ask_price).unwrap_or_default(), Decimal::from_str(&book_ticker.ask_quantity).unwrap_or_default());

            //TODO update top limit_order_book
            Ok(vec![MmCommand::BestBook(Box::new(best_book))])
        }
        Body::PublicBookTickerBatch(batch) => {
            if let Some(book_ticker) = batch.items.into_iter().next() {
                let mut best_book = BestBook::new_spot(ExchangeName::Mexc, &market_name);
                best_book.set_server_time(event_time);
                best_book.set_bid(Decimal::from_str(&book_ticker.bid_price).unwrap_or_default(), Decimal::from_str(&book_ticker.bid_quantity).unwrap_or_default());
                best_book.set_ask(Decimal::from_str(&book_ticker.ask_price).unwrap_or_default(), Decimal::from_str(&book_ticker.ask_quantity).unwrap_or_default());
                Ok(vec![MmCommand::BestBook(Box::new(best_book))])
            } else {
                Ok(vec![])
            }
        }
        other => {
            Err(anyhow::anyhow!("Unhandled protobuf body type: {:?}", other))
        }
    }
}

/// Serialisable subscription message for the MEXC WebSocket protocol.
#[derive(Debug, Serialize)]
#[serde(tag = "method", content = "params", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SendableMessage {
    Subscription(Vec<String>),
    Unsubscription(Vec<String>),
    Ping,
}

pub fn connect_with_listen_key(listen_key: &str) -> anyhow::Result<WebSocket<MaybeTlsStream<std::net::TcpStream>>> {
    let url = Url::parse(&format!("wss://wbs-api.mexc.com/ws?listenKey={listen_key}")).unwrap();
    let (socket, response) = ws_connect(url.as_str()).map_err(|e| anyhow::anyhow!("Connection error: {e}"))?;
    debug!("Connected to the Mexc server");
    debug!("Response HTTP code: {}", response.status());
    Ok(socket)
}

/// Spawn a blocking [`std::thread`] that connects to the MEXC WebSocket,
/// subscribes to the given market's book-ticker, deals, orders and account
/// streams, and forwards decoded [`MmCommand`]s over a crossbeam channel.
/// Automatically reconnects on error and sends keepalive pings every 30 min.
pub fn start_mexc_stream_thread(
    market: &StrategyMarket,
    mexc_tx: CrossbeamSender<MmCommand>,
    shutdown_mexc: Arc<AtomicBool>,
) -> std::thread::JoinHandle<anyhow::Result<()>> {
    let market_name = market.name_clone();
    std::thread::spawn(move || {
        let client = MexcApiBlocking::new(MexcApiSettings::default());
        client.pre_warm();

        let channels = vec![
            format!("spot@public.aggre.bookTicker.v3.api.pb@10ms@{market_name}"),
            format!("spot@public.aggre.deals.v3.api.pb@10ms@{market_name}"),
            "spot@private.deals.v3.api.pb".to_string(),
            "spot@private.orders.v3.api.pb".to_string(),
            "spot@private.account.v3.api.pb".to_string(),
        ];
        let sub_msg = WsMessage::Text(
            serde_json::to_string(&SendableMessage::Subscription(channels))?.into()
        );

        let keepalive_interval = std::time::Duration::from_mins(30);

        loop {
            if shutdown_mexc.load(Ordering::Relaxed) {
                break;
            }

            // Obtain a fresh listen key, retrying on failure.
            let listen_key = match client.get_listen_key() {
                Ok(r) => r.listen_key,
                Err(e) => {
                    error!("Mexc stream {} get_listen_key error: {e}", market_name);
                    std::thread::sleep(std::time::Duration::from_secs(5));
                    continue;
                }
            };
            debug!("Mexc listen key: {:?}", listen_key);

            let mut socket = match connect_with_listen_key(&listen_key) {
                Ok(s) => s,
                Err(e) => {
                    error!("Mexc stream {} connect error: {e}", market_name);
                    std::thread::sleep(std::time::Duration::from_secs(5));
                    continue;
                }
            };

            if let Err(e) = socket.send(sub_msg.clone()) {
                error!("Mexc stream {} subscription send error: {e}", market_name);
                std::thread::sleep(std::time::Duration::from_secs(2));
                continue;
            }

            let mut last_ping = std::time::Instant::now();

            loop {
                let msg = match socket.read() {
                    Ok(m) => m,
                    Err(e) => {
                        error!("Mexc stream {} read error: {e}", market_name);
                        break; // reconnect
                    }
                };
                match msg {
                    WsMessage::Text(text) => {
                        error!("Mexc stream {} unexpected text: {}", market_name, text);
                    }
                    WsMessage::Binary(bin) => {
                        match PushDataV3ApiWrapper::decode(bin) {
                            Ok(pb_message) => {
                                // symbol() returns &str; create Arc once here so clones inside
                                // convert_protobuf_body_into_mm_command are free refcount bumps.
                                let market_arc: Arc<str> = Arc::from(pb_message.symbol());
                                let create_time = chrono::DateTime::from_timestamp_millis(pb_message.create_time())
                                    .unwrap_or_else(|| chrono::Utc::now());
                                let send_time = chrono::DateTime::from_timestamp_millis(pb_message.send_time())
                                    .unwrap_or(create_time);
                                match pb_message.body {
                                    Some(body) => {
                                        let mm_command = convert_protobuf_body_into_mm_command(body, market_arc, send_time);
                                        match mm_command {
                                            Ok(commands) => {
                                                for cmd in commands {
                                                    if mexc_tx.send(cmd).is_err() {
                                                        error!("Mexc stream {} channel closed, stopping", market_name);
                                                        return anyhow::Ok(());
                                                    }
                                                }
                                            }
                                            Err(err) => {
                                                error!("Error converting protobuf body into MmCommand: {}", err);
                                            }
                                        }
                                    }
                                    None => {
                                        error!("Received Mexc protobuf message with empty body");
                                    }
                                }
                            }
                            Err(err) => {
                                error!("Failed to decode protobuf message: {}", err);
                                continue;
                            }
                        }
                    }
                    WsMessage::Ping(content) => {
                        if let Err(e) = socket.send(WsMessage::Pong(content)) {
                            error!("Mexc stream {} pong send error: {e}", market_name);
                            break; // reconnect
                        }
                    }
                    WsMessage::Pong(pong) => {
                        debug!("Mexc stream {:?} pong: {:?}", market_name, pong);
                    }
                    WsMessage::Close(close_frame) => {
                        error!("Mexc stream {} closed {:?}", market_name, close_frame);
                        break; // reconnect
                    }
                    WsMessage::Frame(frame) => {
                        debug!("Mexc stream {:?} frame: {:?}", market_name, frame);
                    }
                }
                if shutdown_mexc.load(Ordering::Relaxed) {
                    debug!("Shutting down Mexc worker thread");
                    return anyhow::Ok(());
                }
                if last_ping.elapsed() >= keepalive_interval {
                    let client_clone = client.clone();
                    let listen_key_clone = listen_key.clone();
                    std::thread::spawn(move || {
                        match client_clone.send_keep_alive_listen_key(&listen_key_clone) {
                            Ok(msg) => debug!("Mexc keepalive response: {}", msg),
                            Err(e) => error!("Error sending Mexc keepalive: {}", e),
                        }
                    });
                    last_ping = std::time::Instant::now();
                }
            }

            std::thread::sleep(std::time::Duration::from_secs(2));
        }
        anyhow::Ok(())
    })
}

impl BlockingExchangeStreams for MexcStreams {
    fn start_stream_thread(
        market: &StrategyMarket,
        sender: CrossbeamSender<MmCommand>,
        shutdown: Arc<AtomicBool>,
    ) -> std::thread::JoinHandle<anyhow::Result<()>> {
        start_mexc_stream_thread(market, sender, shutdown)
    }
}

pub struct MexcStreams {
    shutdown: tokio::sync::watch::Receiver<bool>,
    command_sender: mpsc::Sender<MmCommand>,
    websocket_auth: WebsocketAuth,
    ws_client: MexcSpotWebsocketClient,
}

impl MexcStreams {

    pub fn subscribe_to(&self, market: &[crate::model::StrategyMarket], include_trade_stream: bool, include_book_depth: bool) -> tokio::task::JoinHandle<anyhow::Result<()>> {

        //let ws_client = self.ws_client.clone().into_arc();
        let ws_client = MexcSpotWebsocketClient::default().into_arc();
        let websocket_auth = self.websocket_auth.clone();
        let mut shutdown = self.shutdown.clone();

        let mut market_name = String::new();
        let mut topics = vec![];
        for m in market {
            market_name = m.name_clone();
            if m.market_type == crate::model::MarketType::Spot {
                topics.push(Topic::BookTicker(m.name_clone()));
                if include_trade_stream {
                    topics.push(Topic::Deals(DealsTopic::new(m.name_clone())));
                }
                // topics.push(Topic::Kline(KlineTopic::new(
                //     m.name().to_string(),
                //     KlineIntervalTopic::OneMinute,
                // )));
                if include_book_depth {
                    topics.push(Topic::Depth(DepthTopic::new(m.name_clone())));
                }
            } else if m.market_type == crate::model::MarketType::Perpetual {
                topics.push(Topic::BookTicker(m.name_clone()));
                topics.push(Topic::Deals(DealsTopic::new(m.name_clone())));
                // topics.push(Topic::Kline(KlineTopic::new(
                //     m.name().to_string(),
                //     KlineIntervalTopic::OneMinute,
                // )));
                if include_book_depth {
                    topics.push(Topic::Depth(DepthTopic::new(m.name_clone())));
                }
            } else {
                error!("Unsupported market type: {:?}", m.market_type);
            }
        }

        let sender = self.command_sender.clone();
        tokio::spawn(async move {
            //let limit_order_book = LimitOrderBook::new_spot();
            loop {
                let ws_client = ws_client.clone();
                match ws_client.clone().subscribe(
                    SubscribeParams::default()
                        .with_auth(websocket_auth.clone())
                        .with_topics(topics.clone()),
                ).await {
                    Ok(output) => {
                        debug!("Subscribed to Mexc market stream successfully for market: {} {:?}", market_name, output);
                    }
                    Err(e) => {
                        error!("Failed to subscribe to Mexc  market stream {} {}", market_name, e);
                        break;
                    }
                }

                let mut stream = ws_client.stream();
                loop {
                    tokio::select! {
                        _ = shutdown.changed() => {
                            debug!("Mexc subscribe stream shutdown received, exiting");
                            return Ok(());
                        }
                        message = stream.next() => {
                            match message {
                                Some(message) => {
                                    //dbg!(&message);
                                    //debug!("Mexc received public stream message: {:?}", message);
                                    let mut message = (*message).clone();
                                    let market_arc: Arc<str> = Arc::from(message.symbol.unwrap_or_default().as_str());
                                    let create_time = message.create_time.map(|m| DateTime::from_timestamp_millis(m).unwrap_or_default()).unwrap_or_default();
                                    let send_time = message.send_time.map(|m| DateTime::from_timestamp_millis(m).unwrap_or(create_time)).unwrap_or(create_time);
                                    let body = message.body.take().unwrap();
                                    let mm_command = convert_protobuf_body_into_mm_command(body, market_arc, send_time);
                                    match mm_command {
                                        Ok(commands) => {
                                            for cmd in commands {
                                                log_channel_capacity(&sender, "MexcSubscribe", Some(send_time));
                                                if let Err(e) = sender.send(cmd).await {
                                                    error!("Failed to send MmCommand: {}", e);
                                                }
                                            }
                                        }
                                        Err(e) => {
                                            error!("Failed to convert protobuf body into MmCommand: {}", e);
                                        }
                                    }
                                }
                                None => {
                                    error!("Mexc Stream ended or no message received. Reconnecting...");
                                    break;
                                }
                            }
                        }
                    }
                }
            }

            Ok(())
        })

    }

}

impl ExchangeStreams for MexcStreams
{
    fn new(shutdown: tokio::sync::watch::Receiver<bool>, command_sender: tokio::sync::mpsc::Sender<MmCommand>) -> Self {
        // If credentials are needed, generate a new Credentials struct w/ the necessary keys
        let api_key = std::env::var("MEXC_API_KEY").expect("Missing MEXC_API_KEY environment variable");
        let api_secret_key = std::env::var("MEXC_API_SECRET_KEY")
            .expect("Missing MEXC_API_SECRET_KEY environment variable");

        let websocket_auth = WebsocketAuth::new(api_key, api_secret_key);
        let ws_client = MexcSpotWebsocketClient::default();

        Self {
            shutdown,
            command_sender,
            websocket_auth,
            ws_client,
        }
    }

    fn start_user_stream(&self) -> tokio::task::JoinHandle<()> {

        let ws_client = self.ws_client.clone().into_arc();
        let websocket_auth = self.websocket_auth.clone();
        let sender = self.command_sender.clone();
        let mut shutdown = self.shutdown.clone();

        tokio::spawn(async move {

            loop {
                let ws_client = ws_client.clone();
                match ws_client.clone().subscribe(
                    SubscribeParams::default()
                        .with_auth(websocket_auth.clone())
                        .with_topics(vec![
                            Topic::AccountUpdate,
                            Topic::AccountOrders,
                            Topic::AccountDeals,
                        ]),
                ).await {
                    Ok(_output) => {
                        debug!("Subscribed to Mexc user stream successfully");
                    }
                    Err(e) => {
                        error!("Failed to subscribe to Mexc user stream: {}", e);
                        break;
                    }
                }

                let mut stream = ws_client.stream();
                loop {
                    tokio::select! {
                        _ = shutdown.changed() => {
                            debug!("Mexc user stream shutdown received, exiting");
                            return;
                        }
                        message = stream.next() => {
                            match message {
                                Some(message) => {
                                    //dbg!(&message);
                                    //tracing::debug!("Received message: {:?}", message);
                                    let mut message = (*message).clone();
                                    let market_arc: Arc<str> = Arc::from(message.symbol.unwrap_or_default().as_str());
                                    let create_time = message.create_time.map(|m| DateTime::from_timestamp_millis(m).unwrap_or_default()).unwrap_or_default();
                                    let send_time = message.send_time.map(|m| DateTime::from_timestamp_millis(m).unwrap_or(create_time)).unwrap_or(create_time);
                                    let body = message.body.take().unwrap();

                                    let mm_command = convert_protobuf_body_into_mm_command(body, market_arc, send_time);
                                    match mm_command {
                                        Ok(commands) => {
                                            for cmd in commands {
                                                log_channel_capacity(&sender, "MexcUserStream", Some(send_time));
                                                if let Err(e) = sender.send(cmd).await {
                                                    error!("Failed to send MmCommand: {}", e);
                                                }
                                            }
                                        }
                                        Err(e) => {
                                            error!("Failed to convert protobuf body into MmCommand: {}", e);
                                        }
                                    }
                                }
                                None => {
                                    error!("Mexc Stream ended or no message received. Reconnecting...");
                                    break;
                                }
                            }
                        }
                    }
                }
            }
        })
    }

    fn subscribe_to_perpetuals(&self, market: &[crate::model::StrategyMarket], include_trade_stream: bool, include_book_depth: bool) -> tokio::task::JoinHandle<anyhow::Result<()>> {
        self.subscribe_to(market, include_trade_stream, include_book_depth)
    }
    fn subscribe_to_spots(&self, market: &[crate::model::StrategyMarket], include_trade_stream: bool, include_book_depth: bool) -> tokio::task::JoinHandle<anyhow::Result<()>> {
        self.subscribe_to(market, include_trade_stream, include_book_depth)
    }
}


#[derive(Debug, Clone)]
pub struct MexcApi {
    pub settings: MexcApiSettings,
    pub client: reqwest::Client,
    pub command_sender: mpsc::Sender<MmCommand>,
    pub db: Arc<DatabaseConnection>,
}

impl MexcApi {
    pub async fn new(command_sender: mpsc::Sender<MmCommand>) -> anyhow::Result<Self> {
        let settings = MexcApiSettings::default();
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert(
            "X-MEXC-APIKEY",
            settings.api_key.parse().expect("Failed to parse api key"),
        );
        let client = reqwest::Client::builder()
            .default_headers(headers)
            .pool_idle_timeout(std::time::Duration::from_secs(90))
            .pool_max_idle_per_host(2)
            .tcp_keepalive(std::time::Duration::from_secs(30))
            .tcp_nodelay(true)
            .build()
            .expect("Failed to build reqwest client");

        // Establish the TCP+TLS connection eagerly so the first real order skips that cost.
        let ping_url = format!("{}/api/v3/ping", settings.endpoint);
        match client.get(&ping_url).send().await {
            Ok(_) => tracing::info!("MEXC async HTTP/2 connection pre-warmed"),
            Err(e) => tracing::warn!("MEXC async pre-warm failed (non-fatal): {}", e),
        }

        let db_url = std::env::var("DATABASE_URL").expect("DATABASE_URL not set");
        let db = Arc::new(Database::connect(&db_url).await?);

        Ok(Self { settings, client, command_sender, db })
    }

    pub fn sign_query<T>(&self, query: T) -> Result<mexc_rs::spot::QueryWithSignature<T>, mexc_rs::spot::SignQueryError>
    where
        T: serde::Serialize,
    {
        let query_string = serde_urlencoded::to_string(&query)?;
        let mut mac = Hmac::<Sha256>::new_from_slice(self.settings.secret_key.as_bytes())?;
        mac.update(query_string.as_bytes());
        let signature = hex::encode(mac.finalize().into_bytes());
        Ok(mexc_rs::spot::QueryWithSignature::new(query, signature))
    }
}

impl ExchangeDatabase for MexcApi {
    fn db(&self) -> Arc<DatabaseConnection> {
        self.db.clone()
    }
}

impl ExchangeCommunication for MexcApi {

    // Spawns a tokio task; returns None (order id comes via WebSocket or PlacingError).
    fn send_order_request(&self, order: MmOrder) -> Option<MmOrder> {
        let endpoint = format!("{}/api/v3/order", self.settings.endpoint);
        let api = self.clone();
        let sender = self.command_sender.clone();
        tokio::spawn(async move {
            // Sign inside the task so OrderQuery's references into `order` stay valid.
            let query: mexc_rs::spot::v3::order::OrderQuery = (&order).into();
            let signed = match api.sign_query(query) {
                Ok(s) => s,
                Err(e) => {
                    error!("Failed to sign order query: {:?}", e);
                    sender.send(MmCommand::PlacingError(MmPlacingOrderError { order, error: e.into() }))
                        .await.map_err(|e| error!("Error sending MmCommand: {:?}", e)).ok();
                    return;
                }
            };
            let response = match api.client.post(&endpoint).query(&signed).send().await {
                Ok(r) => r,
                Err(e) => {
                    error!("Failed to send order request: {:?} {}", order, e);
                    sender.send(MmCommand::PlacingError(MmPlacingOrderError { order, error: e.into() }))
                        .await.map_err(|e| error!("Error sending MmCommand: {:?}", e)).ok();
                    return;
                }
            };
            match response.json::<mexc_rs::spot::v3::ApiResponse<mexc_rs::spot::v3::order::OrderOutput>>().await {
                Ok(api_response) => match api_response.into_api_result() {
                    Ok(output) => tracing::trace!("Order placed successfully: {:?}", output),
                    Err(e) => {
                        //error!("Order API error: {:?} {}", order, e);
                        sender.send(MmCommand::PlacingError(MmPlacingOrderError { order, error: e.into() }))
                            .await.map_err(|e| error!("Error sending MmCommand: {:?}", e)).ok();
                    }
                },
                Err(e) => {
                    error!("Failed to parse order response: {:?} {}", order, e);
                    sender.send(MmCommand::PlacingError(MmPlacingOrderError { order, error: e.into() }))
                        .await.map_err(|e| error!("Error sending MmCommand: {:?}", e)).ok();
                }
            }
        });
        None
    }

    fn cancel_order(&self, order_cancel: crate::model::MmOrderCancel) -> bool {
        let endpoint = format!("{}/api/v3/order", self.settings.endpoint);
        let api = self.clone();
        let sender = self.command_sender.clone();
        tokio::spawn(async move {
            // Sign inside the task so CancelOrderQuery's references into `order_cancel` stay valid.
            let query: mexc_rs::spot::v3::cancel_order::CancelOrderQuery = (&order_cancel).into();
            let signed = match api.sign_query(query) {
                Ok(s) => s,
                Err(e) => {
                    error!("Failed to sign cancel order query: {:?}", e);
                    sender.send(MmCommand::OrderCancelResult(MmOrderCancelResult {
                        cancel: order_cancel, error: Some(e.into()), success: false,
                    })).await.map_err(|e| error!("Error sending MmCommand: {:?}", e)).ok();
                    return;
                }
            };
            let response = match api.client.delete(&endpoint).query(&signed).send().await {
                Ok(r) => r,
                Err(e) => {
                    error!("Failed to send cancel request {}: {}", order_cancel.order_id, e);
                    sender.send(MmCommand::OrderCancelResult(MmOrderCancelResult {
                        cancel: order_cancel, error: Some(e.into()), success: false,
                    })).await.map_err(|e| error!("Error sending MmCommand: {:?}", e)).ok();
                    return;
                }
            };
            match response.json::<mexc_rs::spot::v3::ApiResponse<mexc_rs::spot::v3::cancel_order::CancelOrderOutput>>().await {
                Ok(api_response) => match api_response.into_api_result() {
                    Ok(output) => tracing::info!("Order cancelled successfully: {:?}", output),
                    Err(e) => {
                        error!("Cancel order API error {}: {}", order_cancel.order_id, e);
                        sender.send(MmCommand::OrderCancelResult(MmOrderCancelResult {
                            cancel: order_cancel, error: Some(e.into()), success: false,
                        })).await.map_err(|e| error!("Error sending MmCommand: {:?}", e)).ok();
                    }
                },
                Err(e) => {
                    error!("Failed to parse cancel response {}: {}", order_cancel.order_id, e);
                    sender.send(MmCommand::OrderCancelResult(MmOrderCancelResult {
                        cancel: order_cancel, error: Some(e.into()), success: false,
                    })).await.map_err(|e| error!("Error sending MmCommand: {:?}", e)).ok();
                }
            }
        });
        false
    }

    fn cancel_replace_order(&self, _order_modify: crate::model::MmOrderModify) {
        unimplemented!("There is no official support for cancel replace order in Mexc API, use cancel_order and new order instead");
    }

    fn is_cancel_replace_atomic(&self) -> bool {
        false
    }

    fn cancel_all_orders(&self, market: &crate::model::StrategyMarket) {
        let endpoint = format!("{}/api/v3/openOrders", self.settings.endpoint);
        let api = self.clone();
        let symbol = market.name.clone();
        tokio::spawn(async move {
            let query = CancelAllOrdersQuery { symbol: symbol.clone(), timestamp: Utc::now() };
            let signed = match api.sign_query(query) {
                Ok(s) => s,
                Err(e) => {
                    error!("Failed to sign cancel_all_orders query for {}: {:?}", symbol, e);
                    return;
                }
            };
            let response = match api.client.delete(&endpoint).query(&signed).send().await {
                Ok(r) => r,
                Err(e) => {
                    error!("Failed to send cancel_all_orders request for {}: {}", symbol, e);
                    return;
                }
            };
            match response.json::<mexc_rs::spot::v3::ApiResponse<Vec<serde_json::Value>>>().await {
                Ok(api_response) => match api_response.into_api_result() {
                    Ok(cancelled) => tracing::info!("cancel_all_orders {}: {} orders cancelled", symbol, cancelled.len()),
                    Err(e) => error!("cancel_all_orders API error for {}: {}", symbol, e),
                },
                Err(e) => error!("Failed to parse cancel_all_orders response for {}: {}", symbol, e),
            }
        });
    }

    fn request_account_balance_update(&self) -> Vec<Balance> {
        let endpoint = format!("{}/api/v3/account", self.settings.endpoint);
        let api = self.clone();
        let ret = tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(async move {
                let signed = api.sign_query(ListenKeyQuery { timestamp: Utc::now(), listen_key: None })
                    .map_err(|e| format!("sign failed: {}", e))?;
                let response = api.client.get(&endpoint).query(&signed).send().await
                    .map_err(|e| format!("account request failed: {}", e))?;
                let account_info = response
                    .json::<mexc_rs::spot::v3::account_information::AccountInformationOutput>().await
                    .map_err(|e| format!("account parse failed: {}", e))?;
                let balances = account_info.balances.into_iter()
                    .map(|b| Balance { name: b.asset, position: b.free })
                    .collect();
                Ok::<Vec<Balance>, String>(balances)
            })
        });
        match ret {
            Ok(balances) => balances,
            Err(e) => { error!("Error requesting account balance update: {}", e); vec![] }
        }
    }

    fn get_best_book(&self, market: &crate::model::StrategyMarket) -> tokio::task::JoinHandle<anyhow::Result<BestBook>> {
        let endpoint = format!("{}/api/v3/ticker/bookTicker", self.settings.endpoint);
        let symbol = market.name_clone().to_string();
        let api = self.clone();
        tokio::spawn(async move {
            // Sign inside the task so BookTickerParams' reference into `symbol` stays valid.
            let signed = api.sign_query(BookTickerParams { symbol: &symbol })
                .map_err(|e| anyhow::anyhow!("sign error: {}", e))?;
            let response = api.client.get(&endpoint).query(&signed).send().await
                .map_err(|e| anyhow::anyhow!("book ticker request failed: {}", e))?;
            let ticker = response
                .json::<mexc_rs::spot::v3::book_ticker::BookTickerOutput>().await
                .map_err(|e| anyhow::anyhow!("book ticker parse failed: {}", e))?;
            let mut bb = BestBook::new_spot(ExchangeName::Mexc, &symbol);
            bb.set_bid(ticker.bid_price, ticker.bid_qty);
            bb.set_ask(ticker.ask_price, ticker.ask_qty);
            Ok(bb)
        })
    }
}

// ── PriceBasis ────────────────────────────────────────────────────────────────

/// Kalman linear-regression model of `mexc_mid = alpha + beta * bnc_mid`.
///
/// Compared to a rolling mean of `bnc − mexc`, this adapts to regime shifts
/// in tens of ticks rather than the full window, and correctly handles
/// `beta != 1` (MEXC may move 0.98x Binance).  The MEXC bookTicker feed is
/// always ≥10 ms stale; this model translates real-time Binance prices into
/// estimated MEXC fair values for maker-order clamping.
pub struct PriceBasis {
    kalman: crate::stat_util::KalmanLR,
    update_count: usize,
}

impl PriceBasis {
    pub fn new(_window: usize) -> Self {
        Self {
            kalman: crate::stat_util::KalmanLR::default(),
            update_count: 0,
        }
    }

    pub fn update(&mut self, bnc_mid: f64, mexc_mid: f64) {
        if bnc_mid <= 0.0 || mexc_mid <= 0.0 { return; }
        self.kalman.update(bnc_mid, mexc_mid);
        self.update_count += 1;
    }

    pub fn is_ready(&self) -> bool { self.update_count >= 30 }

    /// Translate a Binance mid price into an estimated MEXC fair value.
    /// Returns `None` until warm (30 samples).
    pub fn adjust_bnc_to_mexc(&self, bnc_price: f64) -> Option<f64> {
        if !self.is_ready() { return None; }
        Some(self.kalman.alpha() + self.kalman.beta() * bnc_price)
    }

    /// Translate a Binance BBO into estimated MEXC bid/ask.
    pub fn adjust_bb_to_mexc(&self, best_book: &BestBook) -> Option<(f64, f64)> {
        if !self.is_ready() { return None; }
        let alpha = self.kalman.alpha();
        let beta  = self.kalman.beta();
        Some((
            alpha + beta * best_book.bid_price_f64(),
            alpha + beta * best_book.ask_price_f64(),
        ))
    }

    /// Translate a BestBook's bid/ask into a `BidAsk` adjusted to MEXC coordinates.
    pub fn adjust_bb_to_mexc_bid_ask(&self, best_book: &BestBook) -> Option<crate::model::BidAsk> {
        use num::FromPrimitive;
        use rust_decimal::Decimal;
        let (bid_f64, ask_f64) = self.adjust_bb_to_mexc(best_book)?;
        let bid_price = Decimal::from_f64(bid_f64)?;
        let ask_price = Decimal::from_f64(ask_f64)?;
        Some(crate::model::BidAsk {
            bid: crate::model::Bid { price: bid_price, size: best_book.bid_quantity() },
            ask: crate::model::Ask { price: ask_price, size: best_book.ask_quantity() },
        })
    }

    // ── Venue-neutral aliases ────────────────────────────────────────────
    // The Kalman is just `target = alpha + beta * source` — the math
    // doesn't care which venues; the original MEXC-flavored names date
    // from the first consumer (cross-venue MEXC maker).  These thin
    // delegates let new consumers (e.g. the BNC→HPL basis on
    // `MicroAlpha`) read cleanly without renaming the existing API.

    /// Predict the target venue's price from a source-venue price.
    pub fn predict(&self, source_price: f64) -> Option<f64> {
        self.adjust_bnc_to_mexc(source_price)
    }
    /// Predict the target venue's bid/ask f64 tuple from a source `BestBook`.
    pub fn predict_bb(&self, source: &BestBook) -> Option<(f64, f64)> {
        self.adjust_bb_to_mexc(source)
    }
    /// Predict the target venue's `BidAsk` (Decimal) from a source `BestBook`.
    pub fn predict_bb_as_bid_ask(&self, source: &BestBook) -> Option<crate::model::BidAsk> {
        self.adjust_bb_to_mexc_bid_ask(source)
    }
}