
use anyhow::bail;
use binance::general::General;
//use binance::websockets::*;
use binance::api::*;
use binance::market::*;
use binance::rest_model::OrderBook;
use binance::websockets::trade_stream;
use binance::websockets::WebSockets;
use binance::websockets::book_ticker_stream;
use binance::websockets::partial_book_depth_stream;
use binance::ws_model::BookTickerEvent;
use binance::ws_model::TradesEvent;
use binance::ws_model::{CombinedStreamEvent, WebsocketEvent, WebsocketEventUntag, TradeEvent};
use binance::config::Config;
use binance::userstream::UserStream;
use binance::errors::Error;

use chrono::DateTime;
use futures::SinkExt;
use futures::StreamExt;
use futures::stream::FusedStream;
use tokio_tungstenite::tungstenite::Message;

use num::FromPrimitive;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use tokio;
use tokio::sync::mpsc;
use tokio::sync::watch;
use tracing::{warn, debug, info, error};
use serde_json::from_str;

use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::{Arc, atomic::{AtomicBool, Ordering}};
use crossbeam_channel::Sender as CrossbeamSender;
use tungstenite::{connect as ws_connect, Message as WsMessage};
use url::Url;

use crate::bnc::DateTimeFromEventTime;
use crate::log_channel_capacity;
use crate::model::Balance;
use crate::model::BestBook;
use crate::model::ExchangeName;
use crate::model::FlowSource;
use crate::model::LimitOrderBook;
use crate::model::MarketType;
use crate::model::MmCommand;
use crate::model::OrderId;
use crate::model::StrategyMarket;
use crate::model::StrategySide;
use crate::model::{BlockingExchangeStreams, ExchangeStreams, MmTrade};

impl From<BookTickerEvent> for BestBook {
    fn from(book_ticker: BookTickerEvent) -> Self {
        let mut new = BestBook::new_spot(ExchangeName::Binance, &book_ticker.symbol);

        new.set_bid_f64(book_ticker.best_bid, book_ticker.best_bid_qty);
        new.set_ask_f64(book_ticker.best_ask, book_ticker.best_ask_qty);

        // WARNING ugly hack for Spot updates that are missing event_time, but we need something for terminal graph
        //new.server_time = book_ticker.event_time().unwrap_or_else(|| Utc::now());
        let artificial_stale = chrono::Utc::now() - chrono::Duration::milliseconds(100);
        new.server_time = book_ticker.event_time().unwrap_or(artificial_stale);

        new
    }
}

impl From<TradeEvent> for MmTrade {
    fn from(trade_event: TradeEvent) -> Self {
        let side = if trade_event.is_buyer_maker {
            StrategySide::Sell
        }
        else {
            StrategySide::Buy
        };
        Self {
            market_name: Arc::from(trade_event.symbol.as_str()),
            id: trade_event.trade_id.to_string(),
            order_id: trade_event.buyer_order_id.map(|o| OrderId::from_i64(o as i64)),
            price: Decimal::from_str(&trade_event.price).unwrap_or_default(),
            size: Decimal::from_str(&trade_event.qty).unwrap_or_default(),
            side: Some(side),  // this is not provided in the trade event, but can be inferred from is_buyer_maker
            fee: dec!(0),
            fee_currency: None,
            time: DateTime::from_timestamp_millis(trade_event.trade_order_time as i64).unwrap_or_default(),
            is_buyer_maker: trade_event.is_buyer_maker,
            flow_source: FlowSource::Market,
        }
    }
}

impl From<TradesEvent> for MmTrade {
    fn from(trade_event: TradesEvent) -> Self {
        let side = if trade_event.is_buyer_maker {
            StrategySide::Sell
        }
        else {
            StrategySide::Buy
        };
        Self {
            market_name: Arc::from(trade_event.symbol.as_str()),
            id: trade_event.aggregated_trade_id.to_string(),
            order_id: None,
            price: Decimal::from_str(&trade_event.price).unwrap_or_default(),
            size: Decimal::from_str(&trade_event.qty).unwrap_or_default(),
            side: Some(side),  // this is not provided in the trade event, but can be inferred from is_buyer_maker
            fee: dec!(0),
            fee_currency: None,
            time: DateTime::from_timestamp_millis(trade_event.trade_order_time as i64).unwrap_or_default(),
            is_buyer_maker: trade_event.is_buyer_maker,
            flow_source: FlowSource::Market,
        }
    }
}

impl TryFrom<WebsocketEvent> for MmCommand {
    type Error = anyhow::Error;

    fn try_from(event: WebsocketEvent) -> Result<Self, Self::Error> {
        match event {
            WebsocketEvent::OrderUpdate(order_update) => {
                Ok(MmCommand::OrderInfo(Box::new((*order_update).into())))
            }
            WebsocketEvent::BookTicker(book_ticker) => {
                //let event_time = book_ticker.event_time();
                let best_book: BestBook = (*book_ticker).into();
                Ok(MmCommand::BestBook(Box::new(best_book)))
            },
            WebsocketEvent::DepthOrderBook(depth) => {
                Ok(MmCommand::BidsAsks(Box::new({
                    let mut lob = LimitOrderBook::new_spot();
                    lob.bids.iter_mut().zip(depth.bids.iter()).for_each(|(bid, new_bid)| {
                        let (price, qty) = (Decimal::from_f64(new_bid.price).unwrap_or_default(), Decimal::from_f64(new_bid.qty).unwrap_or_default());
                        bid.0 = price;
                        bid.1 = qty;
                    });

                    lob.asks.iter_mut().zip(depth.asks.iter()).for_each(|(ask, new_ask)| {
                        let (price, qty) = (Decimal::from_f64(new_ask.price).unwrap_or_default(), Decimal::from_f64(new_ask.qty).unwrap_or_default());
                        ask.0 = price;
                        ask.1 = qty;
                    });

                    lob
                })))
            }
            WebsocketEvent::Trade(trade_event) => {
                //let event_time = trade_event.event_time();
                Ok(MmCommand::OrderFilled(Box::new((*trade_event).into())))
            },
            WebsocketEvent::AggTrade(trade_event) => {
                //let event_time = trade_event.event_time();
                Ok(MmCommand::OrderFilled(Box::new((*trade_event).into())))
            },
            WebsocketEvent::BalanceUpdate(balance_update) => {
                bail!("Unsupported WebsocketEvent BalanceUpdate for MmCommand conversion: {:?}", balance_update);
            }
            WebsocketEvent::AccountPositionUpdate(apu) => {
                //debug!("UserStream AccountPositionUpdate: {:#?}", account_position_update);
                let balances = apu.balances.into_iter().map(|b| {
                    Balance {
                        name: b.asset,
                        position: Decimal::from_f64(b.free).unwrap_or_default()
                    }
                }).collect::<Vec<Balance>>();

                Ok(MmCommand::PositionBalance(Box::new(balances)))
            }
            _ => {
                bail!("Unsupported WebsocketEvent for MmCommand conversion: {:?}", event);
            }
        }
    }
}

pub struct BncStreams {
    //pub account: Account,
    pub general: General,
    //pub user_stream: UserStream,
  
    //listen_key: String,
    //data_recipients: Arc<RwLock<HashMap<String, broadcast::Sender<BncCommand>>>>,
    /// Send data for all subscriptions to this channel
    sender: mpsc::Sender<MmCommand>,
    

    pub shutdown_rx: watch::Receiver<bool>,
    //It is still required to send a request to the /tickle endpoint every few minutes or when the session expires (/sso/validate is returning a 0)
    //tickle_timer: Interval,
}

async fn subscription_stream_event_handler(event: CombinedStreamEvent<WebsocketEventUntag>, limit_order_book: &mut LimitOrderBook, tx: &mpsc::Sender<MmCommand>, snapshot_last_update_id: Option<u64>) -> anyhow::Result<()>{
    
    match event.data {
        WebsocketEventUntag::WebsocketEvent(event) => {
            websocket_event_handler(event, limit_order_book, tx, snapshot_last_update_id).await?;
        },
        WebsocketEventUntag::Orderbook(orderbook) => {
            //info!("WebsocketEventUntag::Orderbook {orderbook:?}");

            limit_order_book.bids.iter_mut().zip(orderbook.bids.iter()).for_each(|(bid, new_bid)| {
                let (price, qty) = (Decimal::from_f64(new_bid.price).unwrap_or_default(), Decimal::from_f64(new_bid.qty).unwrap_or_default());
                bid.0 = price;
                bid.1 = qty;
            });

            limit_order_book.asks.iter_mut().zip(orderbook.asks.iter()).for_each(|(ask, new_ask)| {
                let (price, qty) = (Decimal::from_f64(new_ask.price).unwrap_or_default(), Decimal::from_f64(new_ask.qty).unwrap_or_default());
                ask.0 = price;
                ask.1 = qty;
            });

            //let lob = Arc::new(limit_order_book);
            tx.send(MmCommand::BidsAsks(Box::new(limit_order_book.clone()))).await?;
            log_channel_capacity(tx, "OrderBook", None);
        },
        WebsocketEventUntag::BookTicker(book_ticker) => {
            let event_time = book_ticker.event_time();
            let mut best_book: BestBook = (*book_ticker).into();
            best_book.set_market_type(limit_order_book.market_type);
            // book ticker is real time vs. book depth which is every 100ms, so update with real time data
            limit_order_book.bids[0].0 = best_book.bid_price();
            limit_order_book.bids[0].1 = best_book.bid_quantity();
            limit_order_book.asks[0].0 = best_book.ask_price();
            limit_order_book.asks[0].1 = best_book.ask_quantity();
            tx.send(MmCommand::BestBook(Box::new(best_book))).await?;
            log_channel_capacity(tx, "BookTicker", event_time);
        },
    }

    Ok(())
}

impl BncStreams {

    fn start_websocket(&self, market_names: &[String], include_trade_stream: bool, include_partial_book_depth: bool) -> tokio::task::JoinHandle<anyhow::Result<()>>{

        //BTCTUSD     0% maker / 0% taker fees, ~1.6b 24h volume
        //SOLUSDT     0.1% maker / 0.1% taker fees, ~50m 24h volume
        //SOLBUSD     0% maker / 0.1% taker fees, ~8.5m 24h volume
        //SOLTUSD     0% maker / 0.1% taker fees, ~90km 24h volume
    
        let market_name_clone = market_names.join(",") + " spot";
        let market: Market = Binance::new(None, None);    

        let mut endpoints: Vec<String> = market_names.iter().flat_map(|market_name| {
            let mut streams = vec![
                //format!("{}@trade", market_name),
                //format!("{}@depth@100ms", market_name),
                //format!("{}@bookTicker", market_name),
                book_ticker_stream(&market_name.to_lowercase())
            ];
            if include_trade_stream {
                streams.push(trade_stream(&market_name.to_lowercase()));
            }
            streams.into_iter()
        }).collect();

        if include_partial_book_depth {
            // always sends back 20 sorted levels
            market_names.iter().for_each(|market_name| {
                endpoints.push(partial_book_depth_stream(&market_name.to_lowercase(), 20, 100));
            });
            // up too thousands of updates
            //diff_book_depth_stream(&market_name.to_lowercase(), 100),
        }

        //let (tx, rx) = broadcast::channel::<BncCommand>(32);
        //self.data_recipients.write().unwrap().insert(market_name.to_string(),tx.clone());
        //let dr_clone = self.data_recipients.clone();
        
        //let keep_running = Arc::new(AtomicBool::new(true));
        let mut shutdown_clone = self.shutdown_rx.clone();
        let tx = self.sender.clone();
        let market_names_clone = market_names.to_owned();

        tokio::spawn(async move {

            // stream names are lowercase
            let mut limit_order_book: BTreeMap<String, LimitOrderBook> = BTreeMap::new();
            let mut snapshots: BTreeMap<String, OrderBook> = Default::default();
            for name in market_names_clone.iter() {
                let name_lowercase = name.to_lowercase();
                snapshots.insert(name_lowercase.clone(), market.get_custom_depth(name, 1000).await.unwrap());
                limit_order_book.insert(name_lowercase, LimitOrderBook::new_spot());
            }

            let mut connect_count = 1;
            loop {
                info!("LOB stream {:?} connecting attempt: {}", market_name_clone, connect_count);

                let mut web_socket = WebSockets::new(|_: CombinedStreamEvent<WebsocketEventUntag>| {Ok(())});
                match web_socket.connect_multiple(&endpoints).await {
                    Ok(_) => info!("LOB depth stream for {}", market_name_clone),
                    Err(error) => {
                        bail!("OrderBook data connection error: {:?}", error);
                    },
                }

                if let Some((ref mut ws_stream, _)) = web_socket.socket {
                    loop {
                        tokio::select! {
                            _ = shutdown_clone.changed() => {
                                info!("LOB stream {:?} shutdown received, shutting down", market_name_clone);
                                web_socket.disconnect().await.map_err(|e| error!("LOB stream {:?} disconnect error: {:?}", market_name_clone, e)).ok();
                                return Ok(());
                            }
                            Some(message) = ws_stream.next() => {  // this can stuck if no data is received
                                match message {
                                    Ok(msg) => {
                                        match msg {
                                            Message::Text(text) => {
                                                if text.is_empty() {
                                                    continue;
                                                }
                                                //debug!("LOB stream {:?} text: {:?}", market_name_clone, text);
                                                // "e" is a tag for marking different events (WebsocketEvent elements)
                                                if text.contains("\"e\":") {
                                                    match from_str::<CombinedStreamEvent<WebsocketEvent>>(&text) {
                                                        Ok(event) => {
                                                            // i.e. stream name
                                                            let lowercase_market_name = event.parse_stream().0;
                                                            let lob = limit_order_book.get_mut(&lowercase_market_name).unwrap();
                                                            let snapshot = snapshots.get(&lowercase_market_name).unwrap();
                                                            websocket_event_handler(event.data, lob, &tx, Some(snapshot.last_update_id)).await?;
                                                        },
                                                        Err(e) => {
                                                            error!("LOB stream {:?} event parse error: {:?}\ntext: {:?}", market_name_clone, e, text);
                                                            continue;
                                                        }
                                                    }
                                                } else {
                                                    match from_str::<CombinedStreamEvent<WebsocketEventUntag>>(&text) {
                                                        Ok(event) => {
                                                            // i.e. stream name
                                                            let lowercase_market_name = event.parse_stream().0;
                                                            let lob = limit_order_book.get_mut(&lowercase_market_name).unwrap();
                                                            let snapshot = snapshots.get(&lowercase_market_name).unwrap();
                                                            subscription_stream_event_handler(event, lob, &tx, Some(snapshot.last_update_id)).await?;
                                                        },
                                                        Err(e) => {
                                                            error!("LOB stream {:?} event parse error: {:?}\ntext: {:?}", market_name_clone, e, text);
                                                            continue;
                                                        }
                                                    }
                                                }
                                            },
                                            Message::Ping(content) => {
                                                //ws_sender.send(msg).await;
                                                ws_stream.send(Message::Pong(content)).await.map_err(|e| error!("LOB stream {:?} pong error: {:?}", market_name_clone, e)).ok();
                                            },
                                            Message::Pong(_) | Message::Binary(_) => {
                                                debug!("LOB stream {:?} ping/pong/binary: {:?}", market_name_clone, msg);
                                            },
                                            Message::Close(close_frame) => {
                                                error!("LOB stream {:?} closed {:?}", market_name_clone, close_frame);
                                                web_socket.disconnect().await.map_err(|e| error!("LOB stream {:?} disconnect error: {:?}", market_name_clone, e)).ok();
                                                break;   // this will reconnect
                                            },
                                            Message::Frame(frame) => {
                                                debug!("LOB stream {:?} frame: {:?}", market_name_clone, frame);
                                            },
                                        }
                                    }
                                    Err(error) => {
                                        error!("LOB stream {:?} event_loop error: {:?}", market_name_clone, error);
                                        web_socket.disconnect().await.map_err(|e| error!("LOB stream {:?} disconnect error: {:?}", market_name_clone, e)).ok();
                                        break;  // this will reconnect
                                    }
                                }
                            }
                        }
                    }
                }
                else {
                    error!("LOB stream {:?} socket is None", market_name_clone);
                }

                connect_count += 1;
            }
        })

    }


}


impl ExchangeStreams for BncStreams {

    fn new(shutdown_rx: watch::Receiver<bool>, sender: mpsc::Sender<MmCommand>) -> Self {
        let general: General = Binance::new_with_env(&Config::default());


        Self{general, sender, shutdown_rx}
    }

    fn start_user_stream(&self) -> tokio::task::JoinHandle<()> {

        let sender_user_stream = self.sender.clone();
        let mut shutdown_clone = self.shutdown_rx.clone();
        // TODO move this to separate function
        tokio::spawn(async move {
            let user_stream: UserStream = Binance::new_with_env(&Config::default());

            let mut limit_order_book = LimitOrderBook::new_spot();

            loop {
                match user_stream.start().await {
                    Ok(answer) => {
                        let listen_key = answer.listen_key;
                
                        let mut web_socket: WebSockets<'_, WebsocketEvent> = WebSockets::new(|_event: WebsocketEvent|{ Ok(()) });                
                        match web_socket.connect(&listen_key).await {
                            Ok(_) => info!("UserStream connected to listen_key: {:?}", listen_key),
                            Err(e) => {
                                error!("UserStream connection error: {:?}", e);
                                user_stream.close(&listen_key).await.map_err(|e| error!("UserStream close error: {:?}", e)).ok();
                                tokio::time::sleep(tokio::time::Duration::from_secs(1)).await;
                                continue;
                            }
                        }
                        if let Some((ref mut ws_stream, _)) = web_socket.socket {
                            //let (mut ws_sender, mut ws_receiver) = ws_stream.split();
                            let mut interval = tokio::time::interval(tokio::time::Duration::from_secs(30 * 60));
                            loop {
                                 if ws_stream.is_terminated() {
                                    error!("UserStream terminated");
                                    user_stream.close(&listen_key).await.map_err(|e| error!("UserStream close error: {:?}", e)).ok();
                                    break;
                                 }
                                tokio::select! {
                                    _ = shutdown_clone.changed() => {
                                        info!("UserStream shutdown received, shutting down");
                                        web_socket.disconnect().await.map_err(|e| error!("UserStream disconnect error: {:?}", e)).ok();
                                        return;
                                    }
                                    _ = interval.tick() => {
                                        ws_stream.send(Message::Ping(vec![])).await.map_err(|e| error!("UserStream send ping error: {:?}", e)).ok();
                                        
                                        if let Err(e) = user_stream.keep_alive(&listen_key).await {
                                            error!("UserStream send keep alive error: {:?}", e);
                                            break;
                                        }
                                    }
                                    // TODO handle reconnection if disconnected
                                    message = ws_stream.next() => {  // this can stuck if no data is received
                                        match message {
                                            Some(Ok(msg)) => {
                                                match msg {
                                                    Message::Text(text) => {
                                                        if text.is_empty() {
                                                            continue;
                                                        }
                                                        match from_str(&text) {
                                                            Ok(event) => {
                                                                match websocket_event_handler(event, &mut limit_order_book, &sender_user_stream, None).await {
                                                                    Ok(_) => {}
                                                                    Err(e) => {
                                                                        // no one is listening anymore
                                                                        error!("UserStream event_handler error: {:?}", e);
                                                                        user_stream.close(&listen_key).await.map_err(|e| error!("UserStream close error: {:?}", e)).ok();
                                                                        web_socket.disconnect().await.map_err(|e| error!("UserStream disconnect error: {:?}", e)).ok();
                                                                        return;
                                                                    }
                                                                }
                                                            }
                                                            Err(e) => {
                                                                error!("UserStream event parse error: {:?}\ntext: {:?}", e, text);
                                                            }
                                                        }
                                                    }
                                                    Message::Ping(content) => {
                                                        debug!("UserStream server ping: {:?}", content);
                                                        ws_stream.send(Message::Pong(content)).await.map_err(|e| error!("UserStream pong error: {:?}", e)).ok();
                                                    },
                                                    Message::Pong(_) | Message::Binary(_) => {
                                                        debug!("UserStream pong/binary: {:?}", msg);
                                                    },
                                                    Message::Close(close_frame) => {
                                                        error!("UserStream closed {:?}", close_frame);
                                                        user_stream.close(&listen_key).await.map_err(|e| error!("UserStream close error: {:?}", e)).ok();
                                                        web_socket.disconnect().await.map_err(|e| error!("UserStream disconnect error: {:?}", e)).ok();
                                                        break;
                                                    },
                                                    Message::Frame(frame) => {
                                                        debug!("UserStream frame: {:?}", frame);
                                                    },
                                                }
                                            }
                                            Some(Err(error)) => {
                                                error!("UserStream event_loop error: {:?}", error);
                                                web_socket.disconnect().await.map_err(|e| error!("UserStream disconnect error: {:?}", e)).ok();
                                                break;
                                            }
                                            None => {
                                                error!("UserStream ws_stream.next() returned None");
                                                web_socket.disconnect().await.map_err(|e| error!("UserStream disconnect error: {:?}", e)).ok();
                                                break;
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    },
                    Err(e) => {
                        error!("Unable to start an User Stream: {:?}", e);
                        match e {
                            Error::Unauthorized | Error::ServiceUnavailable | Error::InternalServerError => {
                                error!("Stopping User Stream");
                                break;
                            }
                            _ => {
                                info!("Restarting User Stream");
                                tokio::time::sleep(tokio::time::Duration::from_secs(1)).await;
                                continue;
                            }
                        }
                    }
                }
            }
        })
    }

    fn subscribe_to_spots(&self, market: &[StrategyMarket], include_trade_stream: bool, include_partial_book_depth: bool) -> tokio::task::JoinHandle<anyhow::Result<()>> {

        let is_spot_market_type = market.iter().all(|m| m.market_type() == MarketType::Spot);
        let is_perpetual_market_type = market.iter().all(|m| m.market_type() == MarketType::Perpetual);

        // support this way to allow subscribing to multiple markets at once for older code
        if is_spot_market_type {
            let names = market.iter().map(|m| m.name_clone()).collect::<Vec<String>>();
            self.start_websocket(&names, include_trade_stream, include_partial_book_depth)
        }
        else if is_perpetual_market_type {
            self.subscribe_to_perpetuals(market, include_trade_stream, include_partial_book_depth)
        }
        else if !is_spot_market_type && !is_perpetual_market_type {
            tokio::spawn(async move {
                Err(anyhow::anyhow!("BncStreams::subscribe_to: all markets must be of the same type (Spot or Perpetual)"))
            })
        }
        else {
            tokio::spawn(async move {
                Err(anyhow::anyhow!("BncStreams::subscribe_to: unsupported market type"))
            })
        }
    }

    fn subscribe_to_perpetuals(&self, markets: &[StrategyMarket], include_trade_stream: bool, include_partial_book_depth: bool) -> tokio::task::JoinHandle<anyhow::Result<()>> {
        let mut shutdown_rx = self.shutdown_rx.clone();
        let tx = self.sender.clone();

        let mut endpoints = vec![];
        let mut market_names = vec![];
        for market in markets {
            let market_name_clone = market.name_clone().to_lowercase();
            endpoints.push(book_ticker_stream(&market_name_clone));
            if include_trade_stream {
                endpoints.push(trade_stream(&market_name_clone));
            }
            if include_partial_book_depth {
                endpoints.push(partial_book_depth_stream(&market_name_clone, 20, 100));
            }
            market_names.push(market_name_clone);
        }

        let market_names_all = market_names.join(",") + " perp";

        tokio::spawn(async move {
            let mut connect_count = 1;
            let mut limit_order_book = LimitOrderBook::new_perp();
            loop {
                info!("Perp stream {:?} connecting attempt: {}", market_names_all, connect_count);

                let mut web_socket = WebSockets::new(|_: CombinedStreamEvent<WebsocketEventUntag>| {Ok(())});
                match web_socket.connect_multiple_futures(&endpoints).await {
                    Ok(_) => info!("Perp depth stream for {}", market_names_all),
                    Err(error) => {
                        bail!("OrderBook data connection error: {:?}", error);
                    },
                }

                if let Some((ref mut ws_stream, _)) = web_socket.socket {
                    loop {
                        tokio::select! {
                            _ = shutdown_rx.changed() => {
                                info!("Perp stream {:?} shutdown received, shutting down", market_names_all);
                                web_socket.disconnect().await.map_err(|e| error!("Perp stream {:?} disconnect error: {:?}", market_names_all, e)).ok();
                                return Ok(());
                            }
                            Some(message) = ws_stream.next() => {  // this can stuck if no data is received
                                match message {
                                    Ok(msg) => {
                                        match msg {
                                            Message::Text(text) => {
                                                if text.is_empty() {
                                                    continue;
                                                }
                                                //debug!("Perp stream {:?} text: {:?}", market_name_clone, text);
                                                // "e" is a tag for marking different events (WebsocketEvent elements)
                                                if text.contains("\"e\":") {
                                                    match from_str::<CombinedStreamEvent<WebsocketEvent>>(&text) {
                                                        Ok(combined) => {
                                                            //debug!("LOB stream WebsocketEvent {:?} event: {:?}", market_name_clone, event);
                                                            //let lowercase_market_name = event.parse_stream().0;
                                                            //let mut lob = limit_order_book.get_mut(&lowercase_market_name).unwrap();
                                                            //let snapshot = snapshots.get(&lowercase_market_name).unwrap();
                                                            websocket_event_handler(combined.data, &mut limit_order_book, &tx, None).await?;
                                                        },
                                                        Err(e) => {
                                                            error!("Perp stream {:?} event parse error: {:?}\ntext: {:?}", market_names_all, e, text);
                                                            continue;
                                                        }
                                                    }
                                                } else {
                                                    match from_str::<CombinedStreamEvent<WebsocketEventUntag>>(&text) {
                                                        Ok(event) => {
                                                            debug!("Perp stream WebsocketEventUntag {:?} event: {:?}", market_names_all, event);
                                                            // i.e. stream name
                                                            //let lowercase_market_name = event.parse_stream().0;
                                                            //let mut lob = limit_order_book.get_mut(&lowercase_market_name).unwrap();
                                                            //let snapshot = snapshots.get(&lowercase_market_name).unwrap();
                                                            subscription_stream_event_handler(event, &mut limit_order_book, &tx, None).await?;
                                                        },
                                                        Err(e) => {
                                                            error!("Perp stream {:?} event parse error: {:?}\ntext: {:?}", market_names_all, e, text);
                                                            continue;
                                                        }
                                                    }
                                                }
                                            },
                                            Message::Ping(content) => {
                                                //ws_sender.send(msg).await;
                                                ws_stream.send(Message::Pong(content)).await.map_err(|e| error!("Perp stream {:?} ping error: {:?}", market_names_all, e)).ok();
                                            },
                                            Message::Pong(_) | Message::Binary(_) => {
                                                debug!("Perp stream {:?} ping/pong/binary: {:?}", market_names_all, msg);
                                            },
                                            Message::Close(close_frame) => {
                                                error!("Perp stream {:?} closed {:?}", market_names_all, close_frame);
                                                web_socket.disconnect().await.map_err(|e| error!("Perp stream {:?} disconnect error: {:?}", market_names_all, e)).ok();
                                                break;   // this will reconnect
                                            },
                                            Message::Frame(frame) => {
                                                debug!("Perp stream {:?} frame: {:?}", market_names_all, frame);
                                            },
                                        }
                                    }
                                    Err(error) => {
                                        error!("Perp stream {:?} event_loop error: {:?}", market_names_all, error);
                                        web_socket.disconnect().await.map_err(|e| error!("Perp stream {:?} disconnect error: {:?}", market_names_all, e)).ok();
                                        break;  // this will reconnect
                                    }
                                }
                            }
                        }
                    }
                }
                else {
                    error!("Perp stream {:?} socket is None", market_names_all);
                }

                connect_count += 1;
            }
        })
    }

}

// ── Zero-copy event structs for the blocking perp stream ─────────────────────
//
// The blocking thread subscribes to exactly two Binance futures streams:
//   solusdt@bookTicker  →  BncBookTick
//   solusdt@aggTrade    →  BncAggTrade
//
// All string-encoded fields (prices, quantities, symbol) are borrowed as &str
// slices directly from the raw JSON buffer — zero heap allocations during
// deserialization.  A lightweight BncEventTag struct peeks at the "e" field to
// dispatch without parsing the full event twice into owned Strings.

/// Peek at the `"e"` field to select the right parser — one tiny scan, no allocs.
#[derive(serde::Deserialize)]
struct BncEventTag<'a> {
    #[serde(rename = "e")]
    event_type: &'a str,
}

/// Wrapper that Binance applies to combined-stream messages:
///   `{"stream":"solusdt@bookTicker","data":{ ...raw event... }}`
///
/// `data` is kept as a borrowed `RawValue` so we can pick the right inner
/// deserializer without re-parsing the entire payload.
#[derive(serde::Deserialize)]
struct BncCombinedFrame<'a> {
    #[allow(dead_code)] stream: &'a str,
    #[serde(borrow)]
    data:   &'a serde_json::value::RawValue,
}

/// Reply to `SUBSCRIBE` / `LIST_SUBSCRIPTIONS` / errors on the WS control
/// channel.  Either field may be absent depending on the request type, but
/// `id` is always present, so we use it to disambiguate from data frames.
#[derive(serde::Deserialize)]
struct BncControlResp<'a> {
    id:     u64,
    #[serde(default, borrow)]
    result: Option<&'a serde_json::value::RawValue>,
    #[serde(default, borrow)]
    error:  Option<&'a serde_json::value::RawValue>,
}

/// Futures bookTicker — bid/ask strings borrowed from the JSON buffer.
///
/// Field `"a"` is ask price here (not agg_id as in aggTrade).
#[derive(serde::Deserialize)]
#[allow(dead_code)] // fields mirror the JSON wire shape; not all are consumed
struct BncBookTick<'a> {
    #[serde(rename = "s")] symbol:     &'a str,
    #[serde(rename = "b")] bid:        &'a str,
    #[serde(rename = "B")] bid_qty:    &'a str,
    #[serde(rename = "a")] ask:        &'a str,
    #[serde(rename = "A")] ask_qty:    &'a str,
    #[serde(rename = "E")] event_time: Option<u64>,
}

/// Futures aggTrade — price/qty strings borrowed from the JSON buffer.
///
/// Field `"a"` is aggregate trade ID here (not ask price as in bookTicker).
#[derive(serde::Deserialize)]
#[allow(dead_code)] // fields mirror the JSON wire shape; not all are consumed
struct BncAggTrade<'a> {
    #[serde(rename = "s")] symbol:         &'a str,
    #[serde(rename = "a")] agg_id:         u64,
    #[serde(rename = "p")] price:          &'a str,
    #[serde(rename = "q")] qty:            &'a str,
    #[serde(rename = "T")] trade_time:     u64,
    #[serde(rename = "m")] is_buyer_maker: bool,
}

fn bnc_book_tick_to_best_book(
    tick:        BncBookTick<'_>,
    market_type: MarketType,
    market_name: &str,
) -> Option<BestBook> {
    let mut bb = match market_type {
        MarketType::Perpetual => BestBook::new_perp(ExchangeName::Binance, market_name),
        _                     => BestBook::new_spot(ExchangeName::Binance, market_name),
    };
    // Parse directly to Decimal — avoids the f64 intermediate and precision loss
    // of the existing string_or_float → set_bid_f64 path.
    bb.set_bid(Decimal::from_str(tick.bid).ok()?, Decimal::from_str(tick.bid_qty).ok()?);
    bb.set_ask(Decimal::from_str(tick.ask).ok()?, Decimal::from_str(tick.ask_qty).ok()?);
    bb.server_time = tick.event_time
        .and_then(|et| DateTime::from_timestamp_millis(et as i64))
        .unwrap_or_else(|| chrono::Utc::now() - chrono::Duration::milliseconds(100));
    bb.last_update = chrono::Utc::now();
    Some(bb)
}

fn bnc_agg_trade_to_mm_trade(trade: BncAggTrade<'_>, market_name: Arc<str>) -> Option<MmTrade> {
    let side = if trade.is_buyer_maker { StrategySide::Sell } else { StrategySide::Buy };
    Some(MmTrade {
        market_name,
        id:             trade.agg_id.to_string(),
        order_id:       None,
        price:          Decimal::from_str(trade.price).ok()?,
        size:           Decimal::from_str(trade.qty).ok()?,
        side:           Some(side),
        fee:            dec!(0),
        fee_currency:   None,
        time:           DateTime::from_timestamp_millis(trade.trade_time as i64).unwrap_or_default(),
        is_buyer_maker: trade.is_buyer_maker,
        flow_source:    FlowSource::Market,
    })
}

/// Decode one inner event payload (the `data` field of a combined-stream
/// frame, or a raw single-stream frame) and forward the resulting
/// `MmCommand`.  Returns `false` if the channel was closed (caller stops).
fn dispatch_bnc_event(
    s:               &str,
    market_name:     &str,
    market_name_arc: &Arc<str>,
    market_type:     MarketType,
    bnc_tx:          &CrossbeamSender<MmCommand>,
) -> bool {
    let event_tag = match from_str::<BncEventTag>(s) {
        Ok(t)  => t,
        Err(e) => {
            error!("Perp stream {} tag parse: {e} — raw: {s}", market_name);
            return true;
        }
    };
    match event_tag.event_type {
        "bookTicker" => {
            match from_str::<BncBookTick>(s) {
                Ok(tick) => match bnc_book_tick_to_best_book(tick, market_type, market_name) {
                    Some(bb) => {
                        if bnc_tx.send(MmCommand::BestBook(Box::new(bb))).is_err() {
                            error!("Perp stream {} channel closed, stopping", market_name);
                            return false;
                        }
                    }
                    None => error!("Perp stream {} bookTicker: incomplete price data", market_name),
                },
                Err(e) => error!("Perp stream {} bookTicker deserialize: {e}", market_name),
            }
        }
        "aggTrade" => {
            match from_str::<BncAggTrade>(s) {
                Ok(trade) => match bnc_agg_trade_to_mm_trade(trade, market_name_arc.clone()) {
                    Some(mt) => {
                        if bnc_tx.send(MmCommand::OrderFilled(Box::new(mt))).is_err() {
                            error!("Perp stream {} channel closed, stopping", market_name);
                            return false;
                        }
                    }
                    None => error!("Perp stream {} aggTrade: parse failed", market_name),
                },
                Err(e) => error!("Perp stream {} aggTrade deserialize: {e}", market_name),
            }
        }
        other => debug!("Perp stream {} unhandled event '{}': {s}", market_name, other),
    }
    true
}

/// Run the Binance combined-stream WS loop.  Decodes either raw
/// (`{"e":"bookTicker",...}`) or combined-stream-wrapped
/// (`{"stream":"solusdt@bookTicker","data":{...}}`) frames and dispatches.
///
/// `subscribe_streams` is the explicit list of stream names (e.g.
/// `["solusdt@bookTicker"]`) the loop SUBSCRIBE-confirms after handshake.
/// Should match the URL's `?streams=…` set; the URL alone is usually enough
/// to subscribe, but the explicit SUBSCRIBE + LIST_SUBSCRIPTIONS reply is
/// kept as a diagnostic.
fn run_bnc_combined_stream(
    url:               &Url,
    market_name:       &str,
    market_name_arc:   Arc<str>,
    market_type:       MarketType,
    bnc_tx:            CrossbeamSender<MmCommand>,
    shutdown:          Arc<AtomicBool>,
    subscribe_streams: &[String],
) -> anyhow::Result<()> {
    // One-shot acknowledgement that the first non-empty Text frame has
    // arrived on this connection.  Resets on each reconnect so the log
    // shows when traffic resumes after a drop.  Set on each (re)connect below
    // before any frame is read.
    let mut first_frame_logged;

    loop {
        if shutdown.load(Ordering::Relaxed) {
            break;
        }

        debug!("Connecting to Binance perp combined stream at {:?}", url);
        let (mut socket, response) = match ws_connect(url.as_str()) {
            Ok(conn) => conn,
            Err(e) => {
                error!("Perp stream {} connect error: {e}", market_name);
                std::thread::sleep(std::time::Duration::from_secs(5));
                continue;
            }
        };
        debug!("Perp stream {} connected (HTTP {})", market_name, response.status());
        first_frame_logged = false;

        // Belt-and-suspenders: the URL ?streams=... should auto-subscribe,
        // but Binance has been observed to silently drop streams.  Send an
        // explicit SUBSCRIBE for *exactly* the streams matching the URL's
        // category, then LIST_SUBSCRIPTIONS so the reply tells us which
        // streams the server believes we're on.  Mixing categories on one
        // base path (e.g. SUBSCRIBE aggTrade on /public) yields an error
        // from Binance, so the subscribe set must match the URL.
        let params = subscribe_streams.iter()
            .map(|s| format!("\"{}\"", s))
            .collect::<Vec<_>>()
            .join(",");
        let sub_msg = format!(r#"{{"method":"SUBSCRIBE","params":[{params}],"id":1}}"#);
        if let Err(e) = socket.send(WsMessage::Text(sub_msg.into())) {
            error!("Perp stream {} SUBSCRIBE send error: {e}", market_name);
        }
        if let Err(e) = socket.send(WsMessage::Text(r#"{"method":"LIST_SUBSCRIPTIONS","id":2}"#.into())) {
            error!("Perp stream {} LIST_SUBSCRIPTIONS send error: {e}", market_name);
        }

        loop {
            let msg = match socket.read() {
                Ok(m) => m,
                Err(e) => {
                    error!("Perp stream {} read error: {e}", market_name);
                    break; // reconnect
                }
            };
            match msg {
                WsMessage::Text(text) => {
                    if text.is_empty() { continue; }
                    let s = text.as_str();
                    if !first_frame_logged {
                        info!("Perp stream {} first frame: {}", market_name, s);
                        first_frame_logged = true;
                    }
                    // Three frame shapes we may see:
                    //   1. Control reply  `{"id":N,"result":...}` or `{"id":N,"error":...}`
                    //   2. Combined-stream event `{"stream":"X","data":{...}}`
                    //   3. Raw single-stream event `{"e":"...",...}` (defensive fallback)
                    if let Ok(ctrl) = from_str::<BncControlResp>(s) {
                        info!(
                            "Perp stream {} control id={} result={:?} error={:?}",
                            market_name, ctrl.id,
                            ctrl.result.map(|r| r.get()),
                            ctrl.error.map(|e| e.get()),
                        );
                    } else if let Ok(frame) = from_str::<BncCombinedFrame>(s) {
                        if !dispatch_bnc_event(frame.data.get(), market_name, &market_name_arc, market_type, &bnc_tx) {
                            return Ok(());
                        }
                    } else if !dispatch_bnc_event(s, market_name, &market_name_arc, market_type, &bnc_tx) {
                        return Ok(());
                    }
                }
                WsMessage::Binary(bin)         => debug!("Perp stream {} binary: {:?}", market_name, bin),
                WsMessage::Ping(content)       => {
                    if let Err(e) = socket.send(WsMessage::Pong(content)) {
                        error!("Perp stream {} pong send error: {e}", market_name);
                        break;
                    }
                }
                WsMessage::Pong(pong)          => debug!("Perp stream {} pong: {:?}", market_name, pong),
                WsMessage::Close(close_frame)  => { error!("Perp stream {} closed {:?}", market_name, close_frame); break; }
                WsMessage::Frame(frame)        => debug!("Perp stream {} frame: {:?}", market_name, frame),
            }
            if shutdown.load(Ordering::Relaxed) {
                debug!("Perp stream {} shutting down", market_name);
                return Ok(());
            }
        }

        std::thread::sleep(std::time::Duration::from_secs(2));
    }
    Ok(())
}

/// Spawn a blocking [`std::thread`] that connects to the Binance perpetual
/// combined-stream WebSocket and forwards decoded [`MmCommand`]s over a
/// crossbeam channel.
///
/// Per the 2026-04-23 URL migration, Binance segregates futures market data
/// across THREE base paths:
///   - `/public`  — high-frequency book updates (bookTicker, depth, etc.)
///   - `/market`  — regular market data (aggTrade, kline, mark, etc.)
///   - `/private` — authenticated user data (orderUpdate, accountUpdate)
///
/// A single connection on `/market` delivers aggTrade but *not* bookTicker,
/// and vice-versa.  To get the full feed microalpha + cross-venue-maker
/// need (BBO drift signal + tape activity), we open two combined-stream
/// connections in two child threads and merge them onto the same crossbeam
/// channel.  Both threads share the same `bnc_tx` and exit when `shutdown`
/// flips.
///
/// Docs: https://developers.binance.com/docs/derivatives/usds-margined-futures/websocket-market-streams/Important-WebSocket-Change-Notice
pub fn start_bnc_stream_thread(
    market: &StrategyMarket,
    bnc_tx: CrossbeamSender<MmCommand>,
    shutdown: Arc<AtomicBool>,
) -> std::thread::JoinHandle<anyhow::Result<()>> {
    let market_name = market.name_clone();
    let market_type = market.market_type();
    std::thread::spawn(move || {
        let market_name_arc: Arc<str> = Arc::from(market_name.as_str());
        let name_lowercase = market_name.to_lowercase();

        let public_url = Url::parse(&format!(
            "wss://fstream.binance.com/public/stream?streams={name_lowercase}@bookTicker"
        ))?;
        let market_url = Url::parse(&format!(
            "wss://fstream.binance.com/market/stream?streams={name_lowercase}@aggTrade"
        ))?;
        let public_streams = vec![format!("{name_lowercase}@bookTicker")];
        let market_streams = vec![format!("{name_lowercase}@aggTrade")];

        let public_handle = {
            let market_name     = market_name.clone();
            let market_name_arc = market_name_arc.clone();
            let bnc_tx          = bnc_tx.clone();
            let shutdown        = shutdown.clone();
            std::thread::spawn(move || {
                run_bnc_combined_stream(&public_url, &market_name, market_name_arc, market_type, bnc_tx, shutdown, &public_streams)
            })
        };
        let market_handle = {
            let market_name     = market_name.clone();
            let market_name_arc = market_name_arc.clone();
            let bnc_tx          = bnc_tx.clone();
            let shutdown        = shutdown.clone();
            std::thread::spawn(move || {
                run_bnc_combined_stream(&market_url, &market_name, market_name_arc, market_type, bnc_tx, shutdown, &market_streams)
            })
        };

        let public_result = public_handle.join().map_err(|_| anyhow::anyhow!("public stream thread panicked"))?;
        let market_result = market_handle.join().map_err(|_| anyhow::anyhow!("market stream thread panicked"))?;
        public_result?;
        market_result?;
        Ok(())
    })
}

impl BlockingExchangeStreams for BncStreams {
    fn start_stream_thread(
        market: &StrategyMarket,
        sender: CrossbeamSender<MmCommand>,
        shutdown: Arc<AtomicBool>,
    ) -> std::thread::JoinHandle<anyhow::Result<()>> {
        start_bnc_stream_thread(market, sender, shutdown)
    }
}

async fn websocket_event_handler(event: WebsocketEvent, limit_order_book: &mut LimitOrderBook, bnc_sender: &mpsc::Sender<MmCommand>, snapshot_last_update_id: Option<u64>) -> anyhow::Result<()> {

    match event {
        WebsocketEvent::OrderUpdate(order_update) => {
            warn!("OrderUpdate: {:#?}", order_update);
            log_channel_capacity(bnc_sender, "OrderUpdate", order_update.event_time());

            /* let data_recipients = dr_clone.read().unwrap();
            data_recipients.iter().for_each(|(market, sender)| {
                if market == &order_update.symbol {
                    sender.send(BncCommand::OrderInfo(*order_update.clone())).map_err(|err| error!("broadcast send error: {:?}", err)).ok();
                }
            }); */
            bnc_sender.send(MmCommand::OrderInfo(Box::new((*order_update).into()))).await.map_err(|err| anyhow::anyhow!("bnc OrderInfo mpsc sender error: {:?}", err))?;
        }
        WebsocketEvent::BookTicker(book_ticker) => {
            let event_time = book_ticker.event_time();
            let mut best_book: BestBook = (*book_ticker).into();

            {
                best_book.set_market_type(limit_order_book.market_type);
                // book ticker is real time vs. book depth which is every 100ms, so update with real time data
                limit_order_book.bids[0].0 = best_book.bid_price();
                limit_order_book.bids[0].1 = best_book.bid_quantity();
                limit_order_book.asks[0].0 = best_book.ask_price();
                limit_order_book.asks[0].1 = best_book.ask_quantity();
            }
  
            bnc_sender.send(MmCommand::BestBook(Box::new(best_book))).await?;
            log_channel_capacity(bnc_sender, "BookTicker", event_time);
        },
        WebsocketEvent::DepthOrderBook(depth) => {
            //info!("DepthOrderBook: {:#?}", depth);
    
            if snapshot_last_update_id.is_some_and(|id| depth.final_update_id > id) {
                limit_order_book.bids.iter_mut().zip(depth.bids.iter()).for_each(|(bid, new_bid)| {
                    let (price, qty) = (Decimal::from_f64(new_bid.price).unwrap_or_default(), Decimal::from_f64(new_bid.qty).unwrap_or_default());
                    bid.0 = price;
                    bid.1 = qty;
                });
    
                limit_order_book.asks.iter_mut().zip(depth.asks.iter()).for_each(|(ask, new_ask)| {
                    let (price, qty) = (Decimal::from_f64(new_ask.price).unwrap_or_default(), Decimal::from_f64(new_ask.qty).unwrap_or_default());
                    ask.0 = price;
                    ask.1 = qty;
                });

                bnc_sender.send(MmCommand::BidsAsks(Box::new(limit_order_book.clone()))).await?;
                log_channel_capacity(bnc_sender, "DepthOrderBook", depth.event_time());
            }
            else {
                info!("DepthOrderBook: {:#?} is older than snapshot last_update_id: {:#?}", depth, snapshot_last_update_id);
            }
        }
        WebsocketEvent::Trade(trade_event) => {
            //info!("Trade: {:#?}", trade);
            let event_time = trade_event.event_time();
            //let trade: MmTrade = (*trade_event).into();
            bnc_sender.send(MmCommand::OrderFilled(Box::new((*trade_event).into()))).await?;
            log_channel_capacity(bnc_sender, "Trade", event_time);
        },
        WebsocketEvent::BalanceUpdate(balance_update) => {
            debug!("UserStream BalanceUpdate: {:#?}", balance_update);
        }
        WebsocketEvent::AccountPositionUpdate(apu) => {
            //debug!("UserStream AccountPositionUpdate: {:#?}", account_position_update);
            let balances = apu.balances.into_iter().map(|b| {
                Balance {
                    name: b.asset,
                    position: Decimal::from_f64(b.free).unwrap_or_default()
                }
            }).collect::<Vec<Balance>>();

            bnc_sender.send(MmCommand::PositionBalance(Box::new(balances))).await.map_err(|err| anyhow::anyhow!("bnc PositionBalance mpsc sender error: {:?}", err))?;
        }
        other => {
            error!("Unhandled Event: {:#?}", other)
        }
    }
    Ok(())

}