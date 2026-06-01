
pub mod model;

use std::str::FromStr;

use chrono::DateTime;
use futures::TryStreamExt;
use kucoin_api::websocket::KucoinWebsocket;
use num::FromPrimitive;
use rust_decimal::Decimal;
use tokio::sync::mpsc;
use tracing::{debug, error};

use kucoin_api::failure;
//use kucoin_api::tokio::stream::StreamExt;
use kucoin_api::client::{Kucoin, Credentials, KucoinEnv};
use kucoin_api::model::websocket::{FutSymbolTicker, KucoinWebsocketMsg, SymbolTicker, WSResp, WSTopic, WSType};
use kucoin_api::tokio;
use crate::model::{BestBook, ExchangeName, ExchangeStreams, MarketType, MmCommand, StrategyMarket};

pub struct LocalSymbolTicker(WSResp<SymbolTicker>);
impl From<LocalSymbolTicker> for BestBook {
    fn from(local_resp: LocalSymbolTicker) -> Self {
        let resp = local_resp.0;
        // Add your conversion logic here
        let mut bb = BestBook::new_spot(ExchangeName::Kucoin, &resp.topic);
        let bid = Decimal::from_str(&resp.data.best_bid).unwrap_or_default();
        let bid_size = Decimal::from_str(&resp.data.best_bid_size).unwrap_or_default();

        let ask = Decimal::from_str(&resp.data.best_ask).unwrap_or_default();
        let ask_size = Decimal::from_str(&resp.data.best_ask_size).unwrap_or_default();
        bb.set_bid(bid, bid_size);
        bb.set_ask(ask, ask_size);

        //bb.server_time = DateTime::from_timestamp_nanos(resp.data.sequence);
        bb
    }
}

pub struct LocalFutSymbolTicker(WSResp<FutSymbolTicker>);
impl From<LocalFutSymbolTicker> for BestBook {
    fn from(local_resp: LocalFutSymbolTicker) -> Self {
        let resp = local_resp.0;
        // Add your conversion logic here
        let mut bb = BestBook::new_perp(ExchangeName::Kucoin, &resp.data.symbol);
        let bid = Decimal::from_str(&resp.data.best_bid_price).unwrap_or_default();
        let bid_size = Decimal::from_f64(resp.data.best_bid_size).unwrap_or_default();

        let ask = Decimal::from_str(&resp.data.best_ask_price).unwrap_or_default();
        let ask_size = Decimal::from_f64(resp.data.best_ask_size).unwrap_or_default();
        bb.set_bid(bid, bid_size);
        bb.set_ask(ask, ask_size);

        bb.server_time = DateTime::from_timestamp_nanos(resp.data.ts);
        bb
    }
}


pub struct KucoinStreams {
    shutdown: tokio::sync::watch::Receiver<bool>,
    sender: mpsc::Sender<crate::model::MmCommand>,
    //url: String,
    //websocket: KucoinWebsocket,
}

impl KucoinStreams {

    pub fn subscribe_to(&self, market: &[crate::model::StrategyMarket], _include_trade_stream: bool, _include_book_depth: bool) -> tokio::task::JoinHandle<anyhow::Result<()>> {
        
        let mut shutdown = self.shutdown.clone();
        let sender = self.sender.clone();

        //let market_names = market.iter().map(|m| m.name_clone()).collect::<Vec<String>>();
        let spots: Vec<&StrategyMarket> = market.iter().filter(|m| m.market_type() == MarketType::Spot).collect();
        let futures: Vec<&StrategyMarket> = market.iter().filter(|m| m.market_type() == MarketType::Perpetual).collect();

        let spot_names = spots.iter().map(|m| m.name_clone()).collect::<Vec<String>>();
        let future_names = futures.iter().map(|m| m.name_clone()).collect::<Vec<String>>();
        debug!("Kucoin spot names: {:?} future names: {:?}", spot_names, future_names);

        tokio::spawn(async move {
            let (url, mut websocket) = _build_websocket().await.map_err(|e| {
                anyhow::anyhow!("Unable to create Kucoin websocket: {:?}", e)
            })?;

            // Generate a Vec<WSTopic> of desired subs. Note they need to be public or private
            // depending on the url
            let mut topics = Vec::new();
            if !spot_names.is_empty() {
                let spot_topic = WSTopic::Ticker(spot_names);
                topics.push(spot_topic);
            }
            if !future_names.is_empty() {
                let fut_topic = WSTopic::FutTicker(future_names);
                topics.push(fut_topic);
            }
            if topics.is_empty() {
                return Err(anyhow::anyhow!("No valid Kucoin topics to subscribe to"));
            }
            debug!("Subscribing to Kucoin topics: {:?}", topics);
            let topics_clone = topics.clone();
            
            // Initalize your subscription and use await to unwrap the future   
            websocket.subscribe(url, topics).await.map_err(|e| {
                anyhow::anyhow!("Unable to subscribe to Kucoin websocket: {:?}", e)
            })?;
            
            // Handle incoming responses matching messages. Note, the message matching is
            // not required for a single subscription but may be desired
            // for more complex event handling for multi-subscribed sockets add the additional
            // KucoinWebSocketMsg matches.
            loop {
                tokio::select! {
                    _ = shutdown.changed() => {
                        debug!("Shutting down Kucoin websocket stream");
                        for topic in topics_clone {
                            debug!("Unsubscribing from Kucoin topic stream: {:?}", topic);
                            if let Some(stream) = websocket.unsubscribe(topic) {
                                drop(stream);
                            }
                        }
                        return Ok(());
                    }
                    msg = websocket.try_next() => {
                        match msg {
                            Ok(msg_opt) => {
                                if let Some(msg) = msg_opt {
                                    match msg {
                                        KucoinWebsocketMsg::PongMsg(msg) => {
                                            debug!("Received Kucoin PongMsg: {:#?}", msg);
                                        }
                                        KucoinWebsocketMsg::WelcomeMsg(msg) => debug!("{:#?}", msg),
                                        KucoinWebsocketMsg::FutTickerMsg(msg) => {
                                            let best_book = Box::new(LocalFutSymbolTicker(msg).into());
                                            sender.send(MmCommand::BestBook(best_book)).await.map_err(|e| {
                                                error!("Error sending Kucoin message: {:?}", e);
                                                e
                                            })?;
                                        }
                                        KucoinWebsocketMsg::TickerMsg(msg) => {
                                            let best_book = Box::new(LocalSymbolTicker(msg).into());
                                            sender.send(MmCommand::BestBook(best_book)).await.map_err(|e| {
                                                error!("Error sending Kucoin message: {:?}", e);
                                                e
                                            })?;
                                        }
                                        other => error!("KucoinWebsocketMsg not handled: {:#?}", other),
                                    }
                                }
                                else {
                                    debug!("No Kucoin message received");
                                }
                            },
                            Err(e) => {
                                anyhow::bail!("Kucoin websocket receiving error: {:?}", e);
                            }
                        }
                    }
                }
            }
        })
    }

}

impl ExchangeStreams for KucoinStreams {
    fn new(shutdown: tokio::sync::watch::Receiver<bool>, sender: mpsc::Sender<crate::model::MmCommand>) -> Self where Self: Sized {


        KucoinStreams {
            shutdown,
            sender,
        }
    }

    fn start_user_stream(&self) -> tokio::task::JoinHandle<()> {
        todo!("Kucoin user stream is not yet implemented")
    }
    fn subscribe_to_spots(&self, market: &[StrategyMarket], include_trade_stream: bool, include_book_depth: bool) -> tokio::task::JoinHandle<anyhow::Result<()>> {
        self.subscribe_to(market, include_trade_stream, include_book_depth)
    }
    fn subscribe_to_perpetuals(&self, market: &[StrategyMarket], include_trade_stream: bool, include_book_depth: bool) -> tokio::task::JoinHandle<anyhow::Result<()>> {
        self.subscribe_to(market, include_trade_stream, include_book_depth)
    }
}

async fn _build_websocket() -> Result<(String, KucoinWebsocket), failure::Error> {
        let api_key = std::env::var("KUCOIN_API_KEY").expect("Missing KUCOIN_API_KEY env var");
        let api_secret = std::env::var("KUCOIN_API_SECRET_KEY").expect("Missing KUCOIN_API_SECRET_KEY env var");
        let api_passphrase = std::env::var("KUCOIN_PASSPHRASE").expect("Missing KUCOIN_PASSPHRASE env var");
        let credentials = Credentials::new(
            &api_key,           // API KEY
            &api_secret,       // SECRET KEY
            &api_passphrase     // PASSPHRASE
        );

        // Initialize the Kucoin API struct
        let api = Kucoin::new(KucoinEnv::FutLive, Some(credentials))?;

        // Generate the dynamic Public or Private websocket url and endpoint from Kucoin
        // which includes a token required for connecting
        let url = api.get_socket_endpoint(WSType::Private).await?;
        debug!("Kucoin websocket url: {}", url);

        // Initialize the websocket
        let ws = api.websocket();
        Ok((url, ws))
}