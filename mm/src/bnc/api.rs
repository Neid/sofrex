
use std::sync::Arc;
use crate::{bnc::{PlaceOrderUpdate, model::WsPerpResponse}, model::{Balance, BestBook, Cli, ExchangeCommunication, ExchangeDatabase, MarketType, MmCommand, MmOrder, StrategyMarket}};
use futures::{SinkExt, StreamExt};
use log::warn;
use num::FromPrimitive;
use sea_orm::{ActiveModelTrait, Database, DatabaseConnection};
use serde::Serialize;
use tokio::sync::mpsc;

use binance::{
    account::{Account, CancelReplaceRequest, OrderCancellation, OrderRequest}, api::Binance, config::Config, futures::market::FuturesMarket
    //futures::ws_model::WebsocketEvent,
};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{debug, error};
use ring::hmac;
use hex::encode as hex_encode;
use serde_urlencoded;

use entity;
use entity::order_request;
use sea_orm::prelude::*;

use super::{model::{WsPerpEmpty, WsPerpOrderCancel, WsPerpOrderModify, WsPerpOrderPlace, WsPerpRequest}, CombinedOrderUpdateEvent};

#[derive(Debug)]
pub struct BncWebsocketAPI {
    //account: Account,
    futures_market: FuturesMarket,
    pub api_key: String,
    pub signed_key: hmac::Key,
    pub api_tx: mpsc::Sender<Message>,
    // pub bnc_account: Account,
    pub event_sender: mpsc::Sender<CombinedOrderUpdateEvent>,
    pub db: Arc<DatabaseConnection>,
}

impl BncWebsocketAPI {
    pub async fn new(cli: &Cli, event_sender: mpsc::Sender<CombinedOrderUpdateEvent>, command_sender: mpsc::Sender<MmCommand>) -> anyhow::Result<Self> {
        let api_key = std::env::var("BINANCE_API_KEY")?;
        let secret_key = std::env::var("BINANCE_API_SECRET_KEY")?;
        let db_url = std::env::var("DATABASE_URL")?;
        let db = Arc::new(Database::connect(&db_url).await?);

        let signed_key = hmac::Key::new(hmac::HMAC_SHA256, secret_key.as_bytes());
        let futures_market: FuturesMarket = Binance::new(Some(api_key.clone()), Some(secret_key.clone()));
        //let account: Account = Binance::new(Some(api_key.clone()), Some(secret_key));

        let (api_tx, mut api_rx) = mpsc::channel(100);
        let config = Config::default();
        let (ws_stream, response) = connect_async(config.futures_ws_api_endpoint).await?;
        debug!("Connected to websocket: {:?}", response);
        let (mut ws_write, mut ws_read) = ws_stream.split();

        tokio::spawn(async move {
            while let Some(message) = api_rx.recv().await {
                // send the message to the websocket server
                ws_write
                    .send(message)
                    .await
                    .map_err(|e| error!("Websocket API send error: {:?}", e))
                    .ok();
            }
            debug!("Websocket API send channel closed");
            ws_write.close().await.map_err(|e| error!("Websocket API close error: {:?}", e)).ok();
        });

        let market_name_clone = format!("{:#?}", cli.market);
        let api_tx_clone = api_tx.clone();
        // create new tokio spawn to run the websocket
        tokio::spawn(async move {
            //let db = db.clone();

            while let Some(message) = ws_read.next().await {
                match message {
                    Ok(msg) => {
                        match msg {
                            Message::Text(text) => {
                                if text.is_empty() {
                                    continue;
                                }
                                debug!("Websocket API Futures text: {:?}", text);
                                // "e" is a tag for marking different events (WebsocketEvent elements)
                                match serde_json::from_str::<WsPerpResponse>(&text) {
                                    Ok(parsed) => {
                                        match parsed {
                                            WsPerpResponse::AccountBalance(ws_perp_result) => {
                                                debug!("Websocket API Futures AccountBalance: {:?}", ws_perp_result);
                                                let mut vec_balance = Vec::new();
                                                for result in ws_perp_result.result {
                                                    let asset = result.asset;
                                                    let balance = Decimal::from_str_exact(&result.balance).unwrap_or_default();
                                                    let b = Balance {name: asset, position: balance};
                                                    vec_balance.push(b);
                                                }
                                                command_sender.send(MmCommand::PositionBalance(Box::new(vec_balance))).await.map_err(|e| error!("Websocket API Futures send error: {:?}", e)).ok();
                                            },
                                            WsPerpResponse::Order(ws_perp_result) => {
                                                debug!("Websocket API Futures Order Response: {:?}", ws_perp_result);
                                                // TODO convert to StrategyEvent and send it via event_sender

                                            },
                                            WsPerpResponse::OrderCancel(ws_perp_result) => {
                                                debug!("Websocket API Futures OrderCancel Response: {:?}", ws_perp_result);
                                                // TODO convert to StrategyEvent and send it via event_sender
                                            },
                                            WsPerpResponse::OrderModify(ws_perp_result) => {
                                                debug!("Websocket API Futures OrderModify Response: {:?}", ws_perp_result);
                                                // TODO convert to StrategyEvent and send it via event_sender
                                            },
                                            WsPerpResponse::Error(ws_perp_error_response) => {
                                                error!("Websocket API Futures Error Response: {:?}", ws_perp_error_response);
                                                // TODO convert to StrategyEvent and send it via event_sender
                                            },
                                        }
                                    },
                                    Err(e) => {
                                        error!("Websocket API Futures parse error: {:?}\ntext: {:?}", e, text);
                                        continue;
                                    }
                                };
                                // if text.contains("\"e\":") {
                                //     match from_str::<WebsocketEvent>(&text) {
                                //         Ok(event) => {
                                //             //TODO convert event to  StrategyEvent and send it via event_sender
                                //             //debug!("LOB stream WebsocketEvent {:?} event: {:?}", market_name_clone, event);
                                //             //let lowercase_market_name = event.parse_stream().0;
                                //             //let mut lob = limit_order_book.get_mut(&lowercase_market_name).unwrap();
                                //             //let snapshot = snapshots.get(&lowercase_market_name).unwrap();
                                //             //websocket_event_handler(event, &mut limit_order_book, &tx, None).await?;
                                //         },
                                //         Err(e) => {
                                //             error!("Websocket API Futures event parse error: {:?}\ntext: {:?}", e, text);
                                //             continue;
                                //         }
                                //     }
                                // } else {
                                //     // match from_str::<CombinedStreamEvent<WebsocketEventUntag>>(&text) {
                                //     //     Ok(event) => {
                                //     //         debug!("LOB stream WebsocketEventUntag {:?} event: {:?}", market_name_clone, event);
                                //     //         // i.e. stream name
                                //     //         //let lowercase_market_name = event.parse_stream().0;
                                //     //         //let mut lob = limit_order_book.get_mut(&lowercase_market_name).unwrap();
                                //     //         //let snapshot = snapshots.get(&lowercase_market_name).unwrap();
                                //     //         subscription_stream_event_handler(event, &mut limit_order_book, &tx, None).await?;
                                //     //     },
                                //     //     Err(e) => {
                                //     //         error!("LOB stream {:?} event parse error: {:?}\ntext: {:?}", market_name_clone, e, text);
                                //     //         continue;
                                //     //     }
                                //     // }
                                // }
                            },
                            Message::Ping(content) => {
                                api_tx_clone.send(Message::Pong(content)).await.map_err(|e| error!("Futures websocket {:?} ping error: {:?}", market_name_clone, e)).ok();
                            },
                            Message::Pong(_) | Message::Binary(_) => {
                                debug!("Futures websocket {:?} ping/pong/binary: {:?}", market_name_clone, msg);
                            },
                            Message::Close(close_frame) => {
                                error!("Futures weboscket {:?} closed {:?}", market_name_clone, close_frame);
                                api_tx_clone.send(Message::Close(close_frame)).await.map_err(|e| error!("Perp stream {:?} close error: {:?}", market_name_clone, e)).ok();
                                break;   // this will reconnect
                            },
                            Message::Frame(frame) => {
                                debug!("Futures websocket {:?} frame: {:?}", market_name_clone, frame);
                            },
                        }
                    }
                    Err(error) => {
                        error!("Websocket API stream {:?} event_loop error: {:?}", market_name_clone, error);
                        //web_socket.disconnect().await.map_err(|e| error!("LOB stream {:?} disconnect error: {:?}", market_name_clone, e)).ok();
                        //ws_write.close().await.map_err(|e| error!("Perp stream {:?} close error: {:?}", market_name_clone, e)).ok();
                        break;  // this will reconnect
                    }
                }
            }

            anyhow::Ok(())
        });

        Ok(Self {
            futures_market,
            api_key,
            signed_key,
            api_tx,
            //bnc_account,
            //update_event_rx: Some(update_event_rx),
            event_sender,
            db,
        })
    }

    fn api_tx(&self) -> mpsc::Sender<Message> {
        self.api_tx.clone()
    }

    fn send_request(&self, request: impl Serialize + std::fmt::Debug) {
        let api_tx = self.api_tx();
        let serialized = serde_json::to_string(&request);
        match serialized {
            Ok(string) => {
                debug!("BncWebsocketAPI send_request: {:?}", string);
                tokio::spawn(async move {
                    api_tx.send(Message::Text(string))
                        .await
                        .map_err(|e| error!("BncWebsocketAPI send_request error: {:?}", e))
                        .ok();
                });
            },
            Err(e) => {
                error!("BncWebsocketAPI send_request serialization error: {:?} for {:?} ", e, request);
            }
        }
    }

    fn sign_request(&self, request: &impl Serialize) -> anyhow::Result<String> {
        let url_encoded = serde_urlencoded::to_string(request)?;
        // let signed_key = hmac::Key::new(hmac::HMAC_SHA256, self.secret_key.as_bytes());
        let signature = hex_encode(hmac::sign(&self.signed_key, url_encoded.as_bytes()).as_ref());
        Ok(signature)
    }

    pub fn send_account_balance_request(&self) {
        // {
        //     "id": "605a6d20-6588-4cb9-afa0-b0ab087507ba",
        //     "method": "v2/account.balance",
        //     "params": {
        //         "apiKey": "<API_KEY>",
        //         "timestamp": 1702561978458,
        //         "signature": "<HMAC_SHA256_SIGNATURE>"
        //     }
        // }
        let mut perp_request: WsPerpRequest<WsPerpEmpty> = WsPerpRequest::default();
        perp_request.method = "v2/account.balance".to_string();
        perp_request.params.api_key = self.api_key.clone();
        match self.sign_request(&perp_request.params) {
            Ok(signature) => perp_request.params.signature = Some(signature),
            Err(e) => {
                error!("BncWebsocketAPI send_account_balance_request sign_request error: {:?}", e);
                return;
            }
        }
        
        self.send_request(perp_request);
    }

}

impl ExchangeDatabase for BncWebsocketAPI {
    fn db(&self) -> Arc<DatabaseConnection> {
        self.db.clone()
    }
}

impl ExchangeCommunication for BncWebsocketAPI {
    /// This works in async tokio spawn, so return None
    fn send_order_request(&self, order: crate::model::MmOrder) -> Option<MmOrder> {
        let order_request: OrderRequest = order.into();
        // convert from rest API to Perpetual API
        let mut perp_request: WsPerpRequest<WsPerpOrderPlace> = WsPerpRequest::default();
        perp_request.method = "order.place".to_string();
        perp_request.params.api_key = self.api_key.clone();
        match self.sign_request(&perp_request.params) {
            Ok(signature) => perp_request.params.signature = Some(signature),
            Err(e) => {
                error!("BncWebsocketAPI send_order_request sign_request error: {:?}", e);
                return None;
            }
        }
        
        match order_request.try_into() {
            Ok(order_place) => {
                perp_request.params = order_place;
                perp_request.params.api_key = self.api_key.clone();
                self.send_request(perp_request);
            }
            Err(e) => {
                error!("BncWebsocketAPI send_order_request conversion error: {:?}", e);
            }
        }
        None
    }

    fn cancel_order(&self, order_cancel: crate::model::MmOrderCancel) -> bool {
        let order_cancellation: OrderCancellation = order_cancel.into();
        // convert from rest API to Perpetual API
        let mut perp_request: WsPerpRequest<WsPerpOrderCancel> = WsPerpRequest {
            method: "order.cancel".to_string(),
            ..Default::default()
        };
        perp_request.params.api_key = self.api_key.clone();


        match self.sign_request(&perp_request.params) {
            Ok(signature) => perp_request.params.signature = Some(signature),
            Err(e) => {
                error!("BncWebsocketAPI cancel_order sign_request error: {:?}", e);
                return false;
            }
        }

        match order_cancellation.try_into() {
            Ok(order_cancel) => {
                perp_request.params = order_cancel;
                perp_request.params.api_key = self.api_key.clone();
                self.send_request(perp_request);
            }
            Err(e) => {
                error!("BncWebsocketAPI cancel_order conversion error: {:?}", e);
            }
        }
        false
    }

    fn cancel_replace_order(&self, order_modify: crate::model::MmOrderModify) {

        let cancel_replace_request: CancelReplaceRequest = order_modify.into();
        // convert from rest API to Perpetual API
        let mut perp_request: WsPerpRequest<WsPerpOrderModify> = WsPerpRequest::default();
        perp_request.method = "order.modify".to_string();
        perp_request.params.api_key = self.api_key.clone();
        match self.sign_request(&perp_request.params) {
            Ok(signature) => perp_request.params.signature = Some(signature),
            Err(e) => {
                error!("BncWebsocketAPI cancel_replace_order sign_request error: {:?}", e);
                return;
            }
        }
        
        match cancel_replace_request.try_into() {
            Ok(order_cancel) => {
                perp_request.params = order_cancel;
                perp_request.params.api_key = self.api_key.clone();
                self.send_request(perp_request);
            }
            Err(e) => {
                error!("BncWebsocketAPI cancel_replace_order conversion error: {:?}", e);
            }
        }
    }
    fn is_cancel_replace_atomic(&self) -> bool {
        true
    }
    
    fn request_account_balance_update(&self) -> Vec<crate::model::Balance> {
        warn!("request_account_balance_update via websocket will return empty vec, listen to MmCommand::PositionBalance instead");
        self.send_account_balance_request();
        vec![]
    }
    
    fn get_best_book(&self, market: &StrategyMarket) -> tokio::task::JoinHandle<anyhow::Result<BestBook>> {
        let symbol = market.name_clone();
        let bnc_market = self.futures_market.clone();
        tokio::spawn(async move {
            let book_ticker = bnc_market.get_book_ticker(symbol).await?;
            let mut best_book: BestBook = book_ticker.into();
            best_book.set_market_type(MarketType::Perpetual);
            Ok(best_book)
        })
    }
    
}

#[derive(Debug)]
pub struct BncRestAPI {
    pub bnc_market: binance::market::Market,
    pub bnc_account: Account,
    // single consumer - one copy allowed
    pub event_sender: mpsc::Sender<CombinedOrderUpdateEvent>,
    pub command_sender: mpsc::Sender<MmCommand>,
    pub db: Arc<DatabaseConnection>,
}

impl BncRestAPI {
    pub async fn new(event_sender: mpsc::Sender<CombinedOrderUpdateEvent>, command_sender: mpsc::Sender<MmCommand>) -> anyhow::Result<Self> {
        let db_url = std::env::var("DATABASE_URL")?;
        let db = Arc::new(Database::connect(&db_url).await?);

        let bnc_market: binance::market::Market = Binance::new(None, None);
        let bnc_account: Account = Binance::new_with_env(&Config::default());
        Ok(Self {
            bnc_market,
            bnc_account,
            event_sender,
            command_sender,
            db,
            //leftovers: Arc::new(RwLock::new(leftovers))
        })
    }

    pub async fn get_recent_1m_close_data(&self, market: &str) -> anyhow::Result<Vec<f64>> {
/* 
        let now = SystemTime::now();
        let now_epoch = now.duration_since(UNIX_EPOCH).unwrap().as_millis() as u64;
        let twenty_four_hours = Duration::from_secs(24 * 60 * 60);
        let yesterday = now.duration_since(UNIX_EPOCH).unwrap() - twenty_four_hours;
        let y_millis = yesterday.as_millis() as u64;
        let lines_summaries = self.market.get_klines(market, "1m", Some(1440), y_millis, Some(now_epoch)).await?;
 */
        let lines_summaries = self.bnc_market.get_klines(market, "1m", 1000, None, None).await?;
        let binance::rest_model::KlineSummaries::AllKlineSummaries(lines) = lines_summaries;
        let closed: Vec<f64> = lines.iter().map(|line| { line.close }).collect();

        Ok(closed)
    }

}

impl ExchangeDatabase for BncRestAPI {
    fn db(&self) -> Arc<DatabaseConnection> {
        self.db.clone()
    }
}

impl ExchangeCommunication for BncRestAPI {
    /* async fn place_order(&self, order_request: OrderRequest) -> Result<Transaction, binance::errors::Error> {
        self.bnc_account.place_order(order_request).await
    } */

    /// This works in async tokio spawn, so return None
    fn send_order_request(&self, order: crate::model::MmOrder) -> Option<MmOrder> {
        let order_request: OrderRequest = order.into();
        let order_clone = order_request.clone();
        let tx_clone = self.event_sender.clone();
        let ba = self.bnc_account.clone();

        let db = self.db.clone();
        tokio::spawn(async move {
            let mut or_amodel: order_request::ActiveModel = order_clone.clone().into();
            // work with api built for fdusd arbt
            or_amodel.arbt_id = sea_orm::Set(None);
            or_amodel.arbt_id_counter = sea_orm::Set(None);

            debug!("place_order: {:?}", order_request);
            let result = ba.place_order(order_request).await;
            let pou = PlaceOrderUpdate::new(order_clone, result);
            tx_clone
                .send(CombinedOrderUpdateEvent::PlaceOrderUpdate(pou))
                .await
                .map_err(|e| error!("BncCommunication send error: {:?}", e))
                .ok();

            or_amodel
                .insert(&*db)
                .await
                .map_err(|e| error!("order_request::ActiveModel insert error: {:?}", e))
                .ok();
        });
        None
    }

    fn cancel_order(&self, order_cancel: crate::model::MmOrderCancel) -> bool {
        let order_cancellation: OrderCancellation = order_cancel.into();
        let cancel_clone = order_cancellation.clone();
        let ba = self.bnc_account.clone();
        let tx_clone = self.event_sender.clone();

        tokio::spawn(async move {
            match ba.cancel_order(order_cancellation).await {
                Ok(canceled) => {
                    debug!("{} canceled: {:?}", cancel_clone.symbol, canceled);
                    tx_clone
                        .send(CombinedOrderUpdateEvent::OrderCanceled(canceled))
                        .await
                        .map_err(|e| error!("BncCommunication send error: {:?}", e))
                        .ok();
                }
                Err(e) => {
                    // TODO cancellation can fail because the rest of BTCTUSD was filled so add to leftovers (most likely BTCFDUSD is filled too with lower qty)
                    // BinanceError { response: BinanceContentError { code: -2011, msg: "Unknown order sent.", extra: {} } }
                    error!(
                        "Cancel error {}: {:?} with request: {:?}",
                        cancel_clone.symbol, e, cancel_clone
                    );
                }
            }
        });
        false
    }

    fn cancel_replace_order(&self, order_modify: crate::model::MmOrderModify) {
        let cancel_replace_request: CancelReplaceRequest = order_modify.into();

        let cancel_replace_clone = cancel_replace_request.clone();
        let tx_clone = self.event_sender.clone();
        let ba = self.bnc_account.clone();

        // TODO add cancel replace database logging

        tokio::spawn(async move {
            let result = ba.cancel_replace_order(cancel_replace_request).await;
            let result = result.map_err(|e| e.into());
            tx_clone
                .send(CombinedOrderUpdateEvent::CancelReplace(
                    cancel_replace_clone,
                    result,
                ))
                .await
                .map_err(|e: mpsc::error::SendError<CombinedOrderUpdateEvent>| {
                    error!("BncCommunication send error: {:?}", e)
                })
                .ok();
        });
    }

    fn is_cancel_replace_atomic(&self) -> bool {
        true
    }
    
    fn request_account_balance_update(&self) -> Vec<crate::model::Balance> {
        let account = self.bnc_account.clone();
        let sender = self.command_sender.clone();
        let ret = tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(async {
                let result = account.get_account().await;
                match result {
                    Err(e) => {
                        anyhow::bail!("request_account_balance_update get_account error: {:?}", e);
                    }
                    Ok(balances) => {
                        let balances: Vec<Balance> = balances.balances.into_iter().map(|b| {
                            Balance {
                                name: b.asset,
                                position: Decimal::from_f64(b.free).unwrap_or_default(),
                            }
                        }).collect();
                        sender.send(MmCommand::PositionBalance(Box::new(balances.clone()))).await.map_err(|e| error!("MmCommand::PositionBalance send error: {:?}", e)).ok();
                        Ok(balances)
                    }
                }
            })
        });
        match ret {
            Ok(balances) => balances,
            Err(e) => {
                error!("request_account_balance_update error: {:?}", e);
                Vec::new()
            }
        }
    }
    
    fn get_best_book(&self, market: &StrategyMarket) -> tokio::task::JoinHandle<anyhow::Result<BestBook>> {
    
        let symbol = market.name_clone();
        let bnc_market = self.bnc_market.clone();
        tokio::spawn(async move {
            let book_ticker = bnc_market.get_book_ticker(symbol).await?;
            let mut best_book: BestBook = book_ticker.into();
            best_book.set_market_type(MarketType::Spot);
            Ok(best_book)
        })
    }
}