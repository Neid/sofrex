
use binance::account::CancelReplaceRequest;
use chrono::Utc;
use entity::order_update;
use mm::bnc::{BinanceChannelError, CombinedOrderUpdateEvent, PlaceOrderUpdate};
use mm::model::ExchangeCommunication;
use sea_orm::{ActiveModelTrait, Set};
use std::collections::VecDeque;
use std::time::SystemTime;
use binance::rest_model::{OrderStatus, OrderCanceledReplaced};
use tracing::{error, info, debug, warn};

use crate::arbt::{Arbt, self};
use crate::arbt::maker_btc_usd::ArbtMakerBtcUsd;
use crate::model::{ArbtLeftoversTrait, ArbtStatus, ArbtType, HftEvent, MarketBest, MarketBestSet, SELL_BTC_TUSD_BUY_FDUSD};
use anyhow::{bail, anyhow};
//use commitlog;

#[derive(Clone)]
pub struct HftEventHandler<'a, T> where T: ExchangeCommunication + Send + Sync {
    hft_comm: &'a T,
    arbts: VecDeque<ArbtMakerBtcUsd<'a, T>>,
    can_proceed: bool,
    info_shown: i64,
    transact_time_diff: VecDeque<u128>,
    //commitlog: Arc<RwLock<commitlog::CommitLog>>,
}

impl<'a, T> HftEventHandler<'a, T> where T: ExchangeCommunication + ArbtLeftoversTrait +  Send + Sync {
    pub fn new(hft_comm: &'a T) -> Self {
        //let commitlog = commitlog::CommitLog::new(commitlog::LogOptions::new("fdusd_data")).unwrap();
        Self {
            hft_comm,
            arbts: VecDeque::with_capacity(100),
            can_proceed: true,
            info_shown: 0,
            transact_time_diff: VecDeque::with_capacity(100),
            //commitlog: Arc::new(RwLock::new(commitlog)),
        }
    }

    async fn new_arbt(&mut self, arbt_type: ArbtType, market_best_set: MarketBestSet) -> anyhow::Result<()> {
        let arbt_r = ArbtMakerBtcUsd::new(self.hft_comm, arbt_type, market_best_set).await;
        let mut arbt = match arbt_r {
            Ok(arbt) => {
                info!("CREATED NEW ARBT {} id: {:?} status: {:?} calc profit: {:?}", arbt.arbt_type, arbt.id(), arbt.status(), arbt.arbt_calc_profit());
                arbt
            }
            Err(e) => {
                // too noisy
                warn!("Arbt new error: {}", e);

                // just continue with next arbt
                return Ok(());
            }
        };

        match arbt.init_placing().await {
            Ok(_) => {
                // push front so the newest is in the front
                self.arbts.push_front(arbt);
            },
            Err(e) => {
                error!("Arbt place_orders error: {:?}", e);
                info!("Pausing for 3 seconds");
                // wait some time and try again
                self.can_proceed = false;

                self.hft_comm.send_arbt_pause(0, 3);
            }
        }
        Ok(())
    }

    pub async fn handle(&mut self, event: HftEvent) -> anyhow::Result<()> {

        /* {
            if let Ok(binary) = bincode::serialize(&event) {
                self.commitlog.write().unwrap().append_msg(&binary).unwrap();
            }
        } */

        use HftEvent::*;
        match event {
            // always sends profit without commissions (default maker startegy)
            BestBookArbt(market_best_set) => {
                //warn!("BestBookArbt arbitrage opportunity: {:?}", market_best_set.arbt_type());
                if self.arbts.len() >= 500 {
                    warn!("TESTING Arbt arbts.len() >= {:?}", self.arbts.iter().len());
                    if self.arbts.iter().all(|arbt| arbt.is_done()) {
                        bail!("TESTING is done");
                    }
                    else {
                        return Ok(());
                    }
                }

                let now = Utc::now().timestamp();
                // do not proceed if we have any arbt that is not done
                if let Some(arbt) = self.arbts.iter().find(|arbt| !arbt.is_done()) {
                    if now % 5 == 0 && now != self.info_shown { // slow down logging and once per 5
                        self.info_shown = now;
                        info!("Arbt: {:?} status: {:?} potential full profit: {:?}", arbt.id(), arbt.status(), arbt.arbt_calc_profit());
                    }
                    return Ok(());
                }
                else if self.can_proceed {

                    match market_best_set.arbt_type() {
                        Some(arbt_type) => {
                            self.new_arbt(arbt_type, market_best_set).await?;
                        }
                        None => {
                            // when no arbt opportunity place with pricing that would create arbt when filled
                            // i.e. profitable price calculated by us
                            self.new_arbt(SELL_BTC_TUSD_BUY_FDUSD, market_best_set.clone()).await?;
                            // TODO test after SELL_BTC_TUSD_BUY_FDUSD
                            //self.new_arbt(BUY_BTC_TUSD_SELL_FDUSD, market_best_set).await?;
                        }
                    }
                }

                if self.arbts.len() >= self.arbts.capacity() && self.arbts.back().is_some_and(|a| a.is_done()) {
                    self.arbts.pop_back();
                }

            }
            PriceChanged(market_best_set) => {
                //let profit_margin = Some(dec!(0.0012));
                /* let profit_margin = Some(dec!(-0.0012));
                let sell_btc_tusd_profitable_price = market_best_set.calc_profitable_placing_price(&SELL_BTC_TUSD_BUY_FDUSD, profit_margin);
                let buy_btc_tusd_profitable_price = market_best_set.calc_profitable_placing_price(&BUY_BTC_TUSD_SELL_FDUSD, profit_margin);

                let btc_tusd_mid_price = market_best_set.btc_tusd().mid_price();
                let sell_btc_diff = sell_btc_tusd_profitable_price - market_best_set.btc_tusd().best_bid_with_price_increment();
                let buy_btc_diff = market_best_set.btc_tusd().best_ask_less_price_increment() - buy_btc_tusd_profitable_price;
                info!("PriceChanged: SELL profitable_price: {:?} Diff {:?} BUY profitable_price: {:?} Diff {:?} mid_price: {:?}",
                    sell_btc_tusd_profitable_price, sell_btc_diff,
                    buy_btc_tusd_profitable_price, buy_btc_diff,
                    btc_tusd_mid_price); */
                
                let mut found_match = false;
                for arbt in &mut self.arbts {
                    if arbt.is_done() {
                        continue;
                    }

                    match arbt.update_market_best_set(market_best_set.clone()).await {
                        Ok(_) => {
                            //info!("Arbt update_market_best_set: {:?}", arbt.market_best_set());
                        },
                        Err(e) => {
                            error!("Arbt {} update_market_best_set error: {:?}", arbt.id(), e);
                        }
                    }
                    if arbt.is_stalled() {  // sometime we don't get any Order updates? just stop waiting and move on
                        warn!("Arbt: {:?} status: {:?}  ", arbt.id(), arbt.status());
                        arbt.set_status(ArbtStatus::DONE);
                    }
                    if arbt.is_done() {
                        self.can_proceed = false;
                        info!("Arbt is done: {:?} arbt profit {:?} real profit {:?}", arbt.id(), arbt.arbt_profit(), arbt.real_profit());

                        self.hft_comm.send_arbt_pause(arbt.id(), 1);
                    }
                    found_match = true;
                }
                if !found_match && market_best_set.arbt_type().is_none() && market_best_set.all_markets_are_init() {
                    // when no arbt opportunity place with pricing that would create arbt when filled
                    // i.e. profitable price calculated by us

                    self.new_arbt(SELL_BTC_TUSD_BUY_FDUSD, market_best_set.clone()).await?;
                    //self.new_arbt(BUY_BTC_TUSD_SELL_FDUSD, market_best_set).await?;
                }
            }
            OrderUpdate(ou) => {
                // find arbt by order_id in Transaction
                match ou {
                    CombinedOrderUpdateEvent::CancelReplace(request, result) => {
                        self.handle_hft_event_cancel_replace(request, result).map_err(|e| error!("handle_hft_event_cancel_replace error: {:?}", e)).ok();
                    }
                    CombinedOrderUpdateEvent::OrderCanceled(canceled) => {
                        info!("OrderCanceled: {:?}", canceled);
                        /* if let Some(arbt_id) = arbt::extract_arbt_id(&Some(canceled.orig_client_order_id.clone())) {
                            if let Some(arbt) = self.arbts.iter_mut().find(|arbt| arbt.id() == arbt_id) {
                                arbt.set_status(ArbtStatus::DONE);
                            }
                            else {
                                error!("OrderCanceled Transaction orig_client_order_id not found in arbts: {:?}", canceled);
                            }
                        } */
                    }
                    // for now this will never come because we never send it
                    CombinedOrderUpdateEvent::PlaceOrderUpdate(pou) => {
                        if let Err(error) = self.handle_hft_event_place_order(pou) {
                            error!("handle_hft_event_place_order error (pausing 3s): {:?}", error);
                            self.can_proceed = false;

                            self.hft_comm.send_arbt_pause(0, 3);

                            /* let sender_clone = self.hft_comm.hft_event_tx.clone();
                            tokio::spawn(async move {
                                tokio::time::sleep(Duration::from_secs(5)).await;
                                sender_clone.send(HftEvent::ArbtPause(0)).await.map_err(|e| error!("hft_event ArbtTimeout error: {:?}", e)).ok();
                            }); */
                        }
                    },
                    CombinedOrderUpdateEvent::UserStreamUpdate(us) => {
                        let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).unwrap().as_millis();
                        let delay = now - us.event_time as u128;
                        info!("arbt order update {} {:?} delay {} ms", us.symbol, us.current_order_status, delay);

                        // extract arbt id from client_order_id
                        let arbt_id = arbt::extract_arbt_id(&us.client_order_id);
                        let arbt_id = match arbt_id {
                            None => {
                                if let Some(origin_arbt_id) = arbt::extract_arbt_id(&us.origin_client_id) {
                                    if us.current_order_status == OrderStatus::Canceled {
                                        self.arbts.iter().find(|arbt| arbt.id() == origin_arbt_id).map(|arbt| {
                                            // this is a cancel order update
                                            let db = self.hft_comm.db();
                                            let mut ou_model: order_update::ActiveModel = us.clone().into();
                                            ou_model.arbt_id = Set(Some(origin_arbt_id as i32));
                                            ou_model.arbt_id_counter = Set(Some(arbt.next_arbt_id_counter().counter as i32));
                                            tokio::spawn(async move {
                                                ou_model.insert(&*db).await.map_err(|e| error!("db.insert order_update error: {:?}", e)).ok();
                                            });
                                        });
                                        return Ok(());
                                    }
                                }
                                error!("OrderUpdate client_order_id not found: {:?}", us);
                                return Ok(());
                            },
                            Some(arbt_id) => arbt_id,
                        };

                        let db = self.hft_comm.db();
                        let ou_model: order_update::ActiveModel = us.clone().into();
                        tokio::spawn(async move {
                            ou_model.insert(&*db).await.map_err(|e| error!("db.insert order_update error: {:?}", e)).ok();
                        });

                        let mut found_match = false;
                        for arbt in &mut self.arbts {
                            //let found = arbt.find_and_update_market_update_by_order_id(&us).map(|aou| aou.market_name().to_string());
                            if arbt.id() != arbt_id {
                                continue;
                            }
                            found_match = true;
                            //let market_name = &us.symbol;
                            /* match arbt.set_order_update(us.clone()) {
                                Ok(_) => {
                                    arbt.run_market_order_updated(market_name).await.map_err(|e| error!("run_market_order_updated error: {:?}", e)).ok();
                                }
                                Err(e) => {
                                    error!("Arbt set_order_update error: {:?}", e);
                                }
                            } */
                            match arbt.update_order_update(us.clone()) {
                                Ok(_) => {
                                    //arbt.run_market_order_updated(market_name).await.map_err(|e| error!("run_market_order_updated error: {:?}", e)).ok();
                                }
                                Err(e) => {
                                    error!("Arbt update_order_update error: {:?}", e);
                                }
                            }
                            if arbt.is_done() {
                                self.can_proceed = false;
                                info!("Arbt is done: {:?} arbt profit {:?} real profit {:?}", arbt.id(), arbt.arbt_profit(), arbt.real_profit());

                                self.hft_comm.send_arbt_pause(arbt.id(), 1);
                                /* let sender_clone = self.hft_comm.hft_event_tx.clone();
                                let arbt_id = arbt.id();
                                tokio::spawn(async move {
                                    tokio::time::sleep(Duration::from_secs(1)).await;
                                    sender_clone.send(HftEvent::ArbtPause(arbt_id)).await.map_err(|e| error!("hft_event ArbtTimeout error: {:?}", e)).ok();
                                }); */
                            }
                            break;
                        }
                        if !found_match {
                            error!("New order update, no arbt match found: {:?}", us);
                        }
                    },
                }
            },
            ArbtPause(_arbt_id) => {
                self.can_proceed = true;
            }
        }
        Ok(())
    } 

    fn transact_time_diff_avg(&self) -> f64 {
        let sum: u128 = self.transact_time_diff.iter().sum();
        sum as f64 / self.transact_time_diff.len() as f64
    }

    fn handle_hft_event_cancel_replace(&mut self, request: CancelReplaceRequest, result: Result<OrderCanceledReplaced, BinanceChannelError>) -> anyhow::Result<()> {

        let arbt_id = arbt::extract_arbt_id(&request.new_client_order_id).ok_or_else(|| anyhow!("unable to extract arbt_id from: {:?}", request))?;
        let arbt = self.arbts.iter_mut().find(|arbt| arbt.id() == arbt_id).ok_or_else(|| anyhow!("arbt_id not found in arbts: {:?}", arbt_id))?;

        match result {
            Ok(replaced) => {
                debug!("new arbt cancel_replace: {:?}", replaced);
                arbt.update_cancel_replace(replaced)?;

            }
            Err(e) => {
                // do nothing, cancel can fail becuse order is already filled
                match &e {
                    //"Order cancel-replace failed."
                    BinanceChannelError { binance_content_error: Some(binance::errors::BinanceContentError { code: -2022, msg, .. }), error: None} => {
                        //error!("new arbt BTCTUSD cancel_replace error: {} {:?}", msg, e);
                        bail!("{} for cancel replace request: {:?}", msg, request);
                    },
                    BinanceChannelError { binance_content_error: None, error: Some(msg)} => {
                        // TODO cancel response failed because order is already filled
                        if msg == "Msg(\"Received response: 409\")" {
                            // do nothing, cancel can fail becuse order is already filled, wait for further updates
                            info!("IGNORE new arbt cancel_replace error: {} {:?}", msg, e);
                            // TODO move to next status - i.e. wait for order updat?e
                        }
                        else if msg == "Msg(\"Received response: 429\")" { // Too many requests
                            //TODO slow down
                        }
                        else {
                            bail!("CancelReplace error {}: {:?} with request: {:?}", request.symbol, e, request);
                        }
                    },
                    _ => {
                        arbt.set_status(ArbtStatus::DONE);
                        bail!("CancelReplace error {}: {:?} with request: {:?}", request.symbol, e, request);
                    }
                }
                // one of the errors is:
                //BinanceError { response: BinanceContentError { code: -2022, msg: "Order cancel-replace failed.",
                // extra: {"data": Object {"cancelResponse": Object {"code": Number(-2011), "msg": String("Unknown order sent.")}
            }
        }

        Ok(())
    }


    fn handle_hft_event_place_order(&mut self, pou: PlaceOrderUpdate) -> anyhow::Result<()> {

        
        let our_arbt_id = arbt::extract_arbt_id(&pou.order_request.new_client_order_id).ok_or_else(|| anyhow!("unable to extract arbt_id from: {:?}", pou.order_request))?;
        match pou.result {
            Ok(transaction) => {
                let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).unwrap().as_millis();
                let diff = now - transaction.transact_time as u128;

                self.transact_time_diff.push_back(diff);
                if self.transact_time_diff.len() >= self.transact_time_diff.capacity() {
                    self.transact_time_diff.pop_front();
                }
                //if diff > 10 {
                //    warn!("new arbt placing {} transact_time diff: {} ms avg diff: {:?}", transaction.symbol, diff, self.transact_time_diff_avg());
                //}
                //info!("placing average time diff: {:?}", self.transact_time_diff_avg());
                info!("new arbt placing {} time diff: {} ms avg diff: {:?}", transaction.symbol, diff, self.transact_time_diff_avg());

                let arbt_id = arbt::extract_arbt_id(&Some(transaction.client_order_id.clone())).ok_or_else(|| anyhow!("unable to extract arbt_id from: {:?}", transaction))?;
                if our_arbt_id != arbt_id {
                    bail!("PlaceOrder Transaction client_order_id does not match our arbt_id: {:?} != {:?}", arbt_id, our_arbt_id);
                }
                let arbt = self.arbts.iter_mut().find(|arbt| arbt.id() == arbt_id).ok_or_else(|| anyhow!("arbt_id not found in arbts: {:?}", arbt_id))?;

                //let new_order_id = transaction.order_id;
                info!("new place update {} arbt id match: {:?} status: {:?} calc profit: {:?}", transaction.symbol, arbt.id(), arbt.status(), arbt.arbt_calc_profit());

                arbt.update_place_order(transaction)?;

            },
            Err(e) => {
                if let Some(arbt) = self.arbts.iter_mut().find(|arbt| arbt.id() == our_arbt_id) {
                    arbt.set_status(ArbtStatus::DONE);
                }

                match e {
                    //"Account has insufficient balance for requested action."
                    BinanceChannelError { binance_content_error: Some(binance::errors::BinanceContentError { code: -2022, msg, .. }), error: None} => {
                        //error!("binance placing error: {} {:?}", msg, e);
                        bail!("{} for request: {:?}", msg, pou.order_request);
                    }
                    //"Order would immediately match and take." - LimitMaker
                    BinanceChannelError { binance_content_error: Some(binance::errors::BinanceContentError { code: -2010, msg, .. }), error: None} => {
                        bail!("{} for request: {:?}", msg, pou.order_request);
                    }
                    rest => {
                        bail!("Placing error {}: {:?} with request: {:?}", pou.order_request.symbol, rest, pou.order_request);
                    }
                }
            }
        }

        Ok(())
    }

    fn _handle_hft_event_best_book_arbt(&mut self, _market_best_set: MarketBest) -> anyhow::Result<()> {
            
        Ok(())
    }
}

#[cfg(test)]
mod tests {

    
}