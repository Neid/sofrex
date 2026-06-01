

use num::ToPrimitive;
use rust_decimal_macros::dec;
//use async_trait::async_trait;
use std::fmt::Debug;

//use ftx::rest::{Order, StrategyOrderStatus, StrategySide, OrderType};
//use ftx::ws::Fill;

use super::pair::Pair;
use super::half_filled::HalfFilled;
//use crate::ib_mm::api_sender::ApiSend;
use crate::strategy::avellaneda_stoikov::AvellanedaStoikov;
use crate::model::{StrategyOrder, StrategyOrderStatus, StrategyOrderType, StrategyTrade, StrategySide, Command};
use crate::strategy::step::{ApiSend, StrategyStep, StrategyStepCommon, StrategyTypes};
use crate::strategy::step::{CmdApiSender, StepPlaceOrder};
use crate::strategy::StrategyCalc;



#[derive(Debug, Clone)]
pub struct Placing<Strategy>
where
    Strategy: StrategyTypes
{
    pub bid_order: Option<Strategy::Order>,
    pub ask_order: Option<Strategy::Order>,
    pub wait_placing: bool,
    pub settings: Strategy::Settings
}


impl<Strategy> Placing<Strategy>
where
    Strategy: Debug + Clone + StrategyTypes
{
    pub fn new(settings: Strategy::Settings) -> Self {
        Placing {
            bid_order: None,
            ask_order: None,
            wait_placing: false,
            settings
        }
    }

    pub async fn cancel_any_open(&mut self) -> anyhow::Result<()> {
        // cancel any open trades
        if self.bid_order.is_some() {
            let bid = self.bid_order.take().unwrap();

            if bid.status() == StrategyOrderStatus::New {
                self.settings.cancel_order(bid.order_id().to_i64().unwrap_or_default()).await?;
            }
            self.wait_placing = false;
        }

        if self.ask_order.is_some() {
            let ask = self.ask_order.take().unwrap();

            if ask.status() == StrategyOrderStatus::New {
                self.settings.cancel_order(ask.order_id().to_i64().unwrap_or_default()).await?;
            }
            self.wait_placing = false;
        }

        Ok(())
    }

    pub fn open_orders(&self) -> usize {
        let mut count = 0;
        if self.bid_order.is_some() {
            count += 1;
        }
        if self.ask_order.is_some() {
            count += 1;
        }
        count
    }

    pub fn can_place(&self) -> bool {
        self.bid_order.is_none() && self.ask_order.is_none() && !self.wait_placing
    }


    pub async fn handle_command_into_step(mut self,
        cmd: &Command<Strategy::Order, Strategy::Trade>,
        strategy_calc: &mut AvellanedaStoikov) -> StrategyStep<Strategy> {

        let mid_price = strategy_calc.best_book().mid_price();

        match cmd {
            Command::IntervalTick => {

                let (mut bid_price, mut ask_price) =
                        (strategy_calc.best_book().bid_price(), strategy_calc.best_book().ask_price());
                let (bid_order_qty, ask_order_qty) = strategy_calc.dynamic_order_size();
                let reservation_price;

                if strategy_calc.best_book().is_set() {
                    let _book_spread = strategy_calc.best_book().spread();

                    if let Some((rp, optimal_bid, optimal_ask)) =
                        strategy_calc.calculate_reservation_price_and_optimal_spread()
                    {
                        let _optimal_spread = optimal_ask - optimal_bid;
                        log::info!("Tick BID: {:?}({:?}) ASK: {:?}({:?}) MID: {:?} RES_P: {:?} OBID: {:?} OASK: {:?}",
                            bid_price, bid_order_qty, ask_price, ask_order_qty, mid_price,
                            rp, optimal_bid, optimal_ask);
                        //log::info!("BBO spread {:?} OPTIMAL spread {:?}", book_spread, optimal_spread);

                        // we do post only orders so it will be cancelled if our price is better then current bid
                        // somehow it usually happens when kappa goes below zero and those trades later seems to be loosing
                        // some kind of jump in trading intensity
                        // so skip that round
                        //let min_price_inc = dec!(0.0025);
                        if optimal_bid >= bid_price {
                            //optimal_bid = bid_price - min_price_inc;
                            //log::info!("optimal bid is too good (post only will cancel), lower it {}", optimal_bid);
                            //continue;
                        }
                        if optimal_ask < ask_price {
                            //optimal_ask = ask_price + min_price_inc;
                            //log::info!("optimal ask is too good (post only will cancel), increase it {}", optimal_ask);
                            //continue;
                        }

                        bid_price = optimal_bid;
                        ask_price = optimal_ask;
                        reservation_price = rp;
                    } else {
                        return StrategyStep::Placing(self);
                    }
                } else {
                    return StrategyStep::Placing(self);
                }

                if self.can_place() {
                    log::info!("placing both orders");
                    self.wait_placing = true;

                    //Settings::

                    // wait for orders to place
                    let place_bid_order: StepPlaceOrder = StepPlaceOrder {
                        side: StrategySide::Buy,
                        price: bid_price,
                        r#type: StrategyOrderType::Limit,
                        size: bid_order_qty,
                        reduce_only: false,
                        ioc: false,
                        post_only: self.settings.post_only(), // optional; client order id
                        reject_on_price_band: false,
                        reservation_price: Some(reservation_price)
                    };
                    // TODO should return Result
                    self.settings.send_api(ApiSend::StepPlaceOrder(place_bid_order)).await.unwrap();

                    let place_ask_order: StepPlaceOrder = StepPlaceOrder {
                        side: StrategySide::Sell,
                        price: ask_price,
                        r#type: StrategyOrderType::Limit,
                        size: ask_order_qty,
                        reduce_only: false,
                        ioc: false,
                        post_only: self.settings.post_only(),// optional; client order id
                        reject_on_price_band: false,
                        reservation_price: Some(reservation_price)
                    };
                    self.settings.send_api(ApiSend::StepPlaceOrder(place_ask_order)).await.unwrap();
                } else {
                    log::info!("can't place new orders for Placing - wait_placing")
                }
            }
            Command::OrderInfo(order) => {
                let step = self.add_order_into_startegy_step(strategy_calc, order).await;
                return step;
            }
            Command::OrderFilled(fill) => {
                let step = self.add_fill_into_strategy_step(fill);
                return step;

            }
            Command::DoneWaitingForSecondFill => {
                log::info!("DoneWaitingForSecondFill Placing {:?} fill", self);
                //unimplemented!();   // no need to handle here - TODO separate strategy steps
            }
            Command::BestBook(_update_bbo) => {
                //unimplemented!();   // no need to handle here - TODO separate strategy steps
            }
            Command::BidsAsks(_limit_order_book) => {

            }
            Command::PositionBalance(_balance) => {
                //unimplemented!();   // no need to handle here - TODO separate strategy steps
            }
            Command::PlacingError(_placing_error) => {
                //todo!() create separate enum just for strategy steps
            }
            Command::OrderCancelResult(_placing_error) => {
                //todo!() create separate enum just for strategy steps
            }
        }
        StrategyStep::Placing(self)
    }
    
    

    pub async fn add_order_into_startegy_step(mut self, strategy_calc: &AvellanedaStoikov, order: &Strategy::Order) -> StrategyStep<Strategy> {

        self.log_order_info(order);
        
        let new_placing = Placing::new(self.settings.clone());
        let filled_size = order.cumulative_size();
        let _remaining_size = order.remaining_size();
        log::info!("Placing wait_placing: {:?} order: {:?} {:?}", self.wait_placing, order.order_id(), order.status());

        match order.status() {
            // This is like pending new or pending submit
            StrategyOrderStatus::Open => {
                match order.side() {
                    StrategySide::Buy if self.bid_order.is_none() => {
                        self.bid_order = Some(order.clone());
                    },
                    StrategySide::Sell if self.ask_order.is_none() => {
                        self.ask_order = Some(order.clone());
                    },
                    any => log::info!("got OrderStatus::New but we have it already: {:?}", any),
                }
                StrategyStep::Placing(self)
            }
            // happens after we wait for second fill (and cancel when not filled) and switch to Placing, so normal flow
            // order was already placed
            //StrategyOrderStatus::Closed if order.is_rejected() && self.wait_placing == false => {
            StrategyOrderStatus::Rejected if !self.wait_placing => {

                // just got info about previous steps Closed order
                if strategy_calc.find_past_order_id(order.order_id().to_i64().unwrap_or_default()).is_some() {
                    return StrategyStep::Placing(self)
                }

                match order.side() {
                    StrategySide::Buy if self.bid_order.is_none()  => {
                        if strategy_calc.find_past_order_id(order.order_id().to_i64().unwrap_or_default()).is_none() {
                            log::error!("Placing got unknown Closed Buy order when bid_order is None: {:?}", order.order_id());
                        }
                        StrategyStep::Placing(self)
                    }
                    StrategySide::Buy if self.bid_order.is_some() && order.order_id() == self.bid_id() => {
                        StrategyStep::Placing(new_placing)
                    }
                    StrategySide::Buy if self.bid_order.is_some() && order.order_id() != self.bid_id()  => {
                        log::error!("Placing got unknown Closed Buy order {:?} when bid_order is: {:?}", order.order_id(), self.bid_id());
                        StrategyStep::Placing(self)
                    }
                    StrategySide::Buy => {
                        panic!("not matched order for placing order {:?} {:?}", self, order)
                    }
                    StrategySide::Sell if self.ask_order.is_none()  => {
                        log::error!("Placing got unknown Closed Sell order when bid_order is None: {:?}", order.order_id());
                        StrategyStep::Placing(self)
                    }
                    StrategySide::Sell if self.ask_order.is_some() && order.order_id() == self.ask_id() => {
                        StrategyStep::Placing(new_placing)
                    }
                    StrategySide::Sell if self.ask_order.is_some() && order.order_id() != self.ask_id()  => {
                        log::error!("Placing got unknown Closed Sell order {:?} when bid_order is: {:?}", order.order_id(), self.ask_id());
                        StrategyStep::Placing(self)
                    }
                    StrategySide::Sell => {
                        panic!("not matched order for placing order {:?} {:?}", self, order)
                    }
                }
            }
            //StrategyOrderStatus::Closed if self.wait_placing && order.is_rejected() && strategy_calc.find_past_order_id(order.id()).is_none() => {
            StrategyOrderStatus::Rejected if self.wait_placing && strategy_calc.find_past_order_id(order.order_id().to_i64().unwrap_or_default()).is_none() => {
                log::info!("Placing rejected order so cancel_any_open {:?}", order);

                let placing = new_placing.clone();

                match order.side() {
                    StrategySide::Buy => {
                        if self.ask_order.is_some() && self.is_ask_open() {  // revert to 
                            self.settings.cancel_order(self.ask_id().to_i64().unwrap_or_default()).await.unwrap();
                            // Revert to new placing i.e. wait_placing = false, bid_order = None, ask_order = None
                            StrategyStep::Placing(placing)
                        }
                        else if self.ask_order.is_some() {
                            // new placing
                            StrategyStep::Placing(placing)
                        }
                        else { // keep waiting for ask
                            self.bid_order = Some(order.clone());
                            StrategyStep::Placing(self)
                        }
                    },
                    StrategySide::Sell => {
                        if self.bid_order.is_some() && self.is_bid_open() {
                            self.settings.cancel_order(self.bid_id().to_i64().unwrap_or_default()).await.unwrap();
                            // Revert to new placing i.e. wait_placing = false, bid_order = None, ask_order = None
                            StrategyStep::Placing(placing)
                        }
                        else if self.bid_order.is_some() {
                            StrategyStep::Placing(placing)
                        }
                        else { // keep waiting for bid
                            self.ask_order = Some(order.clone());
                            StrategyStep::Placing(self)
                        }
                    }
                }
            }
            //StrategyOrderStatus::Closed if self.wait_placing && order.is_rejected() && self.is_order_cancelled(&order) => {
            StrategyOrderStatus::Rejected if self.wait_placing && self.is_order_cancelled(order) => {
                log::info!("Closed/Cancelled previous order {:?}", order);
                match order.side() {
                    StrategySide::Buy => self.bid_order = Some(order.clone()),
                    StrategySide::Sell => self.ask_order = Some(order.clone()),
                }
                StrategyStep::Placing(self)
            }
            //StrategyOrderStatus::Closed if self.wait_placing && (order.is_instant_fill() || order.is_partial_fill_cancelled()) => {
            StrategyOrderStatus::Filled | StrategyOrderStatus::PartialFill if self.wait_placing  => {
                                //&& strategy_calc.find_past_order_id(order.id).is_none() => {
                log::info!("Placing Order instant fill got order info {:?}", order);

                match order.side() {
                    StrategySide::Buy if self.bid_order.is_none() && self.is_ask_open() => {
                        self.bid_order = Some(order.clone());
                        let half_filled = HalfFilled::new_no_fill(&self.bid_order.unwrap(), &self.ask_order.unwrap(), self.settings);
                        StrategyStep::HalfFilled(half_filled)
                    }
                    StrategySide::Buy if self.bid_order.is_none() && self.is_ask_closed() => {
                        // both closed so new placing
                        StrategyStep::Placing(new_placing)
                    }
                    StrategySide::Buy => {
                        let mut update = order.clone();
                        if let Some(bid_order) = self.bid_order {
                            update.add_filled_size(bid_order.cumulative_size());
                        }
                        self.bid_order = Some(update);
                        StrategyStep::Placing(self)
                    }
                    StrategySide::Sell if self.ask_order.is_none() && self.is_bid_open()  => {
                        self.ask_order = Some(order.clone());
                        let half_filled = HalfFilled::new_no_fill(&self.bid_order.unwrap(), &self.ask_order.unwrap(), self.settings);
                        StrategyStep::HalfFilled(half_filled)
                    }
                    StrategySide::Sell if self.ask_order.is_none() && self.is_bid_closed()  => {
                        // both closed so new placing
                        StrategyStep::Placing(new_placing)
                    }
                    StrategySide::Sell => {
                        let mut update = order.clone();
                        if let Some(ask_order) = self.ask_order {
                            update.add_filled_size(ask_order.cumulative_size());
                        }
                        self.ask_order = Some(update);
                        StrategyStep::Placing(self)
                    }
                }
            }
            // Partially Filled & Cancelled
            //StrategyOrderStatus::Closed if order.is_partial_fill_cancelled() && self.wait_placing == false => {
            StrategyOrderStatus::PartialFill if !self.wait_placing => {
                log::warn!("did not wait for instant closed order: {:?}", order);
                StrategyStep::Placing(self)
            }
            StrategyOrderStatus::Closed | StrategyOrderStatus::Rejected => {
                // order.is_filled() && wait_placing == false
                log::warn!("Placing wildcard order closed match: {:?}", order);
                StrategyStep::Placing(self)
            }
            //Instant Partial Fill (info arrives before Fill event)
            StrategyOrderStatus::New if filled_size > dec!(0) && order.size() > filled_size && self.wait_placing => {
                match order.side() {
                    StrategySide::Buy => {
                        if self.bid_order.is_none() {
                            // save placing info
                            self.bid_order = Some(order.clone());
                        }
                        else {
                            let mut bid = self.bid_order.unwrap();
                            bid.add_filled_size(filled_size);
                            self.bid_order = Some(bid);
                        }
                    },
                    StrategySide::Sell => {
                        if self.ask_order.is_none() {
                            // save placing info
                            self.ask_order = Some(order.clone());
                        }
                        else {
                            let mut ask = self.ask_order.unwrap();
                            ask.add_filled_size(filled_size);
                            self.ask_order = Some(ask);
                        }
                    }
                }

                if self.bid_order.is_some() && self.ask_order.is_some() {
                    self.wait_placing = false;

                    if self.is_bid_open() && self.is_ask_open() {
                        let trade_step = Pair::new(self.bid_order.unwrap(), self.ask_order.unwrap(), self.settings.clone());
                        StrategyStep::Trade(trade_step)
                    }
                    else if self.is_bid_open() && self.is_ask_rejected() {
                        self.settings.cancel_order(self.bid_id().to_i64().unwrap_or_default()).await.unwrap();
                        self.new_placing_step()
                    }
                    else if self.is_ask_open() && self.is_bid_rejected() {
                        self.settings.cancel_order(self.ask_id().to_i64().unwrap_or_default()).await.unwrap();
                        self.new_placing_step()
                    }
                    else if self.is_bid_closed() || self.is_ask_closed() {
                        let half_filled = HalfFilled::new_no_fill(&self.bid_order.unwrap(), &self.ask_order.unwrap(), self.settings.clone());
                        StrategyStep::HalfFilled(half_filled)
                    }
                    else {
                        log::warn!("Placing both steps closed BID: {:?} ASK: {:?}", self.bid_order, self.ask_order);
                        self.new_placing_step()
                    }
                }
                else {
                    StrategyStep::Placing(self)
                }
            }
            StrategyOrderStatus::New => {
                match order.side() {
                    StrategySide::Sell | StrategySide::Buy if !self.wait_placing => {
                        // self.settings.cancel_order(order.id).await;
                        log::error!("New order {} but we are not waiting for it", order.order_id());
                    }
                    StrategySide::Buy => {
                        //if let Some(ask) = self.ask_order && ask.is_closed() {
                        if self.ask_order.is_some() && self.is_ask_rejected() {
                            self.bid_order = None;
                            self.ask_order = None;
                            self.settings.cancel_order(order.order_id().to_i64().unwrap_or_default()).await.unwrap();
                            self.wait_placing = false;
                        }
                        else {
                            self.bid_order = Some(order.clone());
                        }
                    }
                    StrategySide::Sell => {
                        if self.bid_order.is_some() && self.is_bid_rejected() {
                            self.bid_order = None;
                            self.ask_order = None;
                            log::info!("cancel order: {:?}", order.order_id());
                            self.settings.cancel_order(order.order_id().to_i64().unwrap_or_default()).await.unwrap();
                            self.wait_placing = false;
                        }
                        else {
                            self.ask_order = Some(order.clone());
                        }
                    }
                }

                if (self.bid_order.is_some() && (self.is_ask_instant_fill() || self.is_bid_partial_fill_cancelled()) )
                || (self.ask_order.is_some() && (self.is_bid_instant_fill() || self.is_ask_partial_fill_cancelled()) )
                {
                    let half_filled = HalfFilled::new_no_fill(&self.bid_order.unwrap(), &self.ask_order.unwrap(), self.settings);
                    StrategyStep::HalfFilled(half_filled)
                }
                else if (self.is_bid_open() && self.is_ask_rejected()) || (self.is_ask_open() && self.is_bid_rejected()) {
                    self.new_placing_step()
                }
                else if let Some(bid_order) = self.bid_order.take() && let Some(ask_order) = self.ask_order.take() {
                    self.wait_placing = false;
                    let trade_step = Pair::new(
                        bid_order,
                        ask_order,
                        self.settings.clone(),
                    );
                    StrategyStep::Trade(trade_step)
                }
                else {
                    StrategyStep::Placing(self)
                }
            }
            //StrategyOrderStatus::Rejected => {
            //    todo!("Placing StrategyOrderStatus::Rejected")
            //}
            StrategyOrderStatus::Filled => {
                todo!("Placing StrategyOrderStatus::Filled")
            }
            StrategyOrderStatus::PartialFill => {
                todo!("Placing StrategyOrderStatus::PartialFill")
            }
            StrategyOrderStatus::Canceled => todo!(),
            StrategyOrderStatus::Expired => todo!(),
            StrategyOrderStatus::Unknown => todo!(),
        }
    }
    

    // it is possible to receive fill before Order to try to switch immediately to HalfFilled
    pub fn add_fill_into_strategy_step(self, fill: &Strategy::Trade) -> StrategyStep<Strategy> {
        log::info!("placing fill {:?}", fill.order_id());

        /* With logic where we use Order to switch strategy steps this logic is not needed

        // let's assume we have at least order in
        if self.bid_order.is_some() && self.bid_id() == fill.order_id {
            let bid_order = self.bid_order.clone();
            let mut bid_order = bid_order.unwrap();

            let rem = bid_order.remaining_size.unwrap();
            if rem > fill.size {
                log::info!(
                    "Fill Placing incomplete BID fill {}: rem: {} fill: {}",
                    fill.order_id,
                    rem,
                    fill.size
                );
                bid_order.remaining_size = Some(rem - fill.size);
                self.bid_order = Some(bid_order);
                return StrategyStep::Placing(self);
            }

            // nothing to wait for because second part was already filled? with instant fill or something
            if self.ask_order.is_some() && self.ask_order.as_ref().unwrap().status == StrategyOrderStatus::Closed {
                let new_placing = Placing::new(self.settings.clone());
                return StrategyStep::Placing(new_placing);
            }

            let mut half_filled = HalfFilled {
                bid_order: self.bid_order.clone(),
                ask_order: self.ask_order.clone(),
                bid_fill: Some(fill.clone()),
                ask_fill: None,
                settings: self.settings.clone(),
                join_handle: None,
                waiting_time: 5,
            };
            half_filled.start_waiting_for_second_fill();
            return StrategyStep::HalfFilled(half_filled);

        } else if self.ask_order.is_some() && self.ask_id() == fill.order_id {
            let ask_order = self.ask_order.clone();
            let mut ask_order = ask_order.unwrap();

            let rem = ask_order.remaining_size.unwrap();
            if rem > fill.size {
                log::info!(
                    "Fill Placing incomplete ASK fill {}: rem: {} fill: {}",
                    fill.order_id,
                    rem,
                    fill.size
                );
                ask_order.remaining_size = Some(rem - fill.size);
                self.ask_order = Some(ask_order);
                return StrategyStep::Placing(self);
            }

            // nothing to wait for because second part was already filled? with instant fill or something
            if self.bid_order.is_some() && self.bid_order.as_ref().unwrap().status == StrategyOrderStatus::Closed {
                let new_placing = Placing::new(self.settings.clone());
                return StrategyStep::Placing(new_placing);
            }

            let mut half_filled = HalfFilled {
                bid_order: self.bid_order.clone(),
                ask_order: self.ask_order.clone(),
                bid_fill: None,
                ask_fill: Some(fill.clone()),
                settings: self.settings.clone(),
                join_handle: None,
                waiting_time: 5,
            };
            half_filled.start_waiting_for_second_fill();
            return StrategyStep::HalfFilled(half_filled);
        }
        */
        StrategyStep::Placing(self)
    }

}

impl<Strategy> StrategyStepCommon<Strategy> for Placing<Strategy>
where
    Strategy: Debug + Clone + StrategyTypes
{
    fn settings(&self) -> Strategy::Settings {
        self.settings.clone()
    }

    fn bid_order_mut(&mut self) -> Option<&mut Strategy::Order> {
        self.bid_order.as_mut()
    }
    fn bid_order(&self) -> Option<&Strategy::Order> {
        self.bid_order.as_ref()
    }

    fn ask_order_mut(&mut self) -> Option<&mut Strategy::Order> {
        self.ask_order.as_mut()
    }
    fn ask_order(&self) -> Option<&Strategy::Order> {
        self.ask_order.as_ref()
    }
}


/*
#[cfg(test)]
#[ctor::ctor]
fn init() {
    log4rs::init_file("../log4rs.yaml", Default::default()).expect("Configuration file log4rs.yaml not found");
}
*/

#[cfg(test)]
mod tests {

}

