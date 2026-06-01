
//use async_trait::async_trait;
use chrono::prelude::*;
use num::ToPrimitive;
use std::env;
use std::fmt::Debug;

//use ftx::rest::{OrderInfo, OrderStatus, Side};
//use ftx::ws::Fill;

use crate::strategy::step::{StrategyStep, StrategyStepCommon, StrategyTypes};
use crate::strategy::StrategyCalc;
use super::half_filled::HalfFilled;
use super::placing::Placing;
use crate::strategy::avellaneda_stoikov::AvellanedaStoikov;
use crate::model::{StrategyOrder, Command, StrategyOrderStatus, StrategyTrade, StrategySide};
use crate::strategy::step::{ApiSend, CmdApiSender, StepModifyOrder};


#[derive(Debug, Copy, Clone, PartialEq)]
pub enum ModifyTrade {
    Bid,
    Ask,
    Both,
}

#[derive(Debug, Clone)]
pub struct Pair<Strategy>
where
    Strategy: Debug + Clone + StrategyTypes
{
    pub bid_order: Strategy::Order,
    pub ask_order: Strategy::Order,
    pub wait_modifying: bool,
    pub modified: ModifyTrade,
    pub modified_timer: DateTime<Utc>,
    pub modified_duration: i64,
    //rejected: usize, // one of or both modify orders post_only rejected

    pub settings: Strategy::Settings,
}

impl<Strategy> Pair<Strategy>
where
    Strategy: Debug + Clone + StrategyTypes
{

    pub fn new(
        bid_order: Strategy::Order,
        ask_order: Strategy::Order,
        settings: Strategy::Settings,
    ) -> Self {
        let secods = env::var("INTERVAL_TICK").unwrap_or("1".to_string());
        let mut modified_duration: i64 = secods.parse().unwrap();
        modified_duration *= 3;
        Pair {
            bid_order,
            ask_order,
            wait_modifying: false,
            modified: ModifyTrade::Both,
            modified_timer: Utc::now(),
            modified_duration,

            //rejected: 0,
            settings,
        }
    }

    pub fn can_modify(&self) -> bool {
        self.bid_order.status() == StrategyOrderStatus::New && self.ask_order.status() == StrategyOrderStatus::New && !self.wait_modifying
    }

    pub async fn handle_command_into_step(mut self,
        cmd: &Command<Strategy::Order, Strategy::Trade>,
        strategy_calc: &mut AvellanedaStoikov) -> StrategyStep<Strategy> {

        match cmd {
            Command::IntervalTick if self.can_modify() => {
                //log::info!("interval tick trade status modify trades");

                let current_bid_price = self.bid_order.price();
                let current_ask_price = self.ask_order.price();
                let min_price_inc = strategy_calc.market_info.price_increment;

                let (bid_order_qty, ask_order_qty) = strategy_calc.dynamic_order_size();
                log::debug!("dynamic_order_size BID_QTY: {:?} ASK_QTY: {:?}", bid_order_qty, ask_order_qty);

                if let Some((_reservation_price, bid_price, ask_price)) = strategy_calc.calculate_reservation_price_and_optimal_spread() {

                    let bid_modify_order = StepModifyOrder {
                        id: self.bid_order.order_id().to_i64().unwrap_or_default(),
                        price: bid_price, // new price signal
                        size: bid_order_qty,
                        side: StrategySide::Buy
                    };

                    let ask_modify_order = StepModifyOrder {
                        id: self.ask_order.order_id().to_i64().unwrap_or_default(),
                        price: ask_price, // new price signal
                        size: ask_order_qty,
                        side: StrategySide::Sell
                    };

                    if (current_bid_price - bid_price).abs() >= min_price_inc
                        && (current_ask_price - ask_price).abs() >= min_price_inc
                    {
                        log::info!("IntervalTick Trade Modify both prices for BID: {} {:?} -> {:?} ASK: {} {:?} -> {:?}", bid_modify_order.id, current_bid_price,
                            bid_price, ask_modify_order.id, current_ask_price, ask_price);

                        self.modified = ModifyTrade::Both;
                        self.wait_modifying = true;

                        self.settings.send_api(ApiSend::StepModifyOrder(bid_modify_order)).await.unwrap();
                        self.settings.send_api(ApiSend::StepModifyOrder(ask_modify_order)).await.unwrap();

                        self.modified_timer = Utc::now();
                    } else if (current_bid_price - bid_price).abs() >= min_price_inc {
                        log::info!(
                            "IntervalTick Trade Modify BID price for BID: {} {:?} -> {:?}",
                            bid_modify_order.id,
                            current_bid_price,
                            bid_price
                        );

                        self.modified = ModifyTrade::Bid;
                        self.wait_modifying = true;

                        self.settings.send_api(ApiSend::StepModifyOrder(bid_modify_order)).await.unwrap();
                        self.modified_timer = Utc::now();
                    } else if (current_ask_price - ask_price).abs() >= min_price_inc {
                        log::info!(
                            "IntervalTick Trade Modify ASK price for ASK: {} {:?} -> {:?}",
                            ask_modify_order.id,
                            current_ask_price,
                            ask_price
                        );

                        self.modified = ModifyTrade::Ask;
                        self.wait_modifying = true;

                        self.settings.send_api(ApiSend::StepModifyOrder(ask_modify_order)).await.unwrap();
                        self.modified_timer = Utc::now();
                    }
                }
            }
            Command::IntervalTick => {
                log::info!("IntervalTick Trade wait for modify status: BID {:?} {} ASK {:?} {}", self.bid_order.status(), self.bid_order.order_id(), self.ask_order.status(), self.ask_order.order_id());
                if self.modified_timer.timestamp() + self.modified_duration < Utc::now().timestamp() {
                    log::info!("IntervalTick Trade wait timeout");

                    // why did we wait?
                    if self.is_bid_open() && self.is_ask_open() {
                        self.wait_modifying = false;
                        self.modified = ModifyTrade::Both; // default
                        return StrategyStep::Trade(self)
                    }
                    else if self.is_bid_closed() && self.is_ask_closed() {
                        return self.new_placing_step()
                    }
                    else {
                        let half_filled = HalfFilled::new_no_fill(&self.bid_order, &self.ask_order, self.settings);
                        return StrategyStep::HalfFilled(half_filled)
                    }
                }
            }
            Command::OrderInfo(order) => {
                //log::info!( Order Trade status: {:?}", order);

                let step = self.add_order_into_startegy_step(strategy_calc, order).await;
                return step;
            }
            Command::OrderFilled(fill) => {
                log::info!("Fill Trade {:?} order id {:?}({})", fill.price(), fill.order_id(), fill.size());
                let step = self.add_fill_into_strategy_step(fill);
                return step;
            }
            Command::DoneWaitingForSecondFill => {
                log::info!("DoneWaitingForSecondFill Trade {:?} fill", self);
            }
            _any => {
                //todo!("handle MmCommand: {:?}", any)
            }
        }
        StrategyStep::Trade(self)

    }

    pub async fn add_order_into_startegy_step(mut self, strategy_calc: &AvellanedaStoikov, order: &Strategy::Order) -> StrategyStep<Strategy> {

        self.log_order_info(order);

        log::info!("Trade wait_modifying: {:?} modified: {:?} order: {:?} {:?}", self.wait_modifying, self.modified, order.order_id(), order.status());

        match order.status() {
            StrategyOrderStatus::Open => {
                log::warn!("StrategyOrderStatus::Open - applicable to rest api only!");
                StrategyStep::Trade(self)
            }
            StrategyOrderStatus::New if self.wait_modifying && self.modified == ModifyTrade::Both => {
                match order.side() {
                    StrategySide::Buy => {
                        self.bid_order = order.clone();
                        self.modified = ModifyTrade::Ask;  // keep waiting just for ASK
                        StrategyStep::Trade(self)
                    }
                    StrategySide::Sell => {
                        self.ask_order = order.clone();
                        self.modified = ModifyTrade::Bid; // keep waiting just for BID
                        StrategyStep::Trade(self)
                    }
                }
            }
            StrategyOrderStatus::New if self.wait_modifying && (self.modified == ModifyTrade::Bid || self.modified == ModifyTrade::Ask) => {

                match order.side() {
                    StrategySide::Buy if self.is_ask_instant_fill() => {
                        let half_filled = HalfFilled::new_no_fill(order, &self.ask_order, self.settings);
                        StrategyStep::HalfFilled(half_filled)
                    }
                    StrategySide::Buy if self.is_ask_rejected() => {
                        self.settings.cancel_order(order.order_id().to_i64().unwrap_or_default()).await.unwrap();
                        self.new_placing_step()
                    }
                    StrategySide::Buy => {
                        self.bid_order = order.clone();
                        self.wait_modifying = false;
                        StrategyStep::Trade(self)
                    }
                    StrategySide::Sell if self.is_bid_instant_fill() => {
                        let half_filled = HalfFilled::new_no_fill(&self.bid_order, order, self.settings);
                        StrategyStep::HalfFilled(half_filled)
                    }
                    StrategySide::Sell if self.is_bid_rejected() => {
                        self.settings.cancel_order(order.order_id().to_i64().unwrap_or_default()).await.unwrap();
                        self.new_placing_step()
                    }
                    StrategySide::Sell => {
                        self.ask_order = order.clone();
                        self.wait_modifying = false;
                        StrategyStep::Trade(self)
                    }
                }
            }
            StrategyOrderStatus::New => {
                // can be New with filled.size!
                if self.bid_order.order_id() == order.order_id() {
                    self.bid_order = order.clone();
                }
                else if self.ask_order.order_id() == order.order_id() {
                    self.ask_order = order.clone();
                }
                else {
                    log::error!("new order we do not wait for wait_modifying: {:?} modified: {:?} order: {:?}", self.wait_modifying, self.modified, order);
                }
                StrategyStep::Trade(self)
            }
            StrategyOrderStatus::Rejected if self.wait_modifying && self.is_order_cancelled(order) => {

                match order.side() {
                    StrategySide::Buy => {
                        self.bid_order = order.clone();
                    }
                    StrategySide::Sell => {
                        self.ask_order = order.clone();
                    }
                }
                StrategyStep::Trade(self)
            }
            //StrategyOrderStatus::Closed if self.wait_modifying && order.is_rejected() => {
            StrategyOrderStatus::Rejected if self.wait_modifying => {

                match order.side() {
                    StrategySide::Buy => {
                        match self.modified {
                            ModifyTrade::Both => {
                                if self.bid_order.order_id() != order.order_id() {
                                    self.modified = ModifyTrade::Ask;
                                }
                                self.bid_order = order.clone();
                                StrategyStep::Trade(self)
                            }
                            // we waited for BID and got BID, but it was rejected so cancel ASK if open and go back to Placing
                            ModifyTrade::Bid => {
                                if self.is_ask_open() {
                                    self.settings.cancel_order(self.ask_id().to_i64().unwrap_or_default()).await.unwrap();
                                }
                                self.new_placing_step()
                            }
                            // we waited for ASK but got rejected BID, if it's our bid keep waiting for ASK update
                            // btw. most likely same condition ask above is_order_cancelled
                            ModifyTrade::Ask => {
                                if self.is_order_cancelled(order) {  // TODO should be is_bid_order_cancelled() here
                                    self.bid_order = order.clone();
                                }
                                else {
                                    log::info!("Unknown BID modify update for ASK waiting: {}", order.order_id());
                                }
                                StrategyStep::Trade(self)
                            }
                        }
                    }
                    StrategySide::Sell => {
                        match self.modified {
                            ModifyTrade::Both => {
                                if self.ask_order.order_id() != order.order_id() {
                                    self.modified = ModifyTrade::Bid;
                                }
                                self.ask_order = order.clone();
                                StrategyStep::Trade(self)
                            }
                            ModifyTrade::Bid => {
                                if self.is_order_cancelled(order) {  // TODO should be is_ask_order_cancelled() here
                                    self.ask_order = order.clone();
                                }
                                else {
                                    log::info!("Unknown ASK modify update for BID waiting: {}", order.order_id());
                                }
                                StrategyStep::Trade(self)
                            }
                            ModifyTrade::Ask => {
                                if self.is_bid_open() {
                                    self.settings.cancel_order(self.bid_id().to_i64().unwrap_or_default()).await.unwrap();
                                }
                                self.new_placing_step()
                            }
                        }
                    }
                }
            }
            //StrategyOrderStatus::Closed if self.wait_modifying && (order.is_instant_fill() || order.is_partial_fill_cancelled()) => {
            StrategyOrderStatus::Filled | StrategyOrderStatus::PartialFill if self.wait_modifying => {

                let new_placing = Placing::new(self.settings.clone());

                match order.side() {
                    StrategySide::Buy => {
                        match self.modified {
                            ModifyTrade::Both => {
                                // keep waiting to get info about modified ASK
                                if self.is_ask_open() {
                                    //self.bid_order = order.clone();
                                    //self.modified = ModifyTrade::Ask;
                                    //StrategyStep::Trade(self)
                                }
                                else {
                                    // keep waiting for ASK update (although ASK is closed now, we still have to wait for update and see)
                                    //self.bid_order = order.clone();
                                    //self.modified = ModifyTrade::Ask;
                                    //StrategyStep::Trade(self)
                                }
                                // change modified status also when it was instant fill (New will not arrive)
                                if self.bid_order.order_id() == order.order_id() && order.is_instant_fill() {
                                    //self.modified = ModifyTrade::Ask;  -- actually more often is to send New 
                                }
                                // change modified status only when order id is new (not info about closing current)
                                else if self.bid_order.order_id() != order.order_id() && strategy_calc.find_past_order_id(order.order_id().to_i64().unwrap_or_default()).is_none() {
                                    self.modified = ModifyTrade::Ask;
                                }
                                self.bid_order = order.clone();
                                StrategyStep::Trade(self)
                            }
                            ModifyTrade::Bid => {
                                // Some Closing happened for current BID, keep waiting for proper update and new BID, but no when it is instant fill
                                if self.bid_order.order_id() == order.order_id() {
                                    self.bid_order = order.clone();
                                    StrategyStep::Trade(self)
                                }
                                // we waited for BID and here it is and it's closed and ASK is open so HalfFill now
                                else if self.is_ask_open() {
                                    let half_filled = HalfFilled::new_no_fill(order, &self.ask_order, self.settings);
                                    StrategyStep::HalfFilled(half_filled)
                                }
                                else {
                                    // Both are closed and nothing to wait for, just switch to Placing
                                    StrategyStep::Placing(new_placing)
                                }
                            }
                            ModifyTrade::Ask => {
                                // we still have to wait for ASK update, just save order for future consideration
                                if self.bid_order.order_id() == order.order_id() {
                                    self.bid_order = order.clone();
                                }
                                StrategyStep::Trade(self)
                            }
                        }
                    }
                    StrategySide::Sell => {
                        match self.modified {
                            ModifyTrade::Both => {
                                // keep waiting to get info about modified BID
                                if self.is_bid_open() {
                                    //self.ask_order = order.clone();
                                    //self.modified = ModifyTrade::Bid;
                                    //StrategyStep::Trade(self)
                                }
                                else {
                                    // keep waiting for BID update (although BID is closed now, we still have to wait for update and see)
                                    //self.ask_order = order.clone();
                                    //self.modified = ModifyTrade::Bid;
                                    //StrategyStep::Trade(self)
                                }

                                // change modified status also when it was instant fill (New will not arrive)
                                if self.ask_order.order_id() == order.order_id() && order.is_instant_fill() {
                                    //self.modified = ModifyTrade::Bid;   -- actually more often is to send New
                                }
                                // change modified status only when order id was new (not info about closing current)
                                else if self.ask_order.order_id() != order.order_id() && strategy_calc.find_past_order_id(order.order_id().to_i64().unwrap_or_default()).is_none() {
                                    self.modified = ModifyTrade::Bid;
                                }
                                self.ask_order = order.clone();
                                StrategyStep::Trade(self)
                            }
                            // We got instant ASK fill although we requested modify BID, so keep waiting for new BID update
                            ModifyTrade::Bid => {
                                if self.ask_order.order_id() == order.order_id() {
                                    self.ask_order = order.clone();
                                }
                                StrategyStep::Trade(self)
                            }
                            // We waited for ASK and we got instant ASK
                            ModifyTrade::Ask => {
                                // Some Closing happened for current ASK, keep waiting for proper update and new ASK, but no when it is instant fill
                                if self.ask_order.order_id() == order.order_id() {
                                    self.ask_order = order.clone();
                                    StrategyStep::Trade(self)
                                }
                                else if self.is_bid_open() {
                                    // and BID is open so switch to HalfFilled
                                    log::info!("Switching to HalfFilled got Closed order: {:?}", order);
                                    let half_filled = HalfFilled::new_no_fill(&self.bid_order, order, self.settings);
                                    StrategyStep::HalfFilled(half_filled)
                                } else {
                                    // both are closed so switch to new placing - nothing to wait for
                                    StrategyStep::Placing(new_placing)
                                }
                            }
                        }
                    }
                }
            }
            //StrategyOrderStatus::Closed if self.wait_modifying == false && (order.is_instant_fill() || order.is_partial_fill_cancelled()) => {
            StrategyOrderStatus::Filled | StrategyOrderStatus::PartialFill if !self.wait_modifying => {

                // TODO if partial modified less than 10%-50% cancel any open and go back to placing?

                match order.side() {
                    StrategySide::Buy => {
                        if self.is_ask_open() {
                            let half_filled = HalfFilled::new_no_fill(order, &self.ask_order, self.settings);
                            StrategyStep::HalfFilled(half_filled)
                        }
                        else {
                            // Both are closed and nothing to wait for, just switch to Placing
                            self.new_placing_step()
                        }
                    }
                    StrategySide::Sell => {
                        if self.is_bid_open() {
                            // and BID is open so switch to HalfFilled
                            //log::info!("wait_modifying == false switching to HalfFilled got closed order: {:?}", order);
                            let half_filled = HalfFilled::new_no_fill(&self.bid_order, order, self.settings);
                            StrategyStep::HalfFilled(half_filled)
                        } else {
                            // both are closed so switch to new placing - nothing to wait for
                            self.new_placing_step()
                        }
                    }
                }
            }
            //StrategyOrderStatus::Closed if self.wait_modifying == false && order.is_rejected() => {
            StrategyOrderStatus::Rejected if !self.wait_modifying => {
                match order.side() {
                    StrategySide::Buy if self.bid_order.order_id() == order.order_id() => {
                        if self.is_ask_open() {
                            self.settings.cancel_order(self.ask_id().to_i64().unwrap_or_default()).await.unwrap();
                        }
                        self.new_placing_step()
                    }
                    StrategySide::Buy => {
                        log::info!("Trade random BID rejected close order: {:?}", order);
                        StrategyStep::Trade(self)
                    }
                    StrategySide::Sell if self.ask_order.order_id() == order.order_id() => {
                        if self.is_bid_open() {
                            self.settings.cancel_order(self.bid_id().to_i64().unwrap_or_default()).await.unwrap();
                        }
                        self.new_placing_step()
                    }
                    StrategySide::Sell => {
                        log::info!("Trade random ASK rejected close order: {:?}", order);
                        StrategyStep::Trade(self)
                    }
                }
            }
            // modify closed original order after modify
            StrategyOrderStatus::Closed if self.bid_order.order_id() == order.order_id() && order.is_filled() => {
                log::info!("Order Trade filled: {:?}", order);
                let half_filled = HalfFilled::new_no_fill(order, &self.ask_order, self.settings);
                StrategyStep::HalfFilled(half_filled)
            }
            StrategyOrderStatus::Closed if self.ask_order.order_id() == order.order_id() && order.is_filled() => {
                log::info!("Order Trade filled: {:?}",order);
                let half_filled = HalfFilled::new_no_fill(&self.bid_order, order, self.settings);
                StrategyStep::HalfFilled(half_filled)
            }
            StrategyOrderStatus::Closed if strategy_calc.find_past_order_id(order.order_id().to_i64().unwrap_or_default()).is_some() => {
                log::error!("Order Trade StrategyOrderStatus::Closed past order info: {:?}", order.order_id());
                StrategyStep::Trade(self)
            }
            StrategyOrderStatus::Closed => {
                log::error!("Order Trade StrategyOrderStatus::Closed not matched: {:?}", order);
                StrategyStep::Trade(self)
            }
            StrategyOrderStatus::Rejected => {
                todo!("Pair StrategyOrderStatus::Rejected")
            }
            StrategyOrderStatus::Filled => {
                todo!("Pair StrategyOrderStatus::Filled")
            }
            StrategyOrderStatus::PartialFill => {
                todo!("Pair StrategyOrderStatus::PartialFill")
            }
            StrategyOrderStatus::Canceled => todo!(),
            StrategyOrderStatus::Expired => todo!(),
            StrategyOrderStatus::Unknown => todo!(),
        }
    }

    pub fn add_fill_into_strategy_step(self, _fill: &Strategy::Trade) -> StrategyStep<Strategy> {

        StrategyStep::Trade(self)

        /*
        if !(self.bid_order.id == fill.order_id || self.ask_order.id == fill.order_id) {
            return StrategyStep::Trade(self);
        }

        if self.bid_order.id == fill.order_id && self.bid_order.remaining_size.unwrap() > fill.size
        {
            let rem = self.bid_order.remaining_size.unwrap();
            log::info!(
                "Fill Trade incomplete BID fill {}: rem: {} fill: {} keep waiting for rest",
                fill.order_id,
                rem,
                fill.size
            );
            self.bid_order.remaining_size = Some(rem - fill.size);
            return StrategyStep::Trade(self);
        }

        if self.ask_order.id == fill.order_id && self.ask_order.remaining_size.unwrap() > fill.size
        {
            let rem = self.ask_order.remaining_size.unwrap();
            log::info!(
                "Fill Trade incomplete ASK fill {}: rem: {} fill:{} keep waiting for rest",
                fill.order_id,
                rem,
                fill.size
            );
            self.ask_order.remaining_size = Some(rem - fill.size);
            return StrategyStep::Trade(self);
        }

        let mut half_filled = HalfFilled::new(
            &self.bid_order,
            &self.ask_order,
            fill,
            self.settings.clone()
        );
        half_filled.start_waiting_for_second_fill();

        StrategyStep::HalfFilled(half_filled)
        */
    }

}


impl<Strategy> StrategyStepCommon<Strategy> for Pair<Strategy>
where
    Strategy: Debug + Clone + StrategyTypes
{

    fn bid_order(&self) -> Option<&Strategy::Order> {
        Some(&self.bid_order)
    }

    fn bid_order_mut(&mut self) -> Option<&mut Strategy::Order> {
        Some(&mut self.bid_order)
    }

    fn ask_order(&self) -> Option<&Strategy::Order> {
        Some(&self.ask_order)
    }
    fn ask_order_mut(&mut self) -> Option<&mut Strategy::Order> {
        Some(&mut self.ask_order)
    }

    fn settings(&self) -> Strategy::Settings {
        self.settings.clone()
    }

}


#[cfg(test)]
mod tests {


}