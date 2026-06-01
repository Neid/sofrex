
use num::{ToPrimitive, Zero};
use tokio::time;
//use async_trait::async_trait;
use std::fmt::Debug;

//use ftx::rest::{OrderInfo, OrderStatus};
//use ftx::ws::Fill;

use crate::strategy::step::{StrategyStep, StrategyStepCommon, StrategyTypes};
use super::placing::Placing;
use crate::strategy::avellaneda_stoikov::AvellanedaStoikov;
use crate::model::{StrategyOrder, Command, StrategyOrderStatus, StrategyTrade};
use crate::strategy::step::{CmdApiSender};


#[derive(Debug)]
pub struct HalfFilled<Strategy> 
where
    Strategy: Debug + Clone + StrategyTypes
{
    pub bid_order: Strategy::Order,
    pub ask_order: Strategy::Order,

    pub bid_fill: Option<Strategy::Trade>,
    pub ask_fill: Option<Strategy::Trade>,
    pub settings: Strategy::Settings,
    pub join_handle: Option<tokio::task::JoinHandle<()>>,
    pub waiting_time: u64,
}

impl<Strategy> HalfFilled<Strategy>
where
    Strategy: Debug + Clone + StrategyTypes
{
    pub fn new(
        bid_order: &Strategy::Order,
        ask_order: &Strategy::Order,
        fill: &Strategy::Trade,
        settings: Strategy::Settings,
    ) -> Self {
        let mut bid_fill = None;
        let mut ask_fill = None;
        if Some(bid_order.order_id()) == fill.order_id() {
            bid_fill = Some(fill.clone());
        } else if Some(ask_order.order_id()) == fill.order_id() {
            ask_fill = Some(fill.clone());
        } else {
            panic!(
                "fill {:?} should match bid {:?} or ask {:?}",
                fill, bid_order, ask_order
            );
        }

        HalfFilled {
            bid_order: bid_order.clone(),
            ask_order: ask_order.clone(),
            bid_fill,
            ask_fill,
            settings,
            join_handle: None,
            waiting_time: 5,
        }
    }

    pub fn new_no_fill(bid_order: &Strategy::Order, ask_order: &Strategy::Order, settings: Strategy::Settings) -> Self {

        let mut hf = HalfFilled {
            bid_order: bid_order.clone(),
            ask_order: ask_order.clone(),
            bid_fill: None,
            ask_fill: None,
            settings,
            join_handle: None,
            waiting_time: 5,
        };
        hf.start_waiting_for_second_fill();
        hf
    }

    pub fn set_waiting_time(&mut self, waiting_time: u64) -> u64 {
        self.waiting_time = waiting_time;
        self.waiting_time
    }

    pub fn start_waiting_for_second_fill(&mut self) {
        let cancel_order_id;

        if self.is_bid_open() {
            cancel_order_id = self.bid_id();
        }
        else if self.is_ask_open() {
            cancel_order_id = self.ask_id();
        }
        else {
            panic!("At least one should be open BID {:?} ASK {:?}", self.bid_order(), self.ask_order());
        }

        /*
        if self.bid_fill.is_some() && self.ask_order.is_some() {
            cancel_order_id = self.ask_order.as_ref().unwrap().id;
        } else if self.ask_fill.is_some() && self.bid_order.is_some() {
            cancel_order_id = self.bid_order.as_ref().unwrap().id;
        } else if self.bid_fill.is_some() && self.bid_order.is_some() {
            // instant fill
            cancel_order_id = 0;
        } else if self.ask_fill.is_some() && self.ask_order.is_some() {
            // instant fill
            cancel_order_id = 0;
        } else {
            panic!("there should be at least one fill");
        }
        */

        let updater: <Strategy as StrategyTypes>::Settings = self.settings.clone();
        let waiting_time = self.waiting_time;
        let join_handle = tokio::spawn(async move {
            // wait 10 seconds for next fill, if passed then cancel
            tokio::time::sleep(time::Duration::from_secs(waiting_time)).await;

            // read which order to cancel

            if !cancel_order_id.is_zero() { // > 0 {
                updater.cancel_order(cancel_order_id.to_i64().unwrap_or_default()).await.unwrap();
                updater.done_waiting_for_second_fill().await.unwrap();
                //updater.send_command(Cmd::DoneWaitingForSecondFill).await.unwrap();
            }
        });
        self.join_handle = Some(join_handle);
    }

    pub fn restart_waiting_for_second_fill(&mut self) {
        self.abort_waiting_thread();
        self.start_waiting_for_second_fill();
    }

    pub fn abort_waiting_thread(&mut self) {
        if let Some(handle) = &self.join_handle {
            handle.abort();
            self.join_handle = None;
        }
    }

    

    pub fn fills(&self) -> usize {
        let mut fills = 0;
        if self.bid_fill.is_some() {
            fills += 1;
        }
        if self.ask_fill.is_some() {
            fills += 1;
        }
        fills
    }

    pub fn open_order(&self) -> Option<&Strategy::Order> {
        /*
        if self.bid_fill.is_none() && self.bid_order.is_some() {
            Some(&self.bid_order.as_ref().unwrap())
        } else if self.ask_fill.is_none() && self.ask_order.is_some() {
            Some(&self.ask_order.as_ref().unwrap())
        } else {
            None
        }
        */
        if self.bid_order().filter(|&o| o.is_open() ).is_some() {
            return self.bid_order()
        }

        if self.ask_order().filter(|&o| o.is_open() ).is_some() {
            return self.ask_order()
        }

        None
    }

    pub async fn handle_command_into_step(self,
        cmd: &Command<Strategy::Order, Strategy::Trade>,
        strategy_calc: &mut AvellanedaStoikov) -> StrategyStep<Strategy> {

        match cmd {
            Command::IntervalTick => {
                if let Some(open_order) = self.open_order() { log::info!("IntervalTick HalfFilled - waiting for second {:?} {}", open_order.side(), open_order.order_id()) }
                StrategyStep::HalfFilled(self)
            }
            Command::OrderInfo(order) => {
                
                self.add_order_into_startegy_step(strategy_calc, order).await
            }
            Command::OrderFilled(fill) => {
                // whatever, just return self, Filled is handled by OrderInfo
                if let Some(open_order) = self.open_order() { log::info!("Fill HalfFilled open order: {:?} fill order {:?} ({})", open_order.order_id(), fill.order_id(), fill.id()) }
                //let step = self.add_fill_into_strategy_step(&fill);
                //return step;

                StrategyStep::HalfFilled(self)
            }
            Command::DoneWaitingForSecondFill => {
                // switch back to placing
                log::info!("DoneWaitingForSecondFill half filled switch to placing");
                self.new_placing_step()
            }
            _any => {
                //log::info!("any remaining IBMmCommand: {:?}", any);
                StrategyStep::HalfFilled(self)
            }
        }

    }

    pub async fn add_order_into_startegy_step(mut self, _strategy_calc: &AvellanedaStoikov, order: &Strategy::Order) -> StrategyStep<Strategy> {

        self.log_order_info(order);


        match order.status() {
            StrategyOrderStatus::Open => {
                log::warn!("OrderStatus::Open - applicable to rest api only!");
                StrategyStep::HalfFilled(self)
            }
            StrategyOrderStatus::New => {
                // received info about fill with status new, so just update bid or ask status
                if order.order_id() == self.bid_order.order_id() {
                    self.bid_order = order.clone();
                }
                else if order.order_id() == self.ask_order.order_id() {
                    self.ask_order = order.clone();
                }
                else {
                    log::error!("HalfFilled does not wait for New orders: {:?}", order);
                }
                StrategyStep::HalfFilled(self)
            }
            StrategyOrderStatus::Rejected if order.order_id() == self.bid_order.order_id() || order.order_id() == self.ask_order.order_id() => {
                log::info!("HalfFilled order rejected go back to Placing: {:?}", order);
                self.abort_waiting_thread();
                self.new_placing_step()
            }
            StrategyOrderStatus::Rejected => {  // same as order.is_rejected()
                log::warn!("HalfFilled unrecognized Rejected order: {:?}", order);
                StrategyStep::HalfFilled(self)
            }
            StrategyOrderStatus::Filled if (self.is_bid_open() && order.order_id() == self.bid_order.order_id())
                                             || (self.is_ask_open() && order.order_id() == self.ask_order.order_id()) => {
                self.abort_waiting_thread();
                self.new_placing_step()
            }
            StrategyOrderStatus::Filled => {
                log::warn!("HalfFilled unrecognized Filled order: {:?}", order);
                StrategyStep::HalfFilled(self)
            }
            StrategyOrderStatus::PartialFill if (self.is_bid_open() && order.order_id() == self.bid_order.order_id())
                                             || (self.is_ask_open() && order.order_id() == self.ask_order.order_id()) => {
                self.abort_waiting_thread();
                self.new_placing_step()
            }
            StrategyOrderStatus::PartialFill => {
                log::warn!("HalfFilled unrecognized PartialFill order: {:?}", order);
                StrategyStep::HalfFilled(self)
            }
            StrategyOrderStatus::Closed => {
                log::error!("HalfFilled unrecognized Closed order: {:?}", order);
                StrategyStep::HalfFilled(self)
            }
            StrategyOrderStatus::Canceled => todo!(),
            StrategyOrderStatus::Expired => todo!(),
            StrategyOrderStatus::Unknown => todo!(),
        }
        /*
        match order.status {
            OrderStatus::Open => {
                log::warn!("OrderStatus::Open - applicable to rest api only!");
                StrategyStep::HalfFilled(self)
            }
            OrderStatus::New => {
                log::error!("HalfFilled does not wait for New orders: {:?}", order);
                StrategyStep::HalfFilled(self)
            }
            OrderStatus::Closed if self.is_bid_open() && (order.is_filled() || order.is_partial_fill_cancelled()) && order.id == self.bid_order.id => {
                self.abort_waiting_thread();
                self.new_placing_step()
            }
            OrderStatus::Closed if self.is_ask_open() && (order.is_filled() || order.is_partial_fill_cancelled()) && order.id == self.ask_order.id => {
                self.abort_waiting_thread();
                self.new_placing_step()
            }
            OrderStatus::Closed if order.is_rejected() && (order.id == self.bid_order.id || order.id == self.ask_order.id) => {
                log::info!("HalfFilled order rejected go back to Placing: {:?}", order);
                self.abort_waiting_thread();
                self.new_placing_step()
            }
            OrderStatus::Closed => {
                log::error!("HalfFilled unrecognized Closed order: {:?}", order);
                StrategyStep::HalfFilled(self)
            }
        }
        */
    }

    pub fn add_fill_into_strategy_step(mut self, fill: &Strategy::Trade) -> StrategyStep<Strategy> {
        if self.bid_fill.is_some()
            && self.ask_order.is_open()
            && fill.order_id() == Some(self.ask_order.order_id())
        {
            let ask_order = self.ask_order.clone();
            let ask_order = ask_order;

            let rem = ask_order.remaining_size();
            if rem > fill.size() {
                log::info!(
                    "Fill HalfFilled incomplete ASK fill {:?}: rem: {} fill: {}",
                    fill.order_id(),
                    rem,
                    fill.size()
                );
                //ask_order.remaining_size = Some(rem - fill.size);
                //ask_order.set_remaining_size(rem - fill.size());
                self.ask_order = ask_order;
                return StrategyStep::HalfFilled(self);
            }

            log::info!(
                "we got for ask {} trade closing fill {:?}",
                self.ask_order.order_id(),
                fill.order_id()
            );
            self.ask_fill = Some(fill.clone());

            // cancel waiting for fill
            self.abort_waiting_thread();

            let placing = Placing::new(self.settings.clone());
            return StrategyStep::Placing(placing);

        } else if self.ask_fill.is_some()
            && self.bid_order.is_open()
            && fill.order_id() == Some(self.bid_order.order_id())
        {
            let bid_order = self.bid_order.clone();
            let bid_order = bid_order;

            let rem = bid_order.remaining_size();
            if rem > fill.size() {
                log::info!(
                    "Fill HalfFilled incomplete BID fill {:?}: rem: {}  fill: {}",
                    fill.order_id(),
                    rem,
                    fill.size()
                );
                //bid_order.remaining_size = Some(rem - fill.size);
                //bid_order.set_remaining_size(rem - fill.size());
                self.bid_order = bid_order;
                return StrategyStep::HalfFilled(self);
            }

            log::info!(
                "we got for bid {} trade closing fill {:?}",
                self.bid_order.order_id(),
                fill.order_id()
            );
            self.bid_fill = Some(fill.clone());

            // cancel waiting for fill
            self.abort_waiting_thread();

            let placing = Placing::new(self.settings.clone());
            return StrategyStep::Placing(placing);
        }
        StrategyStep::HalfFilled(self)
    }

}


impl<Strategy> StrategyStepCommon<Strategy> for HalfFilled<Strategy>
where
    Strategy: Debug + Clone + StrategyTypes,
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