use std::vec;

use mm::model::{BestBook, MmOrder, MmOrderCancel, MmOrderCancelResult, StrategyOrder, StrategyOrderStatus};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use tracing::{error, debug, warn};

use crate::mexc::MexcApiMsg;



#[derive(Debug, serde::Serialize)]
#[serde(
    tag = "method",
    content = "params",
    rename_all = "SCREAMING_SNAKE_CASE"
)]
pub enum SendableMessage {
    Subscription(Vec<String>),
    Unsubscription(Vec<String>),
    Ping,
}

#[derive(Debug, PartialEq)]
pub enum PositionStatus {
    PendingNewEntry,    // time between deciding to open position and order being placed
    NewEntry,           // entry order placed, waiting for fill, after fill still NewEntry
    PendingCancelEntry, // time between deciding to cancel entry order and order being cancelled
    PendingNewExit,     // time between deciding to open exit order and order being placed
    NewExit,            // exit order placed, waiting for fill
    PendingCancelExit,  // time between deciding to cancel exit order and order being cancelled
    Completed,          // position completed, cancelled or opportunity gone
}

pub struct Position {
    pub status: PositionStatus,
    pub id: u32,
    pub entry_best_book: BestBook,
    pub exit_best_book: Option<BestBook>,
    pub side: mm::model::StrategySide,
    //pub entry_time: std::time::Instant,
    //pub size: f64,
    pub entry_order: MmOrder,
    pub exit_order: MmOrder, //Vec<MmOrder>,  // for every partial fill we create new exit order
    pub static_profit: Decimal,
}

impl Position {
    pub fn new(
        entry_best_book: BestBook,
        side: mm::model::StrategySide,
        q_bid: Decimal,
        q_ask: Decimal,
    ) -> Self {

        // prepopulate entry and close order to have client_order_id generated for order update matches
        let mut entry_order = MmOrder {
            client_order_id: Some(Self::new_client_order_id()),
            market_name: entry_best_book.market_name.clone(),
            side,
            order_type: mm::model::StrategyOrderType::LimitMaker,
            size: dec!(0),
            price: dec!(0),   // updated when opportunity shows up
            time_in_force: Some(mm::model::StrategyTimeInForce::GTC),
            ..Default::default()
        };
        match entry_order.side {
            mm::model::StrategySide::Buy => {
                entry_order.size = q_bid;
            },
            mm::model::StrategySide::Sell => {
                entry_order.size = q_ask;
            },
        }

        let mut exit_order = MmOrder {
            client_order_id: Some(Self::new_client_order_id()),
            market_name: entry_best_book.market_name.clone(),
            side: side.reverse_side(),
            order_type: mm::model::StrategyOrderType::LimitMaker,
            size: dec!(0),
            price: dec!(0),
            time_in_force: Some(mm::model::StrategyTimeInForce::GTC),
            creation_time: None,
            event_time: None,
            ..Default::default()
        };

        match exit_order.side {
            mm::model::StrategySide::Buy => {
                exit_order.size = q_bid;
            },
            mm::model::StrategySide::Sell => {
                exit_order.size = q_ask;
            },
        }
        

        let static_profit = dec!(0.03); // up to 0.06
        
        // randomly select static profit from 0.02 to 0.05

        Self {
            status: PositionStatus::PendingNewEntry,
            id: rand::random::<u32>(),
            entry_best_book,
            exit_best_book: None,
            side,
            entry_order,
            exit_order,
            static_profit,
        }
    }

    pub fn new_client_order_id() -> String {
        mm::model::generate_client_order_id(Some("mp".into()))
    }

    pub fn id(&self) -> u32 {
        self.id
    }

    pub fn calc_unrealized_pnl(&self, current_best_book: &BestBook) -> Decimal {
        match self.side {
            mm::model::StrategySide::Buy => {
                (current_best_book.bid_price() - self.entry_best_book.ask_price())
                    * self.entry_order.cumulative_size()
            }
            mm::model::StrategySide::Sell => {
                (self.entry_best_book.bid_price() - current_best_book.ask_price())
                    * self.entry_order.cumulative_size()
            }
        }
    }

    pub fn calc_unrealized_price_only_pnl(&self, current_best_book: &BestBook) -> Decimal {
        match self.side {
            mm::model::StrategySide::Buy => {
                current_best_book.bid_price() - self.entry_order.price()
            }
            mm::model::StrategySide::Sell => {
                self.entry_order.price() - current_best_book.ask_price()
            }
        }
    }

    pub fn keep_exit_best_book(&mut self, close_best_book: BestBook) {
        self.exit_best_book = Some(close_best_book);
    }

    pub fn is_open(&self) -> bool {
        match self.status {
            PositionStatus::Completed => false,
            _ => true,
        }
    }

    pub fn is_filled_some(&self) -> bool {
        if self.entry_order.is_filled_some() || self.exit_order.is_filled_some() {
            return true;
        }
        false
    }

    pub fn calc_realized_pnl(&self) -> Decimal {
        match self.side {
            mm::model::StrategySide::Buy => {
                self.exit_order.cumulative_amount() - self.entry_order.cumulative_amount()
            }
            mm::model::StrategySide::Sell => {
                self.entry_order.cumulative_amount() - self.exit_order.cumulative_amount()
            }
        }
    }

    /// Create new order for opening position, setting price to current best book price
    /// and changing status to PendingNewEntry
    pub fn update_entry_order_and_status(&mut self, _drift: Decimal) -> &MmOrder {
        // let price = match self.entry_order.side {
        //     mm::model::StrategySide::Buy => self.entry_best_book.ask_price() - dec!(0.01),
        //     mm::model::StrategySide::Sell => self.entry_best_book.bid_price() + dec!(0.01),
        // };

        // follow best book 
        let price = match self.entry_order.side {
            mm::model::StrategySide::Buy => self.entry_best_book.bid_price(),
            mm::model::StrategySide::Sell => self.entry_best_book.ask_price(),
        };

        // TODO right now puts order immediately at out of range logic
        // adjust price by drift to avoid adverse selection
        // if drift > dec!(0.0) {
        //     price += drift;
        // }
        // else if drift < dec!(0.0) {
        //     price -= drift.abs();
        // }

        self.entry_order.price = price;

        self.change_status(PositionStatus::PendingNewEntry);
        &self.entry_order
    }

    /// Create new order for closing position, setting price to current best book price
    /// and changing status to PendingNewExit
    pub fn update_exit_order_and_status_when_signal_gone(&mut self) -> &MmOrder {
        let size = self.entry_order.cumulative_size();
        let price = match self.exit_order.side {
            mm::model::StrategySide::Buy => self.exit_best_book.as_ref().unwrap().ask_price() - dec!(0.01),
            mm::model::StrategySide::Sell => self.exit_best_book.as_ref().unwrap().bid_price() + dec!(0.01),
        };

        // new update new client order 
        self.exit_order.client_order_id = Some(Self::new_client_order_id());
        self.exit_order.size = size;
        self.exit_order.price = price;
        self.exit_order.creation_time = None;
        self.exit_order.event_time = None;

        self.change_status(PositionStatus::PendingNewExit);
        &self.exit_order
    }

    pub fn update_exit_order_with_static_profit(&mut self) -> &MmOrder {
        let entry_price = self.entry_order.price;
        let price = match self.exit_order.side {
            mm::model::StrategySide::Buy => {
                entry_price - self.static_profit
            },
            mm::model::StrategySide::Sell => {
                entry_price + self.static_profit
            },
        };

        // TODO fails with PartialFills
        self.exit_order.client_order_id = Some(Self::new_client_order_id());
        self.exit_order.price = price;

        //self.change_status(PositionStatus::PendingNewExit);
        &self.exit_order
    }

    pub fn is_matching_client_order_id(&self, client_order_id: &Option<String>) -> bool {
        if client_order_id == &self.entry_order.client_order_id {
            return true;
        }
        if client_order_id == &self.exit_order.client_order_id {
            return true;
        }
        false
    }

    pub fn cancel_entry_order(&self) -> MmOrderCancel {
        MmOrderCancel {
            order_id: self.entry_order.order_id.clone(),
            client_order_id: self.entry_order.client_order_id.clone(),
            market_name: self.entry_order.market_name.clone(),
        }
    }
    pub fn cancel_exit_order(&self) -> MmOrderCancel {
        MmOrderCancel {
            order_id: self.exit_order.order_id.clone(),
            client_order_id: self.exit_order.client_order_id.clone(),
            market_name: self.exit_order.market_name.clone(),
        }
    }
    pub fn cancel_entry_order_and_change_status(&mut self) -> MmOrderCancel {
        self.change_status(PositionStatus::PendingCancelEntry);
        self.cancel_entry_order()
    }

    pub fn cancel_exit_order_and_change_status(&mut self) -> MmOrderCancel {
        self.change_status(PositionStatus::PendingCancelExit);
        self.cancel_exit_order()
    }

    pub fn order_cancel_update_and_change_status(&mut self, mm_order_cancel_result: &MmOrderCancelResult) {
        if !self.is_matching_client_order_id(&mm_order_cancel_result.cancel.client_order_id) {
            debug!("Order cancel client_order_id {:?} does not match position entry {:?} or exit {:?} client_order_id, ignoring",
                mm_order_cancel_result.cancel.client_order_id, self.entry_order.client_order_id, self.exit_order.client_order_id);
            return;
        }

        match self.status {
            PositionStatus::PendingCancelEntry | PositionStatus::PendingCancelExit => {
                match mm_order_cancel_result.success {
                    true => {
                        self.change_status(PositionStatus::Completed);
                        // update order status to Canceled
                        if mm_order_cancel_result.cancel.client_order_id == self.entry_order.client_order_id {
                            self.entry_order.status = StrategyOrderStatus::Canceled;
                        } else if mm_order_cancel_result.cancel.client_order_id == self.exit_order.client_order_id {
                            self.exit_order.status = StrategyOrderStatus::Canceled;
                        }
                    },
                    false => {
                        error!("Failed to cancel entry order for position id {:?}, ", self.id);
                        self.change_status(PositionStatus::Completed);
                    }
                }
            },
            _ => {
                warn!("PositionStatus::{:?} got order cancel update: {:?}", self.status, mm_order_cancel_result);
            },
        }
    }

    pub fn best_book_update(&mut self, best_book: &BestBook) -> Vec<MexcApiMsg> {

        // if Positiion status is PendingNewEntry or PendingNewExit and current price is too far from
        // the placing price, cancel the order to avoid bad fills
        let distance = best_book.spread() * dec!(3);
        match self.status {
            PositionStatus::PendingNewEntry => {
                //debug!("Position id {:?} still PendingNewEntry, waiting for order fill or cancel", self.entry_order.order_id);
            }
            PositionStatus::NewEntry => {
                let order_price = self.entry_order.price;
                let out_of_range = match self.entry_order.side {
                    mm::model::StrategySide::Buy => best_book.ask_price() > order_price + distance,
                    mm::model::StrategySide::Sell => best_book.bid_price() < order_price - distance,
                };
                if out_of_range {
                    debug!("Position id {:?} entry order price {:?} is out of range of current best book {:?}, cancelling entry order",
                        self.id, order_price, best_book);
                    self.change_status(PositionStatus::PendingCancelEntry);

                    let mut msgs = vec![];
                    if self.entry_order.is_filled_some() {
                        debug!("Position id {:?} entry order is partially filled, keeping it and posting exit order with static profit", self.id);
                        let post_exit = self.cancel_exit_order();
                        msgs.push(MexcApiMsg::MmCancel(post_exit));

                        // entry order stil there
                        if self.entry_order.is_partial_fill() {
                            msgs.push(MexcApiMsg::MmCancel(self.cancel_entry_order_and_change_status()));
                        }
                    }
                    else {
                        msgs.push(MexcApiMsg::MmCancel(self.cancel_entry_order_and_change_status()));
                    }

                    return msgs;
                }
            },
            PositionStatus::PendingNewExit => {
                //debug!("Position id {:?} still PendingNewExit, waiting for order fill or cancel", self.exit_order.order_id);
            },
            PositionStatus::NewExit => {
                let order_price = self.exit_order.price;
                let out_of_range = match self.exit_order.side {
                    mm::model::StrategySide::Buy => best_book.ask_price() > order_price + distance,
                    mm::model::StrategySide::Sell => best_book.bid_price() < order_price - distance,
                };
                if out_of_range {
                    debug!("Position id {:?} exit order price {:?} is out of range of current best book {:?}, cancelling exit order",
                        self.id, order_price, best_book);
                    self.change_status(PositionStatus::PendingCancelExit);
                    return vec![MexcApiMsg::MmCancel(self.cancel_exit_order_and_change_status())];
                }
            },
            _ => {}
        }

        vec![]

        // low chances for shot fill when current price is outside of profit target, so cancel
            // if self.status == ShotStatus::ShotOrder {
            //     let shot_bb = &target.current_bb;
            //     let distance = self.profit_target * dec!(0.8);
            //     let diff = self.market.round_price(self.shot_price() * distance);
            //     let out_of_range = match self.shot_side() {
            //         StrategySide::Buy => self.shot_price() + diff <= shot_bb.bid_price(),
            //         StrategySide::Sell => self.shot_price() - diff >= shot_bb.ask_price(),
            //     };
            //     if out_of_range {
            //         debug!("Shot order price {:?} {:?} has low chances to fill PnL/Loss level: {:?}/{:?}
            //         current bb: {:?}, cancelling shot order", self.shot_side(), self.shot_price(), pnl, loss_level, shot_bb);
            //         self.change_status(ShotStatus::PendingCancel);
            //         self.mexc_api.cancel_strategy_order(&self.shot_order.mm_order);
            //     }
            // }
        
    }

    pub fn order_update(&mut self, order_update: &MmOrder) -> Option<MexcApiMsg> {

        if !self.is_matching_client_order_id(&order_update.client_order_id) {
            debug!("Order update client_order_id {:?} does not match position entry {:?} or exit {:?} client_order_id, ignoring",
                order_update.client_order_id, self.entry_order.client_order_id, self.exit_order.client_order_id);
            return None;
        }

        // update entry or exit order
        let mut is_enter_order_update = false;
        let mut is_exit_order_update = false;
        if order_update.client_order_id == self.entry_order.client_order_id {
            self.entry_order = order_update.clone();
            is_enter_order_update = true;
        } else if order_update.client_order_id == self.exit_order.client_order_id {
            self.exit_order = order_update.clone();
            is_exit_order_update = true;
        }

        match self.status {
            PositionStatus::PendingNewEntry => {
                match order_update.status() {
                    StrategyOrderStatus::New | StrategyOrderStatus::Open => {
                        self.change_status(PositionStatus::NewEntry);
                    },
                    StrategyOrderStatus::Closed | StrategyOrderStatus::Canceled | StrategyOrderStatus::Rejected => {
                        self.change_status(PositionStatus::Completed);
                    },
                    StrategyOrderStatus::Filled | StrategyOrderStatus::PartialFill => {
                        self.change_status(PositionStatus::NewEntry);
                        // here post Exit order as well with static_profit spread from entry fill price
                        let post_exit = self.update_exit_order_with_static_profit();
                        return Some(MexcApiMsg::MmOrder(post_exit.clone()));

                    },
                    st => {
                        error!("StrategyOrderStatus not handled: {:?}", st)
                    }
                }
            },
            PositionStatus::NewEntry => {
                match order_update.status() {
                    StrategyOrderStatus::New | StrategyOrderStatus::Open => {
                        //New can happen for pre placed exit order
                        if is_enter_order_update {
                            debug!("PositionStatus::NewEntry order got ExitOrder {:?} do nothing", order_update.status());
                        }
                        else {
                            error!("Order status {:?} while PositionStatus::NewEntry - SHOULD NOT HAPPEN", order_update.status());
                        }
                    }
                    StrategyOrderStatus::Closed | StrategyOrderStatus::Canceled | StrategyOrderStatus::Rejected => {
                        self.change_status(PositionStatus::Completed);
                    },
                    // TODO set new client_order id for each exit order
                    // StrategyOrderStatus::PartialFill => {
                    //     // when second partiall fill update client order id, ie. add 
                    //}
                    StrategyOrderStatus::Filled | StrategyOrderStatus::PartialFill => {
                        if is_exit_order_update {
                            debug!("PositionStatus::NewEntry order got profitable ExitOrder {:?} done here", self.calc_realized_pnl());
                            self.change_status(PositionStatus::Completed);
                        }
                        else {
                            debug!("Great {:?} we are in with fill: {:?}", order_update.order_id(), order_update.cumulative_size());
                            // here post Exit order as well with static_profit spread from entry fill price

                            let post_exit = self.update_exit_order_with_static_profit();
                            return Some(MexcApiMsg::MmOrder(post_exit.clone()));
                        }
                    },
                    st => {
                        error!("StrategyOrderStatus not handled: {:?}", st)
                    }
                }
            },
            PositionStatus::PendingCancelEntry => {
                match order_update.status() {
                    StrategyOrderStatus::New | StrategyOrderStatus::Open => {
                        error!("Order status {:?} while PositionStatus::NewEntry - SHOULD NOT HAPPEN", order_update.status());
                    }
                    StrategyOrderStatus::Closed | StrategyOrderStatus::Canceled | StrategyOrderStatus::Rejected => {
                        self.change_status(PositionStatus::Completed);
                    },
                    StrategyOrderStatus::Filled | StrategyOrderStatus::PartialFill => {
                        // we wanted to cancel but got fill, so now we are in now
                        // lack of profit or stop loss will trigger exit
                        self.change_status(PositionStatus::NewEntry);
                        // here post Exit order as well with static_profit spread from entry fill price
                        let post_exit = self.update_exit_order_with_static_profit();
                        return Some(MexcApiMsg::MmOrder(post_exit.clone()));
                    },
                    st => {
                        error!("StrategyOrderStatus not handled: {:?}", st)
                    }
                }
            },
            PositionStatus::PendingNewExit => { // basically gone because we post exit order after entry fill
                match order_update.status() {
                    StrategyOrderStatus::New | StrategyOrderStatus::Open => {
                        self.change_status(PositionStatus::NewExit);
                    },
                    StrategyOrderStatus::Closed | StrategyOrderStatus::Canceled | StrategyOrderStatus::Rejected => {
                        if self.entry_order.order_id() == order_update.order_id() {
                            debug!("Entry order got {:?} while PositionStatus::PendingNewExit - do nothing probably partifal fill cancel", order_update.status());
                        }
                        else {
                            self.change_status(PositionStatus::Completed);
                        }
                    },
                    StrategyOrderStatus::Filled | StrategyOrderStatus::PartialFill => {
                        self.change_status(PositionStatus::Completed);
                    },
                    st => {
                        error!("StrategyOrderStatus not handled: {:?}", st)
                    }
                }
            },
            PositionStatus::NewExit => {
                match order_update.status() {
                    StrategyOrderStatus::New | StrategyOrderStatus::Open => {
                        error!("Order status {:?} while PositionStatus::NewEntry - SHOULD NOT HAPPEN", order_update.status());
                    }
                    StrategyOrderStatus::Closed | StrategyOrderStatus::Canceled | StrategyOrderStatus::Rejected => {
                        if self.entry_order.order_id() == order_update.order_id() {
                            debug!("Entry order got {:?} while PositionStatus::PendingNewExit - do nothing probably partifal fill cancel", order_update.status());
                        }
                        else {
                            self.change_status(PositionStatus::Completed);
                        }
                    },
                    StrategyOrderStatus::PartialFill => {
                        debug!("Exit order partially filled: {:?} keep waiting for rest", order_update.cumulative_size());
                    },
                    StrategyOrderStatus::Filled => {
                        debug!("profitable position close price profit: {:?}", self.calc_realized_pnl());
                        self.change_status(PositionStatus::Completed);
                    },
                    st => {
                        error!("StrategyOrderStatus not handled: {:?}", st)
                    }
                }
            },
            PositionStatus::PendingCancelExit => {
                match order_update.status() {
                    StrategyOrderStatus::New | StrategyOrderStatus::Open => {
                        error!("Order status {:?} while PositionStatus::NewEntry - SHOULD NOT HAPPEN", order_update.status());
                    }
                    StrategyOrderStatus::Closed | StrategyOrderStatus::Canceled | StrategyOrderStatus::Rejected => {
                        self.change_status(PositionStatus::Completed);
                    },
                    StrategyOrderStatus::Filled | StrategyOrderStatus::PartialFill => {
                        self.change_status(PositionStatus::Completed);
                    },
                    st => {
                        error!("StrategyOrderStatus not handled: {:?}", st)
                    }
                }
            },
            PositionStatus::Completed => {
                warn!("PositionStatus::Completed got order update: {:?}", order_update);
            },
        }

        None
    }

    #[track_caller]
    pub fn change_status(&mut self, new_status: PositionStatus) {
        let caller_location = std::panic::Location::caller();
        let file_path = caller_location.file();
        let line_num = caller_location.line();

        debug!("{:?} {:?} position status from {:?} to {:?}", file_path, line_num, self.status, new_status);
        self.status = new_status;
    }
}

