
use async_trait::async_trait;
use serde::{Serialize, Deserialize};
use core::fmt::Debug;
//use std::collections::BTreeMap;
use std::fmt;

use rust_decimal::Decimal;
//use rust_decimal_macros::dec;


//use crate::ib_mm::api_sender::{ApiSender, CmdApiSender, ApiSend};
use crate::strategy::avellaneda_stoikov::AvellanedaStoikov;
use crate::model::{OrderId, StrategyOrder, StrategyOrderType, StrategySide, StrategyTrade};

pub mod placing;
pub mod pair;
pub mod half_filled;
use placing::Placing;
use pair::Pair;
use half_filled::HalfFilled;


#[derive(Debug, Copy, Clone, Serialize, Deserialize)]
pub enum ApiSend {
    StepPlaceOrder(StepPlaceOrder),
    StepModifyOrder(StepModifyOrder),
    StepCancelOrder(u64),
    StepCancelAllOrder(StepCancelAllOrder)
}

#[async_trait]
pub trait CmdApiSender {
    async fn send_api(&self, cmd: ApiSend) -> anyhow::Result<()>;
    async fn cancel_order(&self, order_id: i64) -> anyhow::Result<()>;
    async fn done_waiting_for_second_fill(&self) -> anyhow::Result<()>;

    fn post_only(&self) -> bool;
}


pub trait StrategyTypes {
    type MmCommand;
    type StrategyStep;
    type Settings:  Debug + Clone + CmdApiSender + Send + Sync + 'static;
    type Order: Debug + Clone + StrategyOrder;
    type Trade: Debug + Clone + StrategyTrade;
    type Balance;
    type BestBook;
}


#[derive(Debug)]
pub enum StrategyStep<Strategy>
where
    Strategy: Debug + Clone + StrategyTypes
    //Settings: Debug + Clone + CmdApiSender,
    //Order: Debug + Clone + StrategyOrder,
    //Trade: Debug + Clone + StrategyTrade,
    //Self: StrategyTypes,
{
    Placing(Placing<Strategy>),
    Trade(Pair<Strategy>),
    HalfFilled(HalfFilled<Strategy>)
}


impl<Strategy> StrategyStep<Strategy>
where
    Strategy: Debug + Clone + StrategyTypes
    //Settings: Debug + Clone + CmdApiSender,
    //Order: Debug + Clone + StrategyOrder,
    //Trade: Debug + Clone + StrategyTrade,
    //Self: StrategyTypes
{

    pub fn match_placing(self) -> Placing<Strategy> {
        match self {
            StrategyStep::Placing(placing) => placing,
            _ => panic!("should be strategy step Placing")
        }
    }

    pub fn match_trade(self) -> Pair<Strategy> {
        match self {
            StrategyStep::Trade(trade) => trade,
            _ => panic!("should be strategy step Trade")
        }
    }

    pub fn match_half_filled(self) -> HalfFilled<Strategy> {
        match self {
            StrategyStep::HalfFilled(half_filled) => half_filled,
            _ => panic!("should be startegy step HalfFilled")
        }
    }

    pub fn current_step_name(&self) -> String {
        match self {
            Self::Placing(_) => "Placing".to_owned(),
            Self::Trade(_) => "Trade".to_owned(),
            Self::HalfFilled(_) => "HalfFilled".to_owned()
        }
    }

    pub fn format(&self) -> String {
        match self {
            Self::Placing(p) => p.format(),
            Self::Trade(t) => t.format(),
            Self::HalfFilled(h) => h.format()
        }
    }

    pub async fn add_order_into_startegy_step(self, strategy_calc: &AvellanedaStoikov, order: &Strategy::Order) -> Self {

        match self {
            StrategyStep::Placing(placing) => placing.add_order_into_startegy_step(strategy_calc, order).await,
            StrategyStep::Trade(pair) => pair.add_order_into_startegy_step(strategy_calc, order).await,
            StrategyStep::HalfFilled(half_filled) => half_filled.add_order_into_startegy_step(strategy_calc, order).await,
        }
    }



}

impl<Strategy> fmt::Display for StrategyStep<Strategy>
where
    Strategy: Debug + Clone + StrategyTypes
    //Settings: Debug + Clone + CmdApiSender,
    //Order: Debug + Clone + StrategyOrder,
    //Trade: Debug + Clone + StrategyTrade,
    //Self: StrategyTypes
{
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "Step {}", self.current_step_name())
    }
}

pub trait StrategyStepCommon<Strategy>
where
    Strategy: Debug + Clone + StrategyTypes
{
    //async fn handle_command_into_step(mut self, cmd: &Cmd, strategy_calc: &mut StrategyCalc) -> StrategyStep<Settings, Order, Trade>;
    //async fn add_order_into_startegy_step(mut self, strategy_calc: &StrategyCalc, order: &Order) -> StrategyStep<Settings, Order, Trade>;
    //fn add_fill_into_strategy_step(self, fill: &Trade) -> StrategyStep<Settings, Order, Trade>;

    fn bid_order(&self) -> Option<&Strategy::Order>;
    fn bid_order_mut(&mut self) -> Option<&mut Strategy::Order>;
    fn ask_order(&self) -> Option<&Strategy::Order>;
    fn ask_order_mut(&mut self) -> Option<&mut Strategy::Order>;

    fn settings(&self) -> Strategy::Settings;
    

    fn bid_id(&self) -> OrderId {
        //self.bid_order.as_ref().unwrap().id
        match self.bid_order() {
            Some(order) => order.order_id(),
            None => OrderId::from_i64(0)
        }
    }
    fn ask_id(&self) -> OrderId {
        //self.ask_order.as_ref().unwrap().id
        match self.ask_order() {
            Some(order) => order.order_id(),
            None => OrderId::from_i64(0)
        }
    }

    fn is_bid_open(&self) -> bool {
        self.bid_order().filter(|&o| o.is_open()).is_some()
    }
    fn is_ask_open(&self) -> bool {
        self.ask_order().filter(|&o| o.is_open()).is_some()
    }

    fn is_bid_closed(&self) -> bool {
        self.bid_order().filter(|&o| o.is_closed()).is_some()
    }
    fn is_ask_closed(&self) -> bool {
        self.ask_order().filter(|&o| o.is_closed()).is_some()
    }

    fn is_bid_rejected(&self) -> bool {
        self.bid_order().filter(|&o| o.is_rejected()).is_some()
    }
    fn is_ask_rejected(&self) -> bool {
        self.ask_order().filter(|&o| o.is_rejected()).is_some()
    }

    fn is_bid_instant_fill(&self) -> bool {
        self.bid_order().filter(|&o| o.is_instant_fill()).is_some()
    }
    fn is_ask_instant_fill(&self) -> bool {
        self.ask_order().filter(|&o| o.is_instant_fill()).is_some()
    }

    fn is_bid_partial_fill_cancelled(&self) -> bool {
        self.bid_order().filter(|&o| o.is_partial_fill_cancelled()).is_some()
    }
    fn is_ask_partial_fill_cancelled(&self) -> bool {
        self.ask_order().filter(|&o| o.is_partial_fill_cancelled()).is_some()
    }

    fn is_order_cancelled(&self, order_info: &Strategy::Order) -> bool {

        if let Some(bid) = self.bid_order()
            && bid.order_id() == order_info.order_id() && order_info.is_rejected() {
                return true;
            }
        if let Some(ask) = self.ask_order()
            && ask.order_id() == order_info.order_id() && order_info.is_rejected() {
                return true;
            }

        false
    }

    fn new_placing(&self) -> Placing<Strategy> {
        Placing::new(self.settings())
    }

    fn new_placing_step(&self) -> StrategyStep<Strategy> {
        StrategyStep::Placing(self.new_placing())
    }

    fn log_order_info(&self, order: &Strategy::Order) {

        match order.side() {
            StrategySide::Buy => {
                log::info!(
                    "{:?} BID {} {}({}:{}:{})",
                    order.status(),
                    order.order_id(),
                    order.price(),
                    order.size(),
                    order.cumulative_size(),
                    order.remaining_size()
                );
            }
            StrategySide::Sell => {
                log::info!(
                    "{:?} ASK {} {}({}:{}:{})",
                    order.status(),
                    order.order_id(),
                    order.price(),
                    order.size(),
                    order.cumulative_size(),
                    order.remaining_size()
                );
            }
        }
    }

    fn format(&self) -> String {
        let bid_order = self.bid_order();
        let ask_order = self.ask_order();

        let mut ret = "BID: ".to_string();
        if bid_order.is_none() {
            ret += "None";
        }
        else {
            if let Some(bid) = bid_order {
                ret += &format!("{:?} order {} {}({}:{}:{})",
                            bid.status(),
                            //bid.side,
                            bid.order_id(),
                            bid.price(),
                            bid.size(),
                            bid.cumulative_size(),
                            bid.remaining_size());
            }
        }

        ret += " ASK: ";
        if ask_order.is_none() {
            ret += "None";
        }
        else {
            if let Some(ask) = ask_order {
                ret += &format!("{:?} order {} {}({}:{}:{})",
                            ask.status(),
                            //ask.side,
                            ask.order_id(),
                            ask.price(),
                            ask.size(),
                            ask.cumulative_size(),
                            ask.remaining_size());
            }
        }
        ret
    }
    
}

// avoid sending borrowed data in tokio channels 
#[derive(Debug, Copy, Clone, Serialize, Deserialize)]
pub struct StepPlaceOrder {
        //pub market: &'a str,
        pub side: StrategySide,
        // Price should be serialized even if it is None, otherwise
        // market orders will break; test with rest::tests::market_order
        pub price: Decimal,
        pub r#type: StrategyOrderType,
        pub size: Decimal,
        pub reduce_only: bool,
        pub ioc: bool,
        pub post_only: bool,
        //pub client_id: Option<&'a str>,
        pub reject_on_price_band: bool,
        /// avelenida & steikov only (for websocket forward for visualization)
        pub reservation_price: Option<Decimal>
}

#[derive(Debug, Copy, Clone, Serialize, Deserialize)]
pub struct StepModifyOrder {
    pub id: i64,
    pub price: Decimal,
    pub size: Decimal,
    pub side: StrategySide,
    //pub client_id: Option<&'a str>, // client order id
}

#[derive(Debug, Copy, Clone, Serialize, Deserialize)]
pub struct StepCancelAllOrder {
    //pub market: Option<&'a str>,
    pub side: Option<StrategySide>,
    pub conditional_orders_only: Option<bool>,
    pub limit_orders_only: Option<bool>,
}