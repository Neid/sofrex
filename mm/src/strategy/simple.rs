
use rust_decimal::Decimal;
use crate::model::{MmBracket, MmOrder};
use rust_decimal_macros::dec;
use tracing::{debug, error, info};
use std::fmt::Display;

use crate::model::{ExtendBalance, StrategyOrder, StrategyOrderStatus, StrategySide};
use crate::bnc::CombinedOrderUpdateEvent;

use crate::model::StrategyComm;



#[derive(Debug)]
pub enum StrategyStep {
    Done,
}

pub enum StrategyEvent {
    // explicitly convert OrderUpdate to StrategyEvent
    StrategyOrderStatus(StrategyOrderStatus, Box<MmOrder>),
    CombinedOrderUpdateEvent(Box<CombinedOrderUpdateEvent>),
}

impl From<&MmOrder> for StrategyEvent {
    fn from(order_update: &MmOrder) -> Self {
        StrategyEvent::StrategyOrderStatus(order_update.status(), Box::new(order_update.clone()))
    }
}
impl From<CombinedOrderUpdateEvent> for StrategyEvent {
    fn from(combined_order_update: CombinedOrderUpdateEvent) -> Self {
        StrategyEvent::CombinedOrderUpdateEvent(Box::new(combined_order_update))
    }
}

impl Display for StrategyStep {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StrategyStep::Done => write!(f, "StrategyStep::Done"),
        }
    }
}

#[derive(Debug)]
#[derive(Default)]
pub struct StrategyStats {
    pub number_of_placing: i32,
    pub number_of_placing_one_side: i32,
    pub number_of_pair: i32,
    pub number_of_cancel_replace_in_pair: i32,
    pub number_of_half_filled: i32,
    pub numbe_of_expired_half_filled: i32,
}

pub struct StrategyData
{
    pub settings: StrategyComm,
    pub balances: Box<dyn ExtendBalance>,
    q_max: Decimal,
    min_order_value: Decimal,
    bracket: MmBracket,
    #[allow(dead_code)]
    stats: StrategyStats,
    /// Seed is the same for each run, so we can distinguish different test sessions
    order_id_seed: u32,
    order_id_counter: i32,

    // from StrategyCalc
    base_total: Decimal,
    quote_total: Decimal,

    /// DB primary key of the `strategy` row for this session (set after startup).
    pub strategy_db_id: Option<i32>,
}
impl StrategyData
{
    pub fn new(str_comm: StrategyComm, balances: Box<dyn ExtendBalance>, min_order_value: Decimal, ref_price: Option<Decimal>) -> Self {

        let (base, quote) = {
            (
                balances.get_balance(&str_comm.market.base).unwrap_or_default(),
                balances.get_balance(&str_comm.market.quote).unwrap_or_default(),
            )
        };
        info!("Strategy {} balance: {} {} balance: {}", str_comm.market.base, base, str_comm.market.quote, quote);
        let q_max = match str_comm.market.market_type {
            crate::model::MarketType::Perpetual => {
                let price = ref_price.unwrap_or(Decimal::ONE);
                quote / dec!(10) / price
            }
            crate::model::MarketType::Spot => base / dec!(4),
        };
        info!("Strategy {} q_max: {}", str_comm.market.base, q_max);

        // TODO setup thread for listening to HftEvent from BncCommunication
        let bracket = MmBracket::new();
        let order_id_seed = rand::random::<u32>();
        Self {
            settings: str_comm,
            balances,
            q_max,
            min_order_value,
            bracket,
            stats: StrategyStats::default(),
            order_id_seed,
            order_id_counter: 0,
            base_total: base,
            quote_total: quote,
            strategy_db_id: None,
        }
    }

    pub fn q_max(&self) -> Decimal {
        self.q_max
    }

    pub fn min_order_value(&self) -> Decimal {
        self.min_order_value
    }

    pub fn bracket(&self) -> &MmBracket {
        &self.bracket
    }
    pub fn bracket_mut(&mut self) -> &mut MmBracket{
        &mut self.bracket
    }

    pub fn bid_client_order_id(&mut self) -> String {
        self.order_id_counter += 1;
        format!("{}_{}_b", self.order_id_seed, self.order_id_counter)
    }

    pub fn ask_client_order_id(&mut self) -> String {
        self.order_id_counter += 1;
        format!("{}_{}_a", self.order_id_seed, self.order_id_counter)
    }

    pub fn bid_ask_client_order_id(&mut self) -> (String, String) {
        (self.bid_client_order_id(), self.ask_client_order_id())
    }

    // pub fn strategy_calc(&self) -> &S {
    //     &self.strategy_calc
    // }

    pub fn bid_order(&self) -> Option<&MmOrder> {
        self.bracket.bid_ref()
    }
    pub fn ask_order(&self) -> Option<&MmOrder> {
        self.bracket.ask_ref()
    }

    /// Catches matching orders when we have already placed orders and we are waiting for them i.e. we have order_id
    /// So it does not guard agains Rejected where order id is -1
    pub fn guard_matching_order_id_update(&self, order: &impl StrategyOrder) -> bool {
        let bid_order = self.bid_order();
        let ask_order = self.ask_order();

        if order.side() == StrategySide::Buy && bid_order.is_none() {
            debug!("No Bracket BID order to match against incoming order update {:?} {:?}", order.order_id(), order.status());
            return false;
        }
        if order.side() == StrategySide::Sell && ask_order.is_none() {
            debug!("No Bracket ASK order to match against incoming order update {:?} {:?}", order.order_id(), order.status());
            return false;
        }

        // not our/current order update
        if let Some(bid) = bid_order && bid.order_id() != order.order_id() && order.side() == StrategySide::Buy {
            error!("Bracket BID order {:?} {:?} diffrent from incoming order {:?} {:?}", bid.order_id(), bid.status(), order.order_id(), order.status());
            return false;
        }
        if let Some(ask) = ask_order && ask.order_id() != order.order_id() && order.side() == StrategySide::Sell {
            debug!("Bracket ASK order {:?} {:?} diffrent from incoming order {:?} {:?}", ask.order_id(), ask.status(), order.order_id(), order.status());
            return false;
        }
        true
    }

    pub fn cancel_order(&self, order: &impl StrategyOrder) {
        self.settings.exchange_api.cancel_strategy_order(order);
    }

    pub fn base_balance(&self) -> Decimal {
        // this is locking
        //self.settings.base_balance().unwrap_or_default()
        // this is not
        //self.strategy_calc.base_wallet_qty()

        self.base_total
    }

    pub fn set_base_balance(&mut self, balance: Decimal) {
        //self.settings.set_base_balance(balance.to_f64().unwrap_or_default());
        self.base_total = balance;
    }

    pub fn quote_balance(&self) -> Decimal {
        // this is locking
        //self.settings.quote_balance().unwrap_or_default()
        // this is not
        //self.strategy_calc.quote_wallet_qty()
        self.quote_total
    }

    pub fn set_quote_balance(&mut self, balance: Decimal) {
        //self.settings.set_quote_balance(balance.to_f64().unwrap_or_default());
        //self.strategy_calc.update_wallet_balance(self.base_balance(), balance);
        self.quote_total = balance;
    }

    pub fn base_symbol(&self) -> &str {
        &self.settings.market.base
    }
    pub fn quote_symbol(&self) -> &str {
        &self.settings.market.quote
    }

}
