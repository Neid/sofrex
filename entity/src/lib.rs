use std::str::FromStr;



pub mod arbt;
pub mod best_book;
pub mod market_info;
pub mod order_request;
pub mod order_update;
pub mod sea_orm_active_enums;
pub mod arbt_leftovers;
pub mod arbt_leftovers_log;
pub mod type_match;
pub mod trade;
pub mod mm_order;
pub mod mm_price_log;
pub mod strategy;



pub struct ArbtIdCounter {
    pub arbt_id: usize,
    pub counter: usize,
}

impl ArbtIdCounter {
    pub fn new() -> Self {
        Self {
            arbt_id: 0,
            counter: 1,
        }
    }

    pub fn to_string(&self) -> String {
        format!("{}_{}", self.arbt_id, self.counter)
    }

    pub fn next(&self) -> ArbtIdCounter {
        Self {
            arbt_id: self.arbt_id,
            counter: self.counter + 1,
        }
    }
}

impl FromStr for ArbtIdCounter {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let mut split = s.split('_');
        let arbt_id = split.next().ok_or("Separator '_' not found")?.parse::<usize>().map_err(|e|e.to_string())?;
        let counter = split.next().ok_or("Counter mumber after separator '_' not found")?.parse::<usize>().map_err(|e|e.to_string())?;
        Ok(Self {
            arbt_id,
            counter,
        })
    }
}