
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
//use surrealdb::Surreal;
//use surrealdb::engine::remote::ws::Client;
//use surrealdb::engine::remote::ws::Ws;
//use surrealdb::sql::Thing;

//pub type SurrealClient = Surreal<Client>;


/* #[derive(Debug, Deserialize)]
pub struct Record {
    #[allow(dead_code)]
    id: Thing,
} */

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct Ticker {
    pub market_name: String,
    pub bid_quantity: Decimal,
    pub bid_price: Decimal,
    pub ask_price: Decimal,
    pub ask_quantity: Decimal,
    pub last_update: u128,
}