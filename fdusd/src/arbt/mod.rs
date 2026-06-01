use std::collections::HashMap;
use std::sync::Arc;
use async_trait::async_trait;
use binance::{rest_model::Transaction, ws_model::OrderUpdate, account::OrderRequest};
use anyhow::{bail, anyhow};
use chrono::Local;
use mm::model::ExchangeCommunication;
use rust_decimal::Decimal;
use sea_orm::{DatabaseConnection, Set, ActiveModelTrait, EntityTrait, QueryFilter, ColumnTrait};
use tracing::{debug, error};

use crate::model::{MarketBestSet, ArbtOrderUpdate, ArbtStatus, ArbtType, ArbtCoin};
//use entity::arbt_leftovers as ArbtLeftovers;
use entity;

pub mod maker_btc_usd;


// TODO replace with ArbtIdCounter
pub fn extract_arbt_id(client_order_id: &Option<String>) -> Option<u64> {
    let client_order_id = client_order_id.as_ref().and_then(|id| id.split('_').next());
    client_order_id.and_then(|id| id.parse::<u64>().ok())
}


/// Find the closest value to an integer for a given vector of (volume, value) pairs
pub fn find_closest_to_int(vals: &Vec<(Decimal, Decimal)>) -> (Decimal, Decimal) {

    if vals.is_empty() {
        return (Decimal::ZERO, Decimal::ZERO);
    }

    let min_diff = |pair: (Decimal, Decimal)| -> Decimal {
        let floor_diff = (pair.1 - pair.1.floor()).abs();
        let ceil_diff = (pair.1 - pair.1.ceil()).abs();
        floor_diff.min(ceil_diff)
    };

    let mut closest = vals.first().copied().unwrap();
    for v in vals.iter() {

        let min = min_diff(*v);
        //debug!("volume: {}, value: {} min diff: {}", v.0, v.1, min);

        if min < min_diff(closest) {
            closest = *v;
        }
    }
    closest
}

#[async_trait]
pub trait Arbt<'a, T> where T: ExchangeCommunication {

    async fn new(hft_comm: &'a T, arbt_type: ArbtType, market_best_set: MarketBestSet) -> anyhow::Result<Self> where Self: Sized;
    fn id(&self) -> u64;
    fn market_best_set(&self) -> &MarketBestSet;
    async fn update_market_best_set(&mut self, market_best_set: MarketBestSet) -> anyhow::Result<()>;
    //fn update_place_order(&mut self, place_order: Transaction) -> anyhow::Result<()>;
    //async fn update_order_update(&mut self, order_update: OrderUpdate) -> anyhow::Result<()>;
    //fn place_order(&mut self, market: &ArbtMarket, side: &ArbtSide) -> Option<OrderRequest>;

    fn markets_orders_updates(&self) -> Vec<&ArbtOrderUpdate>;

    /* fn markets_orders_updates(&self) -> Vec<&ArbtOrderUpdate> {
        self.markets_orders_updates_mut().into_iter().map(|x| &*x).collect()
        //self.markets_orders_updates_mut().into_iter().map(|x| x).collect()
    } */
    fn status(&self) -> ArbtStatus;
    fn set_status(&mut self, status: ArbtStatus);
    fn is_done(&self) -> bool {
        self.status() == ArbtStatus::DONE
    }

    async fn init_placing(&mut self) -> anyhow::Result<OrderRequest>;

    async fn btc_tusd_order_updated(&mut self) -> anyhow::Result<()>;
    async fn btc_fdusd_order_updated(&mut self) -> anyhow::Result<()>;
    async fn tusd_usdt_order_updated(&mut self) -> anyhow::Result<()>;
    async fn fdusd_usdt_order_updated(&mut self) -> anyhow::Result<()>;

    async fn run_market_order_updated(&mut self, market_name: &str) -> anyhow::Result<()> {
        match market_name {
            "BTCTUSD" => self.btc_tusd_order_updated().await,
            "BTCFDUSD" => self.btc_fdusd_order_updated().await,
            "TUSDUSDT" => self.tusd_usdt_order_updated().await,
            "FDUSDUSDT" => self.fdusd_usdt_order_updated().await,
            _ => bail!("unknown market_name {:?}", market_name),
        }
    }

    fn get_update_by_name_mut(&mut self, market_name: &str) -> Option<&mut ArbtOrderUpdate>;

    fn set_place_order(&mut self, place_order: Transaction) -> anyhow::Result<&mut ArbtOrderUpdate> {
        let market_name = place_order.symbol.as_str();
        self.get_update_by_name_mut(market_name).ok_or(anyhow!("market_name not found {:?}", market_name))?.set_place_order(place_order)
    }

    fn set_order_update(&mut self, order_update: OrderUpdate) -> anyhow::Result<&mut ArbtOrderUpdate> {
        self.get_update_by_name_mut(&order_update.symbol).ok_or(anyhow!("market_name not found {:?}", order_update.symbol))?.set_order_update(Some(order_update))
    }

    fn set_order_update_by_market_name(&mut self, market_name: &str, order_update: OrderUpdate) -> anyhow::Result<&mut ArbtOrderUpdate> {
        self.get_update_by_name_mut(market_name).ok_or(anyhow!("market_name not found {:?}", market_name))?.set_order_update(Some(order_update))
    }

}

/// TUSD and FDUSD markets accept only min $5 values and $1 increments, so we need to round the values
/// to the closest value to an integer and then keep the rest somewhere until we have enough to add to next arbt
/// Also we need to keep track of the leftovers from partial fills
#[derive(Debug, Clone)]
pub struct ArbtLeftovers {
    coins: HashMap<ArbtCoin, Decimal>,
    locked: HashMap<u64, HashMap<ArbtCoin, Decimal>>,
    db: Arc<DatabaseConnection>
}

impl From<ArbtCoin> for entity::sea_orm_active_enums::ArbtCoin {
    fn from(coin: ArbtCoin) -> Self {
        match coin {
            ArbtCoin::BTC => Self::Btc,
            ArbtCoin::TUSD => Self::Tusd,
            ArbtCoin::FDUSD => Self::Fdusd,
            ArbtCoin::USDT => Self::Usdt,
        }
    }

}

impl ArbtLeftovers {
    pub fn new(db: Arc<DatabaseConnection>) -> Self {

        // WARN: for now reset to zeros in database each time we start it
        let coins: HashMap<ArbtCoin, Decimal> = vec![
            (ArbtCoin::BTC, Decimal::ZERO),
            (ArbtCoin::TUSD, Decimal::ZERO),
            (ArbtCoin::FDUSD, Decimal::ZERO),
            (ArbtCoin::USDT, Decimal::ZERO),
        ].into_iter().collect();

        let mut to_save = Vec::new();
        for (coin, value) in coins.iter() {
            let arbt_leftover = entity::arbt_leftovers::ActiveModel {
                coin: Set(coin.clone().into()),
                value: Set(value.clone()),
                ..Default::default()
            };
            to_save.push(arbt_leftover);
        }
        let db_clone = db.clone();
        tokio::spawn(async move {
            for arbt_leftover in to_save {
                arbt_leftover.insert(&*db_clone).await.map_err(|e| {
                    error!("arbt_leftover::ActiveModel insert error: {:?}", e);
                    e
                })?;
            }
            anyhow::Ok(())
        });
        Self {
            coins,
            locked: HashMap::new(),
            db
        }
    }

    /// Try to keep leftovers as small as possible in floats. Returns new quantity and leftovers
    pub fn get_rounded_qty_with_leftovers(&self, coin: ArbtCoin, quantity: Decimal) -> (Decimal, Decimal) {
        use ArbtCoin::*;

        let leftovers = *self.coins.get(&coin).unwrap_or(&Decimal::ZERO);
        match coin {
            BTC => (quantity + leftovers, Decimal::ZERO),
            TUSD | USDT | FDUSD => {
                //TODO take dp rounding from market info
                let before_qty_rounded = quantity.round_dp_with_strategy(0, rust_decimal::RoundingStrategy::MidpointAwayFromZero);
                let after_qty_rounded = (quantity + leftovers).round_dp_with_strategy(0, rust_decimal::RoundingStrategy::MidpointAwayFromZero);

                let before_leftovers = quantity - before_qty_rounded + leftovers;
                let after_leftovers = quantity + leftovers - after_qty_rounded;

                if before_leftovers.abs() < after_leftovers.abs() {
                    (before_qty_rounded, before_leftovers)
                } else {
                    (after_qty_rounded, after_leftovers)
                }
            }
        }
    }

    pub fn add(&mut self, coin: ArbtCoin, value: Decimal, arbt_id: u64) -> Decimal {

        let entry = self.coins.entry(coin).or_insert(Decimal::ZERO);
        *entry += value;

        let db = self.db.clone();
        let coin_match: entity::sea_orm_active_enums::ArbtCoin = coin.into();
        tokio::spawn(async move {

            let found = entity::arbt_leftovers::Entity::find().filter(
                entity::arbt_leftovers::Column::Coin.eq(coin_match.clone())
            ).one(&*db).await.map_err(|e| {
                error!("arbt_leftover::Entity find error: {:?}", e);
                e
            })?;

            if let Some(found) = found {
                //TODO how to do update with one query?
                let mut found: entity::arbt_leftovers::ActiveModel = found.into();
                let current: Decimal = found.value.unwrap();
                let total = current + value;
                found.value = Set(total);
                found.update(&*db).await.map_err(|e| {
                    error!("arbt_leftover::Entity update error: {:?}", e);
                    e
                })?;

                let log = entity::arbt_leftovers_log::ActiveModel {
                    arbt_id: Set(arbt_id as i32),
                    coin: Set(coin_match),
                    added: Set(Some(value)),
                    total: Set(Some(total)),
                    created_at: Set(Local::now().naive_local()),
                    ..Default::default()
                };
                log.insert(&*db).await.map_err(|e| {
                    error!("arbt_leftovers_log::ActiveModel insert error: {:?}", e);
                    e
                })?;
            }

            anyhow::Ok(())
        });

        *entry
    }

    pub fn get(&self, coin: ArbtCoin) -> Decimal {
        let entry = self.coins.get(&coin).unwrap_or(&Decimal::ZERO);
        *entry
    }
    /// Get only the integer part of the leftovers above $1 that are not locked
    pub fn get_int_leftovers(&self, coin: ArbtCoin) -> Decimal {
        let entry = self.get(coin);
        match coin {
            ArbtCoin::BTC => entry,
            _ => {
                if entry < Decimal::ZERO {
                    entry.ceil()
                } else {
                    entry.floor()
                }
            }
        }
    }

    /// Calc new min leftovers, locks it and returns new rounded quantity with leftovers (locking means pending order)
    pub fn get_and_lock(&mut self, coin: ArbtCoin, quantity: Decimal, arbt_id: u64) -> Decimal {

        let leftovers = self.get(coin);
        let (rounded_quantity, new_leftovers) = self.get_rounded_qty_with_leftovers(coin, quantity);
        // get and lock can be done only once per arbt 
        let entry = self.coins.entry(coin).or_insert(Decimal::ZERO);
        *entry = new_leftovers;

        let leftovers_diff = leftovers - new_leftovers;
        debug!("get_and_lock coin: {:?} quantity: {} rounded_quantity: {} leftovers: {} new_leftovers: {} leftovers_diff: {}", coin, quantity, rounded_quantity, leftovers, new_leftovers, leftovers_diff);

        self.locked.entry(arbt_id).or_insert(HashMap::new()).entry(coin).and_modify(|e| *e += leftovers_diff).or_insert(leftovers_diff);

        let db = self.db.clone();
        let coin_match: entity::sea_orm_active_enums::ArbtCoin = coin.into();
        tokio::spawn(async move {

            let found = entity::arbt_leftovers::Entity::find().filter(
                entity::arbt_leftovers::Column::Coin.eq(coin_match.clone())
            ).one(&*db).await.map_err(|e| {
                error!("arbt_leftover::Entity find error: {:?}", e);
                e
            })?;

            if let Some(found) = found {
                let mut found: entity::arbt_leftovers::ActiveModel = found.into();
                found.value = Set(new_leftovers);
                found.update(&*db).await.map_err(|e| {
                    error!("arbt_leftover::Entity update error: {:?}", e);
                    e
                })?;
            }


            let log = entity::arbt_leftovers_log::ActiveModel {
                arbt_id: Set(arbt_id as i32),
                coin: Set(coin_match),
                added: Set(Some(leftovers_diff)),
                locked: Set(Some(leftovers_diff)),
                total: Set(Some(new_leftovers)),
                created_at: Set(Local::now().naive_local()),
                ..Default::default()
            };
            log.insert(&*db).await.map_err(|e| {
                error!("arbt_leftovers_log::ActiveModel insert error: {:?}", e);
                e
            })?;

            anyhow::Ok(())
        });

        rounded_quantity
    }

    /// Get current locked leftovers for arbt_id
    pub fn get_locked(&self, coin: ArbtCoin, arbt_id: u64) -> Decimal {
        self.locked.get(&arbt_id).and_then(|l| l.get(&coin)).copied().unwrap_or(Decimal::ZERO)
    }

    /// Log info about filled leftovers and remove from locked
    pub fn filled(&mut self, coin: ArbtCoin, filled: Decimal, arbt_id: u64) -> Decimal {
        //self.locked.get(&arbt_id).and_then(|l| l.get(&coin)).copied().unwrap_or(Decimal::ZERO)
        let entry = self.locked.entry(arbt_id).or_insert(HashMap::new()).entry(coin).and_modify(|e| *e -= filled).or_insert(Decimal::ZERO);

        let db = self.db.clone();
        tokio::spawn(async move {

            let log = entity::arbt_leftovers_log::ActiveModel {
                arbt_id: Set(arbt_id as i32),
                coin: Set(coin.into()),
                filled: Set(Some(filled)),
                created_at: Set(Local::now().naive_local()),
                ..Default::default()
            };
            log.insert(&*db).await.map_err(|e| {
                error!("arbt_leftovers_log::ActiveModel insert error: {:?}", e);
                e
            })?;

            anyhow::Ok(())
        });

        *entry
    }

    /// Put leftovers back to added (order failed or something) and returns new leftovers
    pub fn failed(&mut self, coin: ArbtCoin, failed: Decimal, arbt_id: u64) -> Decimal {
        let entry = self.coins.entry(coin).or_insert(Decimal::ZERO);
        *entry += failed;

        self.locked.entry(arbt_id).or_insert(HashMap::new()).entry(coin).and_modify(|e| *e -= failed).or_insert(Decimal::ZERO);

        let db = self.db.clone();
        let coin_match: entity::sea_orm_active_enums::ArbtCoin = coin.into();
            tokio::spawn(async move {
            let found = entity::arbt_leftovers::Entity::find().filter(
                entity::arbt_leftovers::Column::Coin.eq(coin_match.clone())
            ).one(&*db).await.map_err(|e| {
                error!("arbt_leftover::Entity find error: {:?}", e);
                e
            })?;

            if let Some(found) = found {
                let mut found: entity::arbt_leftovers::ActiveModel = found.into();
                let current: Decimal = found.value.unwrap();
                let total = current + failed;
                found.value = Set(total);
                found.update(&*db).await.map_err(|e| {
                    error!("arbt_leftover::Entity update error: {:?}", e);
                    e
                })?;

                let log = entity::arbt_leftovers_log::ActiveModel {
                    arbt_id: Set(arbt_id as i32),
                    coin: Set(coin_match),
                    added: Set(Some(failed)),
                    total: Set(Some(total)),
                    created_at: Set(Local::now().naive_local()),
                    ..Default::default()
                };
                log.insert(&*db).await.map_err(|e| {
                   error!("arbt_leftovers_log::ActiveModel insert error: {:?}", e);
                   e
                })?;
            }
            anyhow::Ok(())
        });

        *entry
    }

}


#[cfg(test)]

mod tests {


    use super::*;
    use rust_decimal_macros::dec;
    use std::sync::Arc;
    use sea_orm::{Schema, DbBackend, ConnectionTrait, Database};

    fn init_logger() {
        let _ = env_logger::builder()
            //.format_module_path(true)
            //.default_format()
            // Ensure events are captured by `cargo test`
            //.is_test(true)
            // Ignore errors initializing the logger if tests race to configure it
            .try_init();
    }

    async fn init_leftovers() -> anyhow::Result<ArbtLeftovers> {
        let db = Database::connect("sqlite::memory:").await?;
        let schema = Schema::new(DbBackend::Sqlite);
        //let stmt = schema.create_table_from_entity(ArbtEntity);
        //db.execute(db.get_database_backend().build(&stmt)).await?;

        let stmt = schema.create_table_from_entity(entity::arbt_leftovers::Entity);
        db.execute(db.get_database_backend().build(&stmt)).await?;

        let stmt = schema.create_table_from_entity(entity::arbt_leftovers_log::Entity);
        db.execute(db.get_database_backend().build(&stmt)).await?;

        let db = Arc::new(db);
        Ok(ArbtLeftovers::new(db.clone()))
    }

    #[tokio::test]
    async fn test_arbt_leftovers_add_and_get() -> anyhow::Result<()>{

        let mut leftovers = init_leftovers().await?;

        //let mut log = ArbtLeftoversLogModel::find().all(&*db).await.unwrap();
        //assert_eq!(log.len(), 0);

        assert_eq!(leftovers.get(ArbtCoin::BTC), dec!(0));
        assert_eq!(leftovers.get(ArbtCoin::TUSD), dec!(0));
        assert_eq!(leftovers.get(ArbtCoin::FDUSD), dec!(0));
        assert_eq!(leftovers.get(ArbtCoin::USDT), dec!(0));

        leftovers.add(ArbtCoin::BTC, dec!(1), 1);
        assert_eq!(leftovers.get(ArbtCoin::BTC), dec!(1));
        assert_eq!(leftovers.get(ArbtCoin::TUSD), dec!(0));
        assert_eq!(leftovers.get(ArbtCoin::FDUSD), dec!(0));
        assert_eq!(leftovers.get(ArbtCoin::USDT), dec!(0));

        leftovers.add(ArbtCoin::TUSD, dec!(0.0201), 1);
        assert_eq!(leftovers.get(ArbtCoin::BTC), dec!(1));
        assert_eq!(leftovers.get(ArbtCoin::TUSD), dec!(0.0201));
        assert_eq!(leftovers.get(ArbtCoin::FDUSD), dec!(0));
        assert_eq!(leftovers.get(ArbtCoin::USDT), dec!(0));

        leftovers.add(ArbtCoin::FDUSD, dec!(0.2), 2);
        assert_eq!(leftovers.get(ArbtCoin::BTC), dec!(1));
        assert_eq!(leftovers.get(ArbtCoin::TUSD), dec!(0.0201));
        assert_eq!(leftovers.get(ArbtCoin::FDUSD), dec!(0.2));
        assert_eq!(leftovers.get(ArbtCoin::USDT), dec!(0));


        leftovers.add(ArbtCoin::USDT, dec!(1.3), 2);
        assert_eq!(leftovers.get(ArbtCoin::BTC), dec!(1));
        assert_eq!(leftovers.get(ArbtCoin::TUSD), dec!(0.0201));
        assert_eq!(leftovers.get(ArbtCoin::FDUSD), dec!(0.2));
        assert_eq!(leftovers.get(ArbtCoin::USDT), dec!(1.3));

        leftovers.add(ArbtCoin::USDT, dec!(5), 2);
        assert_eq!(leftovers.get(ArbtCoin::BTC), dec!(1));
        assert_eq!(leftovers.get(ArbtCoin::TUSD), dec!(0.0201));
        assert_eq!(leftovers.get(ArbtCoin::FDUSD), dec!(0.2));
        assert_eq!(leftovers.get(ArbtCoin::USDT), dec!(6.3));

        assert_eq!(leftovers.get_int_leftovers(ArbtCoin::USDT), dec!(6.0));
        leftovers.add(ArbtCoin::USDT, dec!(0.6), 2);
        assert_eq!(leftovers.get_int_leftovers(ArbtCoin::USDT), dec!(6.0));

        // TODO test db

        Ok(())
    }


    #[tokio::test]
    async fn test_arbt_leftovers_get_and_lock() -> anyhow::Result<()> {
            
        let mut leftovers = init_leftovers().await?;

        leftovers.add(ArbtCoin::BTC, dec!(1), 1);
        leftovers.add(ArbtCoin::TUSD, dec!(0.0201), 1);
        leftovers.add(ArbtCoin::FDUSD, dec!(0.2), 2);

        leftovers.add(ArbtCoin::USDT, dec!(10), 1);
        leftovers.add(ArbtCoin::USDT, dec!(1.3), 2);
        leftovers.add(ArbtCoin::USDT, dec!(5), 2);
        leftovers.add(ArbtCoin::USDT, dec!(0.6), 2);

        assert_eq!(leftovers.get(ArbtCoin::BTC), dec!(1));
        assert_eq!(leftovers.get(ArbtCoin::TUSD), dec!(0.0201));
        assert_eq!(leftovers.get(ArbtCoin::FDUSD), dec!(0.2));
        assert_eq!(leftovers.get(ArbtCoin::USDT), dec!(16.9));

        assert_eq!(leftovers.get_int_leftovers(ArbtCoin::USDT), dec!(16.0));
        assert_eq!(leftovers.get_and_lock(ArbtCoin::USDT, dec!(0.0), 2), dec!(17.0));
        assert_eq!(leftovers.get(ArbtCoin::USDT), dec!(-0.1));
        assert_eq!(leftovers.get_locked(ArbtCoin::USDT, 2), dec!(17));

        assert_eq!(leftovers.get_int_leftovers(ArbtCoin::USDT), dec!(0.0));
        assert_eq!(leftovers.get_and_lock(ArbtCoin::USDT, dec!(0.0), 2), dec!(0.0));
        assert_eq!(leftovers.get(ArbtCoin::USDT), dec!(-0.1));
        assert_eq!(leftovers.get_locked(ArbtCoin::USDT, 2), dec!(17.0));

        leftovers.add(ArbtCoin::USDT, dec!(7.4), 3);
        assert_eq!(leftovers.get_int_leftovers(ArbtCoin::USDT), dec!(7.0));
        assert_eq!(leftovers.get_and_lock(ArbtCoin::USDT, dec!(5.1), 2), dec!(12));
        assert_eq!(leftovers.get(ArbtCoin::USDT), dec!(0.4));
        assert_eq!(leftovers.get_locked(ArbtCoin::USDT, 2), dec!(23.9));
        assert_eq!(leftovers.get_int_leftovers(ArbtCoin::USDT), dec!(0.0));

        // TODO test db

        Ok(())
    }

    #[tokio::test]
    async fn test_arbt_leftovers_failed() -> anyhow::Result<()> {
                
        let mut leftovers = init_leftovers().await?;

        leftovers.add(ArbtCoin::BTC, dec!(1), 1);
        leftovers.add(ArbtCoin::TUSD, dec!(0.0201), 1);
        leftovers.add(ArbtCoin::FDUSD, dec!(0.2), 2);

        leftovers.add(ArbtCoin::USDT, dec!(10), 1);
        leftovers.add(ArbtCoin::USDT, dec!(1.3), 2);
        leftovers.add(ArbtCoin::USDT, dec!(5), 2);
        leftovers.add(ArbtCoin::USDT, dec!(0.6), 2);

        assert_eq!(leftovers.get(ArbtCoin::BTC), dec!(1));
        assert_eq!(leftovers.get(ArbtCoin::TUSD), dec!(0.0201));
        assert_eq!(leftovers.get(ArbtCoin::FDUSD), dec!(0.2));
        assert_eq!(leftovers.get(ArbtCoin::USDT), dec!(16.9));

        assert_eq!(leftovers.get_int_leftovers(ArbtCoin::USDT), dec!(16.0));
        assert_eq!(leftovers.get_and_lock(ArbtCoin::USDT, dec!(3.0), 2), dec!(20.0));
        assert_eq!(leftovers.get(ArbtCoin::USDT), dec!(-0.1));
        assert_eq!(leftovers.get_locked(ArbtCoin::USDT, 2), dec!(17));

        assert_eq!(leftovers.get_int_leftovers(ArbtCoin::USDT), dec!(0.0));
        assert_eq!(leftovers.get_and_lock(ArbtCoin::USDT, dec!(0.0), 2), dec!(0.0));
        assert_eq!(leftovers.get(ArbtCoin::USDT), dec!(-0.1));
        assert_eq!(leftovers.get_locked(ArbtCoin::USDT, 2), dec!(17.0));

        assert_eq!(leftovers.failed(ArbtCoin::USDT, dec!(4), 2), dec!(3.9));
        assert_eq!(leftovers.get_locked(ArbtCoin::USDT, 2), dec!(13.0));
        assert_eq!(leftovers.get(ArbtCoin::USDT), dec!(3.9));

        leftovers.add(ArbtCoin::USDT, dec!(7.4), 3);
        assert_eq!(leftovers.get(ArbtCoin::USDT), dec!(11.3));
        assert_eq!(leftovers.get_int_leftovers(ArbtCoin::USDT), dec!(11.0));
        assert_eq!(leftovers.get_and_lock(ArbtCoin::USDT, dec!(3.6), 2), dec!(15.0));
        assert_eq!(leftovers.get(ArbtCoin::USDT), dec!(-0.1));
        assert_eq!(leftovers.get_locked(ArbtCoin::USDT, 2), dec!(24.4));
        assert_eq!(leftovers.get_int_leftovers(ArbtCoin::USDT), dec!(0.0));

        Ok(())

    }

    #[tokio::test]
    async fn test_get_rounded_qty_with_leftovers() -> anyhow::Result<()> {
        init_logger();

        let mut leftovers = init_leftovers().await?;

        assert_eq!(leftovers.get_rounded_qty_with_leftovers(ArbtCoin::BTC, dec!(1.123456789)), (dec!(1.123456789), dec!(0.0)));
        assert_eq!(leftovers.get_rounded_qty_with_leftovers(ArbtCoin::BTC, dec!(1.455)), (dec!(1.455), dec!(0.0)));
        assert_eq!(leftovers.get_rounded_qty_with_leftovers(ArbtCoin::BTC, dec!(1.955)), (dec!(1.955), dec!(0.0)));


        assert_eq!(leftovers.get_rounded_qty_with_leftovers(ArbtCoin::TUSD, dec!(1.77)), (dec!(2.0), dec!(-0.23)));
        assert_eq!(leftovers.get_rounded_qty_with_leftovers(ArbtCoin::TUSD, dec!(2.12)), (dec!(2.0), dec!(0.12)));

        assert_eq!(leftovers.get_rounded_qty_with_leftovers(ArbtCoin::USDT, dec!(1.99)), (dec!(2.0), dec!(-0.01)));
        assert_eq!(leftovers.get_rounded_qty_with_leftovers(ArbtCoin::FDUSD, dec!(1.66)), (dec!(2.0), dec!(-0.34)));

        assert_eq!(leftovers.add(ArbtCoin::BTC, dec!(0.00001), 1), dec!(0.00001));
        assert_eq!(leftovers.get_rounded_qty_with_leftovers(ArbtCoin::BTC, dec!(1.123456789)), (dec!(1.123466789), dec!(0.0)));

        leftovers.add(ArbtCoin::TUSD, dec!(0.0201), 1);
        assert_eq!(leftovers.get_rounded_qty_with_leftovers(ArbtCoin::TUSD, dec!(1.123456789)), (dec!(1.0), dec!(0.143556789)));

        leftovers.add(ArbtCoin::FDUSD, dec!(0.2), 2);
        assert_eq!(leftovers.get_rounded_qty_with_leftovers(ArbtCoin::FDUSD, dec!(1.123456789)), (dec!(1.0), dec!(0.323456789)));
        assert_eq!(leftovers.add(ArbtCoin::FDUSD, dec!(0.5), 2), dec!(0.7));

        assert_eq!(leftovers.get_rounded_qty_with_leftovers(ArbtCoin::FDUSD, dec!(7.1)), (dec!(8), dec!(-0.2)));
        assert_eq!(leftovers.add(ArbtCoin::FDUSD, dec!(-0.2) - dec!(0.7), 2), dec!(-0.2));
        assert_eq!(leftovers.get(ArbtCoin::FDUSD), dec!(-0.2));

        assert_eq!(leftovers.add(ArbtCoin::USDT, dec!(0.01), 1), dec!(0.01));
        leftovers.add(ArbtCoin::USDT, dec!(0.15), 2);
        leftovers.add(ArbtCoin::USDT, dec!(0.36), 2);
        assert_eq!(leftovers.add(ArbtCoin::USDT, dec!(-0.091), 2), dec!(0.429));
        assert_eq!(leftovers.get(ArbtCoin::USDT), dec!(0.429));
        assert_eq!(leftovers.get_rounded_qty_with_leftovers(ArbtCoin::USDT, dec!(7.145)), (dec!(8.0), dec!(-0.426)));
        assert_eq!(leftovers.get_and_lock(ArbtCoin::USDT, dec!(7.145), 4444), dec!(8.0));
        assert_eq!(leftovers.get(ArbtCoin::USDT), dec!(-0.426));
        assert_eq!(leftovers.get_locked(ArbtCoin::USDT, 4444), dec!(0.429) - dec!(-0.426));


        assert_eq!(leftovers.add(ArbtCoin::USDT, dec!(10.426), 2), dec!(10.0));
        assert_eq!(leftovers.get(ArbtCoin::USDT), dec!(10));
        assert_eq!(leftovers.get_and_lock(ArbtCoin::USDT, dec!(5.1), 333), dec!(15));
        assert_eq!(leftovers.get(ArbtCoin::USDT), dec!(0.1));
        assert_eq!(leftovers.get_locked(ArbtCoin::USDT, 333), dec!(9.9));


        Ok(())

    }
    



}