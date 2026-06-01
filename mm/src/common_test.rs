use std::{collections::BTreeMap, sync::{Arc, RwLock}, time::SystemTime};
use binance::{account::OrderRequest, rest_model::{AccountInformation, AccountType, Balance, ExecutionType, OrderSide, OrderStatus, OrderType, TimeInForce, Transaction}, ws_model::OrderUpdate};
use chrono::Utc;
use num::{FromPrimitive, ToPrimitive};
use rand::random;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use sea_orm::{DatabaseConnection, Database};
use colored::*;
use std::io::Write;

use crate::{model::{BestBook, ExchangeCommunication, ExchangeDatabase, ExchangeName, ExchangeStreams, ExtendBalance, FlowSource, LimitOrderBook, MmCommand, MmOrder, MmOrderCancel, MmOrderModify, MmTrade, OrderId, StrategySide, StrategyTrade}, strategy::{StrategyCalc, simple::StrategyData}};
use crate::model::StrategyComm;

pub fn init_logger() {
    let _ = env_logger::builder()
        .is_test(true)
        .filter_level(log::LevelFilter::Debug)
        .format(|buf, record| {
            let level = match record.level() {
                log::Level::Error => "ERROR".red(),
                log::Level::Warn => "WARN".yellow(),
                log::Level::Info => "INFO".green(),
                log::Level::Debug => "DEBUG".blue(),
                log::Level::Trace => "TRACE".purple(),
            };
            writeln!(
                buf,
                "{} [{}:{}] - {} - {}",
                chrono::Local::now().format("%Y-%m-%dT%H:%M:%S"),
                record.file().unwrap_or("unknown"),
                record.line().unwrap_or(0),
                level,
                record.args()
            )
        })
        .try_init();
}


#[derive(Debug, Clone)]
pub struct FakeHftCommunication {
    balances: Arc<RwLock<dyn ExtendBalance>>,
    order_requests: Arc<RwLock<Vec<MmOrder>>>,
    order_cancellations: Arc<RwLock<Vec<MmOrderCancel>>>,
    // TODO should be MmOrderCancelReplace
    cancel_replace_requests: Arc<RwLock<Vec<MmOrderModify>>>,
    db: Arc<DatabaseConnection>,
    is_cancel_replace_atomic: bool,
}

pub type FakeBncStepSettings = StrategyComm;
pub type FakeStrategyData = StrategyData;

impl FakeHftCommunication {
    pub async fn new() -> anyhow::Result<Self> {
        let db = Database::connect("sqlite::memory:").await?;

        /*
        let schema = Schema::new(DbBackend::Sqlite);
        let stmt = schema.create_table_from_entity(ArbtEntity);
        db.execute(db.get_database_backend().build(&stmt)).await?;

        let stmt = schema.create_table_from_entity(entity::arbt_leftovers::Entity);
        db.execute(db.get_database_backend().build(&stmt)).await?;

        let stmt = schema.create_table_from_entity(entity::arbt_leftovers_log::Entity);
        db.execute(db.get_database_backend().build(&stmt)).await?;
        */

        let db = Arc::new(db);

        Ok(FakeHftCommunication {
            balances: Arc::new(RwLock::new(account_information())),
            order_requests: Arc::new(RwLock::new(Vec::new())),
            order_cancellations: Arc::new(RwLock::new(Vec::new())),
            cancel_replace_requests: Arc::new(RwLock::new(Vec::new())),
            db,
            is_cancel_replace_atomic: true,
        })
    }

    pub fn balances(&self) -> Arc<RwLock<dyn ExtendBalance>> {
        self.balances.clone()
    }

}

#[allow(unused)]
impl ExchangeDatabase for FakeHftCommunication {
    fn db(&self) -> Arc<DatabaseConnection> {
        self.db.clone()
    }
}

#[allow(unused)]
impl ExchangeCommunication for FakeHftCommunication {
    fn send_order_request(&self, mut order_request: MmOrder) ->Option<MmOrder> {
        self.order_requests.write().unwrap().push(order_request.clone());
        Some(order_request)
    }
    fn cancel_order(&self, order_cancellation: MmOrderCancel) -> bool {
        self.order_cancellations.write().unwrap().push(order_cancellation);
        true
    }

    fn cancel_replace_order(&self, order_modify: MmOrderModify) {
        self.cancel_replace_requests.write().unwrap().push(order_modify);
    }
    fn is_cancel_replace_atomic(&self) -> bool {
        self.is_cancel_replace_atomic
    }
    fn order_requests(&self) -> Arc<RwLock<Vec<MmOrder>>> {
        self.order_requests.clone()
    }

    fn order_cancellations(&self) -> Arc<RwLock<Vec<MmOrderCancel>>> {
        self.order_cancellations.clone()
    }

    fn cancel_replace_requests(&self) -> Arc<RwLock<Vec<MmOrderModify>>> {
        self.cancel_replace_requests.clone()
    }
    
    fn request_account_balance_update(&self) -> Vec<crate::model::Balance> {
        todo!()
    }
    
    fn get_best_book(&self, market: &crate::model::StrategyMarket) -> tokio::task::JoinHandle<anyhow::Result<BestBook>> {
        todo!()
    }
    fn set_is_cancel_replace_atomic(&mut self, is_atomic: bool) {
        self.is_cancel_replace_atomic = is_atomic;
    }
}


#[allow(dead_code)]
pub struct FakeExchangeStreams {
    shutdown: tokio::sync::watch::Receiver<bool>,
    sender: tokio::sync::mpsc::Sender<MmCommand>,

}
#[allow(unused)]
impl ExchangeStreams for FakeExchangeStreams {
    fn new(shutdown: tokio::sync::watch::Receiver<bool>, sender: tokio::sync::mpsc::Sender<MmCommand>) -> Self where Self: Sized {
        Self { shutdown, sender }
    }
    
    fn start_user_stream(&self) -> tokio::task::JoinHandle<()> {
        todo!("Implement user stream for fake exchange")
    }
    
    fn subscribe_to_spots(&self, market: &[crate::model::StrategyMarket], include_trade_stream: bool, include_book_depth: bool) -> tokio::task::JoinHandle<anyhow::Result<()>> {
        todo!("Implement subscribe_to_spots for fake exchange")
    }
    
    fn subscribe_to_perpetuals(&self, market: &[crate::model::StrategyMarket], include_trade_stream: bool, include_book_depth: bool) -> tokio::task::JoinHandle<anyhow::Result<()>> {
        todo!("Implement subscribe_to_perpetuals for fake exchange")
    }
}

pub fn update_order_update_with_order_request(order_update: &mut OrderUpdate, order_request: &OrderRequest) {
    order_update.client_order_id = order_request.new_client_order_id.clone();
    order_update.symbol = order_request.symbol.clone();
    order_update.side = order_request.side;
    order_update.order_type = order_request.order_type.clone();
    //order_update.time_in_force = order_request.time_in_force.clone();
    order_update.price = order_request.price.unwrap_or_default();
    order_update.qty = order_request.quantity.unwrap_or_default();
    order_update.cumulative_filled_qty = order_request.quantity.unwrap_or_default();
    order_update.event_time = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).unwrap().as_millis() as u64;
}

/// Update an OrderUpdate with fields from an MmOrder (e.g. when order_requests() returns MmOrder)
pub fn update_order_update_with_mm_order(order_update: &mut OrderUpdate, source: &MmOrder) {
    order_update.client_order_id = source.client_order_id.clone();
    order_update.symbol = source.market_name.clone();
    order_update.side = source.side.into();
    order_update.order_type = source.order_type.into();
    order_update.price = source.price.to_f64().unwrap_or_default();
    order_update.qty = source.size.to_f64().unwrap_or_default();
    order_update.cumulative_filled_qty = source.size.to_f64().unwrap_or_default();
    order_update.event_time = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).unwrap().as_millis() as u64;
}


pub fn account_information() -> AccountInformation {
    AccountInformation {
        maker_commission: 0.0,
        taker_commission: 0.0,
        buyer_commission: 0.0,
        seller_commission: 0.0,
        can_trade: true,
        can_withdraw: true,
        can_deposit: true,
        update_time: 0,
        account_type: AccountType::Spot,
        permissions: vec![],
        balances: vec![
            Balance {
                asset: "BTC".to_string(),
                free: 0.1, // 5.1, -- too big number kills tests (out of memory because of optimal_decision size) with a bitcoin price over 100k
                locked: 0.0,
            },
            Balance {
                asset: "SOL".to_string(),
                free: 5.0, // 5.1, -- too big number kills tests (out of memory because of optimal_decision size) with a bitcoin price over 100k
                locked: 0.0,
            },
            Balance {
                asset: "TUSD".to_string(),
                free: 100.0,
                locked: 0.0,
            },
            Balance {
                asset: "FDUSD".to_string(),
                free: 100.0,
                locked: 0.0,
            },
            Balance {
                asset: "USDT".to_string(),
                free: 100.0,
                locked: 0.0,
            },
            Balance {
                asset: "USDC".to_string(),
                free: 100.0,
                locked: 0.0,
            },
            Balance {
                asset: "BNB".to_string(),
                free: 100.0,
                locked: 0.0,
            },
        ],
    }
}


pub fn order_request_new_ask(market_name: &str) -> OrderRequest {
    OrderRequest {
        new_client_order_id: None,
        symbol: market_name.to_string(),
        quantity: Some(10.0),
        price: Some(37459.58),
        order_type: OrderType::LimitMaker,
        side: OrderSide::Sell,
        time_in_force: None, //Some(TimeInForce::GTC),

        ..OrderRequest::default()
    }
}

pub fn order_update_canceled_ask_raw(market: &str) -> OrderUpdate {
    OrderUpdate {
        event_time: 1736534300289,
        symbol: market.to_string(),
        client_order_id: Some("eK77liC5JrQBAuLci3PNNm".to_string()),
        side: OrderSide::Sell,
        order_type: OrderType::LimitMaker,
        time_in_force: TimeInForce::GTC,
        qty: 0.00031,
        price: 94810.09,
        stop_price: 0.0,
        iceberg_qty: 0.0,
        order_list_id: -1,
        origin_client_id: Some("5930YRvlMiCt9vz37A1lyg".to_string()),
        execution_type: ExecutionType::Canceled,
        current_order_status: OrderStatus::Canceled,
        order_reject_reason: "NONE".to_string(),
        order_id: 12220145719,
        qty_last_executed: 0.0,
        cumulative_filled_qty: 0.0,
        last_executed_price: 0.0,
        commission: 0.0,
        commission_asset: None,
        trade_order_time: 1736534300289,
        trade_id: -1,
        i_ignore: 0,
        is_order_on_the_book: false,
        is_buyer_maker: false,
        m_ignore: false,
        order_creation_time: 1736534290144,
        cumulative_quote_asset_transacted_qty: 0.0,
        last_quote_asset_transacted_qty: 0.0,
        quote_order_qty: 0.0,
    }
}

pub fn order_update_canceled_ask(market: &str) -> MmOrder {
    order_update_canceled_ask_raw(market).into()
}

pub fn order_update_rejected_ask_raw() -> OrderUpdate {
    OrderUpdate {
        event_time: 1700514573997,
        symbol: "BTCTUSD".to_string(),
        client_order_id: Some("12351840553550014535_2".to_string()),
        side: OrderSide::Sell,
        order_type: OrderType::LimitMaker,
        time_in_force: TimeInForce::GTC,
        qty: 0.00015,
        price: 37459.58,
        stop_price: 0.0,
        iceberg_qty: 0.0,
        order_list_id: -1,
        origin_client_id: Some("".to_string()),
        execution_type: ExecutionType::Rejected,
        current_order_status: OrderStatus::Rejected,
        order_reject_reason: "WOULD_MATCH_IMMEDIATELY".to_string(),
        order_id: -1,
        qty_last_executed: 0.0,
        cumulative_filled_qty: 0.0,
        last_executed_price: 0.0,
        commission: 0.0,
        commission_asset: None,
        trade_order_time: 1700514573997,
        trade_id: -1,
        i_ignore: 0,
        is_order_on_the_book: false,
        is_buyer_maker: false,
        m_ignore: false,
        order_creation_time: -1,
        cumulative_quote_asset_transacted_qty: 0.0,
        last_quote_asset_transacted_qty: 0.0,
        quote_order_qty: 0.0,
    }
}

pub fn order_update_rejected_ask() -> MmOrder {
    order_update_rejected_ask_raw().into()
}

pub fn order_update_partially_filled_ask_raw() -> OrderUpdate {
    OrderUpdate {
        event_time: 1700582095008,
        symbol: "BTCTUSD".to_string(),
        client_order_id: Some("9589518999275409253_2".to_string()),
        side: OrderSide::Sell,
        order_type: OrderType::LimitMaker,
        time_in_force: TimeInForce::GTC,
        qty: 0.00025,
        price: 37080.01,
        stop_price: 0.0,
        iceberg_qty: 0.0,
        order_list_id: -1,
        origin_client_id: Some("".to_string()),
        execution_type: ExecutionType::Trade,
        current_order_status: OrderStatus::PartiallyFilled,
        order_reject_reason: "NONE".to_string(),
        order_id: 3263328247,
        qty_last_executed: 0.0002,
        cumulative_filled_qty: 0.0002,
        last_executed_price: 37080.01,
        commission: 0.0,
        commission_asset: Some("BNB".to_string()),
        trade_order_time: 1700582095006,
        trade_id: 378204645,
        i_ignore: 0,
        is_order_on_the_book: false,
        is_buyer_maker: true,
        m_ignore: false,
        order_creation_time: 1700582094994,
        cumulative_quote_asset_transacted_qty: 7.416002,
        last_quote_asset_transacted_qty: 7.416002,
        quote_order_qty: 0.0,
    }
}

pub fn order_update_partially_filled_ask() -> MmOrder {
    order_update_partially_filled_ask_raw().into()
}

pub fn order_update_new_ask_raw() -> OrderUpdate {
    OrderUpdate {
        event_time: 1700582095000,
        symbol: "BTCTUSD".to_string(),
        client_order_id: Some("9589518999275409253_2".to_string()),
        side: OrderSide::Sell,
        order_type: OrderType::LimitMaker,
        time_in_force: TimeInForce::GTC,
        qty: 0.00025,
        price: 37080.01,
        stop_price: 0.0,
        iceberg_qty: 0.0,
        order_list_id: -1,
        origin_client_id: Some("".to_string()),
        execution_type: ExecutionType::New,
        current_order_status: OrderStatus::New,
        order_reject_reason: "NONE".to_string(),
        order_id: random(),
        qty_last_executed: 0.0,
        cumulative_filled_qty: 0.0,
        last_executed_price: 0.0,
        commission: 0.0,
        commission_asset: None,
        trade_order_time: 1700582094994,
        trade_id: -1,
        i_ignore: 0,
        is_order_on_the_book: true,
        is_buyer_maker: false,
        m_ignore: false,
        order_creation_time: 1700582094994,
        cumulative_quote_asset_transacted_qty: 0.0,
        last_quote_asset_transacted_qty: 0.0,
        quote_order_qty: 0.0,
    }
}

pub fn order_update_new_ask() -> MmOrder {
    order_update_new_ask_raw().into()
}

pub fn order_update_filled_ask_raw() -> OrderUpdate {
    OrderUpdate {
        event_time: 1700582128436,
        symbol: "BTCTUSD".to_string(),
        client_order_id: Some("14976568222375358655_1".to_string()),
        side: OrderSide::Sell,
        order_type: OrderType::LimitMaker,
        time_in_force: TimeInForce::GTC,
        qty: 0.00027,
        price: 37090.34,
        stop_price: 0.0,
        iceberg_qty: 0.0,
        order_list_id: -1,
        origin_client_id: Some("".to_string()),
        execution_type: ExecutionType::Trade,
        current_order_status: OrderStatus::Filled,
        order_reject_reason: "NONE".to_string(),
        order_id: 3263327953,
        qty_last_executed: 5e-5,
        cumulative_filled_qty: 0.00027,
        last_executed_price: 37090.34,
        commission: 0.0,
        commission_asset: Some("BNB".to_string()),
        trade_order_time: 1700582128435,
        trade_id: 378205038,
        i_ignore: 0,
        is_order_on_the_book: false,
        is_buyer_maker: true,
        m_ignore: false,
        order_creation_time: 1700582093792,
        cumulative_quote_asset_transacted_qty: 10.0143918,
        last_quote_asset_transacted_qty: 1.854517,
        quote_order_qty: 0.0,
    }
}

pub fn order_update_filled_ask() -> MmOrder {
    order_update_filled_ask_raw().into()
}

pub fn new_empty_transaction_with_order_id(symbol: &str) -> Transaction {
    Transaction {
        symbol: symbol.to_string(),
        order_id: 13541293139,
        client_order_id: "rE7jcs2CRLVo2FvZcYsvRl".to_string(),
        transact_time: 1740588930614,
        price: None,
        orig_qty: None,
        executed_qty: None,
        cummulative_quote_qty: None,
        status: None,
        time_in_force:None,
        order_type: None,
        side: None,
        fills: None
    }
}

pub fn create_trade(market_name: &str, price: Decimal, size: Decimal, is_buyer_maker: bool) -> impl StrategyTrade {
    let order_id = OrderId::from_string(random::<u64>().to_string());
    let side = if is_buyer_maker { StrategySide::Sell } else { StrategySide::Buy };
    MmTrade {
        market_name: Arc::from(market_name),
        id: random::<u64>().to_string(),
        order_id: Some(order_id),
        price,
        size,
        side: Some(side),
        fee: Decimal::default(),
        fee_currency: None,
        time: Utc::now(),
        is_buyer_maker,
        flow_source: FlowSource::Market,
    }
}



pub fn simulate_orderbook(strategy: &mut impl StrategyCalc) {

    use rand::Rng;
    use chrono::Utc;
    use crate::model::ExchangeName;
    let market_name = strategy.market_info().name_clone();

    log::debug!("simulating orderbook start");
    while !strategy.book_order_intensity().is_ready() {
        let mut bids: BTreeMap<Decimal, Decimal> = BTreeMap::new();
        let mut asks: BTreeMap<Decimal, Decimal> = BTreeMap::new();

        // 3% diff
        let mut rng = rand::thread_rng();
        let diff_bid = rng.gen_range(0..4) as f64;
        let diff_ask = rng.gen_range(0..4) as f64;

        // BTreeMap iter() is sorted by key: highest to lowest bids, lowest to highest asks

        let asks_sample = [(30060.0, 40.0), (30055.0, 30.0), (30050.0, 20.0)];
        for a in asks_sample {
            let price = Decimal::from_f64(a.0 + diff_ask).unwrap();
            let size = Decimal::from_f64(a.1 + diff_ask).unwrap();
            asks.insert(price, size);
        }

        let bids_sample = [(30040.0, 5.0), (30035.0, 10.0), (30030.0, 15.0)];
        for b in bids_sample {
            let price = Decimal::from_f64(b.0 + diff_bid).unwrap();
            let size = Decimal::from_f64(b.1 + diff_bid).unwrap();
            bids.insert(price, size);
        }

        let mut bids_vec: Vec<(Decimal, Decimal)> = bids.iter().map(|(&price, &size)| (price, size)).collect();
        bids_vec.resize(20, (Decimal::ZERO, Decimal::ZERO));
        let mut asks_vec: Vec<(Decimal, Decimal)> = asks.iter().map(|(&price, &size)| (price, size)).collect();
        asks_vec.resize(20, (Decimal::ZERO, Decimal::ZERO));

        // Convert Vec to array (assuming fixed size of 3 for this example)
        let bids_array: [(Decimal, Decimal); 20] = bids_vec.try_into().expect("Incorrect length");
        let asks_array: [(Decimal, Decimal); 20] = asks_vec.try_into().expect("Incorrect length");

        let limit_order_book = LimitOrderBook {
            bids: bids_array,
            asks: asks_array,
            ..Default::default()
        };
        strategy.update_order_book(&limit_order_book);

        let best_bid = bids.iter().next_back().unwrap();
        let best_ask = asks.iter().next().unwrap();
        assert!(best_bid.0 < best_ask.0);

        let mut bbo = BestBook::new_spot(ExchangeName::Binance, &market_name);
        bbo.update_data((best_bid, best_ask), Utc::now());

        strategy.update_best_book(&bbo);


        let is_buyer_maker = rng.gen_bool(0.5);
        let trade_diff = rng.gen_range(1..=9);
        let market_name = strategy.market_info().name_clone();
        let mut fill = create_trade(&market_name, bbo.mid_price(), best_bid.1 / dec!(4), is_buyer_maker);
        fill.set_trade_time(fill.trade_time() - chrono::Duration::seconds(trade_diff));
        strategy.update_fill_data(&fill);
    }
    log::debug!("simulating orderbook stop");
}

pub fn best_book(market_name: &str) -> BestBook {
    let mut bbo = BestBook::new_spot(ExchangeName::Binance, market_name);
    bbo.set_bid(dec!(37459.58), dec!(10.0));
    bbo.set_ask(dec!(37464.12), dec!(0.02));
    bbo
}