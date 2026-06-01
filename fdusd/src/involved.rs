use std::{fs::File, io::Write};

use anyhow::{bail, anyhow};
use mm::bnc::{self};
use mm::bnc::bnc_streams::BncStreams;
use mm::model::{ExchangeStreams, MmCommand, StrategyMarket};
use rust_decimal:: prelude::ToPrimitive;
use rust_decimal_macros::dec;
use tokio::sync::{mpsc, watch};
use std::sync::{Arc, RwLock};

use prettytable::{Table, row};

use binance::rest_model::{AccountInformation, ExchangeInformation, Symbol};
use tracing::{error, info, debug, warn};

use crate::model::{MarketBestSet, ExInfo, Profits, ArbtMarket};
use crate::model::{HftEvent, HftCommunicationBnc};
use crate::event_handler::HftEventHandler;

pub struct Involved {
    //pub db: Surreal<Client>,
    pub bnc_action: mm::bnc::bnc_streams::BncStreams,
    bnc_task: tokio::task::JoinHandle<anyhow::Result<()>>,

    bnc_receiver: mpsc::Receiver<MmCommand>,

    hft_comm: HftCommunicationBnc,

    best_set_tx: watch::Sender<MarketBestSet>,
}

pub fn strategy_markets_conf() -> Vec<StrategyMarket> {

    vec![
        bnc::strategy_market_btctusd(),
        bnc::strategy_market_btcfdusd(),
        //bnc::strategy_market_btcusdc(),
        //bnc::strategy_market_fdusdusdc(),
        //PriceFilter { min_price: 0.0001, max_price: 1000.0, tick_size: 0.0001 },
        //LotSize { min_qty: 1.0, max_qty: 10000000.0, step_size: 1.0 }
        bnc::strategy_market_tusdusdt(),
        //PriceFilter { min_price: 0.0001, max_price: 1000.0, tick_size: 0.0001 },
        //LotSize { min_qty: 1.0, max_qty: 10000000.0, step_size: 1.0 }
        bnc::strategy_market_fdusdusdt(),
    ]
}

impl Involved {

    pub fn best_set_rx(&self) -> watch::Receiver<MarketBestSet> {
        self.best_set_tx.subscribe()
    }

    pub fn balances(&self) -> Arc<RwLock<AccountInformation>> {
        self.hft_comm.balances.clone()
    }

    pub async fn new(shutdown_rx: watch::Receiver<bool>) -> anyhow::Result<Involved> {

        //let db = Surreal::new::<Ws>(env::var("SURREALDB")?).await?;
        //db.signin(Root {username: "root", password: "root",}).await?;
        //db.use_ns("sofreo").use_db("sofreo").await?;

        let (bnc_sender, bnc_receiver) = mpsc::channel(100);
        let bnc_action = BncStreams::new(shutdown_rx.clone(), bnc_sender);
        bnc_action.start_user_stream();
        let exchange_info: ExchangeInformation = bnc_action.general.exchange_info().await?;

        let strategy_markets = strategy_markets_conf();

        // connect for market data updates
        let bnc_task = bnc_action.subscribe_to_spots(&strategy_markets, false, false);

        // TODO use filters:
        // PriceFilter { min_price: 0.01, max_price: 1000000.0, tick_size: 0.01 }
        // LotSize { min_qty: 1e-5, max_qty: 9000.0, step_size: 1e-5 }
        /*
        btc_tusd_inf.filters.iter().for_each(|f| {
            match f {
                binance::rest_model::Filters::LotSize { min_qty, max_qty, step_size } => {
                    debug!("BTCTUSD LotSize: {:?} {:?} {:?}", min_qty, max_qty, step_size);
                }
                binance::rest_model::Filters::PriceFilter { min_price, max_price, tick_size } => todo!(),
                binance::rest_model::Filters::PercentPrice { multiplier_up, multiplier_down, avg_price_mins } => todo!(),
                binance::rest_model::Filters::MarketLotSize { min_qty, max_qty, step_size } => todo!(),
                binance::rest_model::Filters::MinNotional { min_notional, apply_to_market, avg_price_mins } => todo!(),
                binance::rest_model::Filters::IcebergParts { limit } => todo!(),
                binance::rest_model::Filters::MaxNumOrders { max_num_orders } => todo!(),
                binance::rest_model::Filters::MaxNumAlgoOrders { max_num_algo_orders } => todo!(),
                binance::rest_model::Filters::MaxNumIcebergOrders { max_num_iceberg_orders } => todo!(),
                binance::rest_model::Filters::MaxPosition { max_position } => todo!(),
                binance::rest_model::Filters::ExchangeMaxNumOrders { max_num_orders } => todo!(),
                binance::rest_model::Filters::ExchangeMaxNumAlgoOrders { max_num_algo_orders } => todo!(),
                binance::rest_model::Filters::Others => todo!(),
            }
        });
        */

        strategy_markets.iter().for_each(|sm| {
            let btc_tusd_inf: Symbol = exchange_info.get_symbol_inf(&sm.name).unwrap();
            debug!("{}: {:?}", &sm.name, btc_tusd_inf);
        });
        let market_best_set = MarketBestSet::new_from_vec(strategy_markets);

        let bnc_account: binance::account::Account = binance::api::Binance::new_with_env(&binance::config::Config::default());
        let balances: AccountInformation = bnc_account.get_account().await?;
        info!("balances: {:?}", balances);
        let hft_comm = HftCommunicationBnc::new(shutdown_rx, balances).await?;


        let (best_set_tx, _) = watch::channel(market_best_set);

        Ok(Involved {
            //db,
            bnc_task,
            bnc_action,
            bnc_receiver,
            hft_comm,
            best_set_tx
        })

    }

    fn handle_market_best_set_cmd(&self, market_best_set: &mut MarketBestSet, profits: &mut Profits, cmd: MmCommand) -> anyhow::Result<Vec<HftEvent>> {

        let mut events = vec![];

        match cmd {
            MmCommand::OrderFilled(trade_event) => {
                if let Some(arbt_market) = ArbtMarket::from_str(&trade_event.market_name) {
                    market_best_set.set_last_trade(arbt_market, *trade_event);
                }
                else {
                    warn!("unexpected symbol in OrderFilled: {:?}", trade_event.market_name);
                }
            }
            MmCommand::BestBook(best) => {
                //let name = best.market_name().to_string();
                let arbt_market = ArbtMarket::from_str(best.market_name());
                if arbt_market.is_none() {
                    warn!("unexpected symbol in BestBook: {:?}", best.market_name());
                    return Ok(events);
                }
                let arbt_market = arbt_market.unwrap();

                let market_best = market_best_set.market_best(arbt_market);
                // here we compare only prices
                let price_changed: bool = market_best.best_book != *best;

                // update best_book (qty as well)
                market_best_set.set_market_best_book(arbt_market, *best);

                // keep profits info
                profits.add_profits(market_best_set);

                //always sends profit without commissions (default maker startegy)
                if market_best_set.profit_sell_tusd_buy_fdusd_no_comm > dec!(0)
                || market_best_set.profit_buy_tusd_sell_fdusd_no_comm > dec!(0)
                   //&& market_best_set.sell_at_tusd_no_comm.round() > dec!(5) // minimal notional order value after "Banker rounding"
                   //&& market_best_set.convert_tusd_to_usdt_no_comm.round() > dec!(5)   // minimal notional order value after "Banker rounding"
                {
                    //self.settings.tx.send(HftEvent::BestBookArbt(market_best_set.clone())).await.map_err(|e| anyhow!("hft_event {:?} error: {:?}", name, e))?;
                    // TODO do something with cloning
                    events.push(HftEvent::BestBookArbt(market_best_set.clone()));
                }

                // market best set update because of price change
                if price_changed {
                    let market_best_set_clone = market_best_set.clone();
                    events.push(HftEvent::PriceChanged(market_best_set_clone));
                }

                // send best_set to terminal on any change
                if self.best_set_tx.receiver_count() > 0 {
                    self.best_set_tx.send(market_best_set.clone()).map_err(|e| error!("best_set_tx.send watch error: {:?}", e)).ok();
                }
            }
            MmCommand::OrderInfo(mm_order) => {
                debug!("OrderInfo from stream (not forwarded to event handler): {:?}", mm_order.market_name);
            }
            MmCommand::PositionBalance(updates) => {
                let balances = self.balances();
                let mut writer = balances.write().unwrap();
                for u in updates.iter() {
                    if let Some(b) = writer.balances.iter_mut().find(|b| b.asset == u.name) {
                        b.free = u.position.to_f64().unwrap_or_default();
                    }
                }
            }
            rest => {
                warn!("unexpected BNC command received: {:?}", rest);
            }
        }

        Ok(events)
    }

    pub async fn bnc_event_handler(mut self) -> tokio::task::JoinHandle<anyhow::Result<()>> {

        // sell btc for tusd (at BTC/TUSD ) and buy btc with fdusd (at BTC/FDUSD)
        // convert tusd to usdt and usdt to fdusd (sell tusd at TUSD/USDT and buy FDUSD/USDT)
    
        tokio::spawn(async move {

            let mut shutdown_rx = self.hft_comm.shutdown_rx.clone();
            let hft_event_rx = self.hft_comm.hft_event_rx.take();
            let mut hft_event_rx = hft_event_rx.ok_or_else(|| anyhow!("hft_event_rx is None"))?;

            let mut event_handler = HftEventHandler::new(&self.hft_comm);
            let mut db_timer = tokio::time::interval(tokio::time::Duration::from_millis(500));

            let strategy_markets = strategy_markets_conf();
            let mut market_best_set = MarketBestSet::new_from_vec(strategy_markets.clone());
            let mut profits = Profits::default();

            loop {
                // greedy pre consumption of bnc_receiver (from bnc_task)
                while let Ok(message) = self.bnc_receiver.try_recv() {
                    let events = self.handle_market_best_set_cmd(&mut market_best_set, &mut profits, message)?;
                    for e in events {
                        match event_handler.handle(e).await {
                            Ok(_) => {},
                            Err(e) => {
                                error!("event_handler.handle error: {:?}", e);
                                return Err(e);
                            }
                        
                        };
                    }
                }

                let utilization: f64 = self.hft_comm.hft_event_tx.capacity() as f64 / self.hft_comm.hft_event_tx.max_capacity() as f64;
                if utilization < 0.8 {
                    warn!("hft_event channel capacity: {}", self.hft_comm.hft_event_tx.capacity());
                }
                
                tokio::select! {
                    _ = shutdown_rx.changed() => {
                        info!("bnc_event_handler shutdown requested");
                        break;
                    }
                    Some(event) = hft_event_rx.recv() => {
                        match event_handler.handle(event).await {
                            Ok(_) => {},
                            Err(e) => {
                                error!("event_handler.handle error: {:?}", e);
                                return Err(e);
                            }
                        
                        };
                    }
                    bnc_command = self.bnc_receiver.recv() => {
                        match bnc_command {
                            Some(message) => {
                                let events = self.handle_market_best_set_cmd(&mut market_best_set, &mut profits, message)?;
                                for e in events {
                                    match event_handler.handle(e).await {
                                        Ok(_) => {},
                                        Err(e) => {
                                            error!("event_handler.handle error: {:?}", e);
                                            return Err(e);
                                        }
                                    
                                    };
                                }
                            }
                            None => bail!("bnc_receiver recv channel has been closed")
                        }
                    }
                    bnc_task_result = &mut self.bnc_task => {
                        let bnc_task_result = bnc_task_result?;
                        match bnc_task_result {
                            Ok(msg) => {
                                info!("bnc_task finished: {:?}", msg);
                                // reconnect after 5 seconds, when there was no shutdown request
                                if !*self.hft_comm.shutdown_rx.borrow() {
                                    tokio::time::sleep(tokio::time::Duration::from_secs(5)).await;
                                    info!("bnc_task reconnecting...");
                                    self.bnc_task = self.bnc_action.subscribe_to_spots(&strategy_markets, false, false);
                                }
                            },
                            Err(e) => {
                                bail!("bnc_task error: {:?}", e);
                            }
                        }
                    }
                    _ = db_timer.tick() => {
                        if let Err(err) = save_status(&market_best_set, &profits) {
                            error!("involved.save_status error: {:?}", err);
                        }
                    }
                }
            }
            warn!("handle_hft_events loop ended");

            Ok(())
        })
    }
}


fn save_status(market_best_set: &MarketBestSet, profits: &Profits) -> anyhow::Result<()> {
    //self.best_set.update_db().await?;
    let tickers = market_best_set.db_ticker();

    let mut table = Table::new();
    table.add_row(row!["Market", "BidQty", "Bid", "Ask", "AskQty", "LastUpdate"]);
    for ticker in tickers {
        //let mut readable_date;
        let readable = chrono::NaiveDateTime::from_timestamp_millis(ticker.last_update as i64).map(|d| d.format("%Y-%m-%d %H:%M:%S.%3f").to_string()).unwrap_or_default();
        table.add_row(row![ticker.market_name, ticker.bid_quantity, ticker.bid_price, ticker.ask_price, ticker.ask_quantity, readable]);
    }
    let ticker_filename = "fdusd_data/ticker";
    let mut file = File::create(ticker_filename).map_err(|e| anyhow::format_err!("{:?} {:?}", e, ticker_filename))?;
    let table_string = format!("{}", table);
    file.write_all(table_string.as_bytes()).expect("Unable to write data");



    let mut table = Table::new();
    table.add_row(row!["buy_tusd_sell_fdusd"]);
    table.add_row(row!["profit no comm", "commission", "total no comm"]);
    table.add_row(row![profits.last_profit_buy_tusd_sell_fdusd, profits.last_commission_buy_btc_tusd, profits.total_profit_buy_tusd_sell_fdusd]);
    

    let mut table2 = Table::new();
    table2.add_row(row!["sell_tusd_buy_fdusd"]);
    table2.add_row(row!["profit", "commission", "profit no comm", "total", "total no comm"]);
    table2.add_row(row![
        profits.last_profit_sell_tusd_buy_fdusd,
        profits.last_commission_sell_btc_tusd,
        profits.profit_sell_tusd_buy_fdusd_no_comm,
        profits.total_profit_sell_tusd_buy_fdusd,
        profits.total_profit_sell_tusd_buy_fdusd_no_comm
    ]);

    let profits_filename = "fdusd_data/profits";
    let mut file = File::create(profits_filename).map_err(|e| anyhow::format_err!("{:?} {:?}", e, profits_filename))?;
    file.write_all(format!("{}\n{}", table, table2).as_bytes())?;

    Ok(())
}


#[cfg(test)]
mod tests {


}