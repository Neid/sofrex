use std::sync::{Arc, atomic::Ordering};

use entity::mm_order;
use mm::model::{BestBook, DriftSignal, ExchangeName, MmCommand, StrategyOrder, StrategyTrade, ToxicityDetector};
use rust_decimal::{Decimal, prelude::{FromPrimitive as _, ToPrimitive}};
use rust_decimal_macros::dec;
use sea_orm::{ActiveModelTrait, Database};
use tracing::{debug, error, info};
//use std::thread;
use dotenv::dotenv;
use crossbeam_channel::bounded;

use crate::model::PositionStatus;

pub mod model; 
pub mod mexc;
pub mod bnc;

fn main() -> Result<(), Box<dyn std::error::Error>> {

    // One theread for crossbeam with select for receiving ticker from binance and one from mexc ticker.
    // Next thread for sending blocking API requests to mexc (comminication via crossbeam channel) 
    // One queue for MmCommand for processing in another thread
    // sync API calls and db queries in on demand system threads or tokio tasks

    rustls::crypto::aws_lc_rs::default_provider()
        .install_default()
        .expect("Failed to install default crypto provider");

    dotenv()?;
    //let cli = model::Cli::parse();

    // initialize tracing
    let file_appender = tracing_appender::rolling::daily("logs/", "microprice.log");
    let (non_blocking, _guard) = tracing_appender::non_blocking(file_appender);
    tracing_subscriber::fmt()
        .with_writer(non_blocking)
        .with_file(true)
        .with_line_number(true)
        //.with_thread_ids(true)
        //.with_thread_names(true)
        //.with_max_level(Level::TRACE)
        .with_env_filter("mm=trace,microprice=trace,tungstenite=debug,reqwest=debug")
        .init();

    let mut handles = Vec::new();
    
    // Mexc:
    // Market stream:
    // wss://wbs-api.mexc.com/ws

    // User stream:
    //  wss://wbs-api.mexc.com/ws?listenKey=listenKey


    let shutdown_worker = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let shutdown_bnc = shutdown_worker.clone();
    let shutdown_mexc = shutdown_worker.clone();
    let (bnc_tx, bnc_rx) = bounded::<mm::model::MmCommand>(100);
    let (mexc_tx, mexc_rx) = bounded::<mm::model::MmCommand>(100);
    let (mexc_api_tx, mexc_api_rx) = bounded::<mexc::MexcApiMsg>(100);


    // Binance perp stream worker thread with market data receiver
    let bnc_thread_id = bnc::start_bnc_stream_thread(bnc_tx, shutdown_bnc);
    handles.push(bnc_thread_id);

    // Mexc spot stream worker thread with market data and user data receiver
    let mexc_stream_thread_id = mexc::start_mexc_stream_thread(mexc_tx.clone(), shutdown_mexc.clone());
    handles.push(mexc_stream_thread_id);
    // Mexc API worker thread with blocking API requests sender
    let mexc_api_thread_id = mexc::start_mexc_api_thread(mexc_api_rx, shutdown_mexc, mexc_tx);
    handles.push(mexc_api_thread_id);

    let worker_thread_id = std::thread::spawn(move || {
        if let Some(core) = core_affinity::get_core_ids().and_then(|c| c.get(1).cloned()) {
            debug!("Setting worker thread to core {:?}", core.id);
            core_affinity::set_for_current(core);
        }

        let mut select = crossbeam_channel::Select::new();
        let bnc_op = select.recv(&bnc_rx);
        let mexc_op = select.recv(&mexc_rx);

        let mut bnc_best_book: BestBook = BestBook::new_perp(ExchangeName::Binance, "SOLUSDT");
        let mut prev_bnc_best_book: BestBook = BestBook::new_perp(ExchangeName::Binance, "SOLUSDT");
        let mut mexc_best_book: BestBook = BestBook::new_spot(ExchangeName::Mexc, "SOLUSDT");
        let mut prev_mexc_best_book: BestBook = BestBook::new_spot(ExchangeName::Mexc, "SOLUSDT");

        let mut positions: Vec<model::Position> = Vec::new();
        let mut delta_position: Decimal = dec!(0.0);
        let mut total_filled_pnl: Decimal = dec!(0.0);
        let mut current_timestamp = std::time::Instant::now();

        let mut drift_signal = DriftSignal::new(5);
        let mut toxicity_detector = ToxicityDetector::new();

        while !shutdown_worker.load(Ordering::Relaxed) {
            let oper = select.select();
            match oper.index() {
                i if i == bnc_op => {
                    let mut msg = oper.recv(&bnc_rx)?;
                    // get the last message for finding best bid/ask updates only
                    let mut drained = 0;
                    loop {
                        match bnc_rx.try_recv() {
                            Ok(next_msg) => {
                                if let MmCommand::BestBook(best_book_box) = msg {
                                    prev_bnc_best_book = bnc_best_book;
                                    bnc_best_book = *best_book_box;
                                }
                                msg = next_msg;
                                drained += 1;
                            },
                            Err(crossbeam_channel::TryRecvError::Empty) => break,
                            Err(crossbeam_channel::TryRecvError::Disconnected) => break,
                        }
                    }
                    if drained > 20 {
                        //debug!("Drained {} pending MmCommand messages from Bnc worker", drained);
                    }
                }
                i if i == mexc_op => {
                    let mut msg = oper.recv(&mexc_rx)?;
                    let mut drained = 0;

                    // DRAIN only BestBook messages to keep up with the latest market data
                    if let mm::model::Command::BestBook(ref best_book) = msg {
                        prev_mexc_best_book = mexc_best_book;
                        mexc_best_book = *best_book.clone();
                        loop {
                            match mexc_rx.try_recv() {
                                Ok(next_msg) => {
                                    if let mm::model::Command::BestBook(best_book) = next_msg {
                                        prev_mexc_best_book = mexc_best_book;
                                        mexc_best_book = (*best_book).clone();
                                        msg = mm::model::Command::BestBook(best_book);
                                        drained += 1;
                                    }
                                    else {
                                        msg = next_msg;
                                        break;
                                    }
                                },
                                Err(crossbeam_channel::TryRecvError::Empty) => break,
                                Err(crossbeam_channel::TryRecvError::Disconnected) => break,
                            }
                        }
                    }
                    if drained > 20 {
                        //debug!("Drained {} pending MmCommand messages from Mexc worker", drained);
                    }
                    match msg {
                        mm::model::Command::IntervalTick => todo!(),
                        mm::model::Command::OrderInfo(order_update) => {
                            debug!("Received mexc order update: {:?}", order_update);
                            for p in positions.iter_mut().filter(|p| p.is_open()) {
                                let msg = p.order_update(&*order_update);
                                if let Some(mm_command) = msg {
                                    mexc_api_tx.send(mm_command).map_err(|e|{
                                        error!("Api channel error: {:?}", e)
                                    }).ok();
                                }
                            }

                            if (*order_update).is_filled_some() {
                                match order_update.side {
                                    mm::model::StrategySide::Buy => {
                                        delta_position += order_update.last_filled_size();
                                        total_filled_pnl -= order_update.last_filled_size() * order_update.price();
                                    }
                                    mm::model::StrategySide::Sell => {
                                        delta_position -= order_update.last_filled_size();
                                        total_filled_pnl += order_update.last_filled_size() * order_update.price();
                                    }
                                }
                            }
                            std::thread::spawn(move || {
                                let rt = tokio::runtime::Runtime::new().unwrap();
                                let _result = rt.block_on(async {

                                    let db_url = std::env::var("DATABASE_URL").expect("DATABASE_URL not set");
                                    let db = Arc::new(Database::connect(&db_url).await?);

                                    //let order_update: OrderUpdate = order_clone.into();
                                    let ou_model: mm_order::ActiveModel = (*order_update).into();
                                    //ou_model.market_info_id = sea_orm::Set(market_info_db_id);
                                    ou_model.insert(&*db).await.map_err(|e| error!("db.insert order_update error: {:?}", e)).ok();
                                    anyhow::Ok(())
                                }).ok();
                            });
                        },
                        mm::model::Command::OrderFilled(filled) => {
                            if let Some(side) = filled.side {
                                toxicity_detector.update(side, filled.trade_time());
                                drift_signal.update(side);
                            }
                            else {
                                error!("Received mexc order filled with unknown side: {:?}", filled);
                            }
                            // TODO this is faster update than OrderInfo, or PartialFill is not send by Mexc ?
                            //debug!("Received mexc order filled: {:?}", filled);
                        },
                        mm::model::Command::DoneWaitingForSecondFill => todo!(),
                        mm::model::Command::BestBook(best_book) => {
                            for p in positions.iter_mut().filter(|p| p.is_open()) {
                                let order_change = p.best_book_update(&best_book);
                                for mm_command in order_change {
                                    mexc_api_tx.send(mm_command).map_err(|e|{
                                        error!("Api channel error: {:?}", e)
                                    }).ok();
                                }
                            }
                        },
                        mm::model::Command::BidsAsks(limit_order_book) => {
                            debug!("Received mexc limit order book: {:?}", limit_order_book);
                        },
                        mm::model::Command::PositionBalance(balances) => {
                            debug!("Received mexc position balances: {:?}", balances);
                        },
                        mm::model::Command::PlacingError(_mm_placing_order_error) => todo!(),
                        mm::model::Command::OrderCancelResult(mm_order_cancel_result) => {
                            for p in positions.iter_mut().filter(|p| p.is_open()) {
                                p.order_cancel_update_and_change_status(&mm_order_cancel_result);
                            }

                        },
                    }
                }
                _ => unreachable!(),
            }

            if !prev_bnc_best_book.is_set() {
                prev_bnc_best_book = bnc_best_book.clone();
                continue;
            }

            // max order size, unwind faster when delta_position is large, slow down when delta_position is small to avoid overtrading and reduce fees
            let q_max = if delta_position / dec!(2.0) > dec!(0.15) {
                delta_position / dec!(2.0)
            }
            else {
                dec!(0.15)
            };
            let q_max_f64 = q_max.to_f64().unwrap_or(0.15);
            //let q_drift = 0.3 * q_max_f64;

            let is_toxic = toxicity_detector.is_toxic(mexc_best_book.mid_price_f64(), prev_mexc_best_book.mid_price_f64());
            if is_toxic {
                //warn!("Toxicity detected, skipping trading for this tick. Mexc mid price: {:.4}, previous mid price: {:.4}", mexc_best_book.mid_price_f64(), prev_mexc_best_book.mid_price_f64());
                //continue;
            }

            let drift_beta = 0.2;
            let drift = drift_signal.value() * drift_beta;
            let drift = Decimal::from_f64(drift).unwrap_or(dec!(0.0));
            let (q_bid_f64, q_ask_f64) = mm::strategy::dynamic_order_size_calc(
                q_max.to_f64().unwrap_or_default(),
                delta_position.to_f64().unwrap_or_default(),
                0.05,
            );
            let q_bid = Decimal::from_f64(q_bid_f64).unwrap_or_default();
            let q_ask = Decimal::from_f64(q_ask_f64).unwrap_or_default();

            let open_positions_count = positions.iter().filter(|p| p.is_open()).count();
            if open_positions_count < 1 && !is_toxic {
                if bnc_best_book.weighted_mid_price_f64() > prev_bnc_best_book.ask_price_f64() {
                    let position_size = q_bid.to_f64().unwrap_or(q_max_f64);
                    info!("LONG {:?}({:?}) bnc wmid: {:.4} ask: {:.4} prev ask: {:.4} | mexc ask: {:.4} drift: {:.4}",
                        position_size,
                        mexc_best_book.ask_quantity_f64(),
                        bnc_best_book.weighted_mid_price_f64(),
                        bnc_best_book.ask_price_f64(),
                        prev_bnc_best_book.ask_price_f64(),
                        mexc_best_book.ask_price_f64(),
                        drift
                    );
                    let mut position = model::Position::new(
                        mexc_best_book.clone(),
                        mm::model::StrategySide::Buy,
                        q_bid,
                        q_ask
                    );

                    let open_order = position.update_entry_order_and_status(drift).clone();
                    positions.push(position);
                    // send position to mexc api thread for placing order
                    mexc_api_tx.send(mexc::MexcApiMsg::MmOrder(open_order)).map_err(|e|{
                        error!("Api channel error: {:?}", e)
                    }).ok();
                }

                if bnc_best_book.weighted_mid_price_f64() < prev_bnc_best_book.bid_price_f64() {
                    let position_size = q_ask.to_f64().unwrap_or(q_max_f64);
                    // TODO calculate position size based on available balance and risk management
                    info!("SHORT {:?}({:?})bnc wmid: {:.4} bid: {:.4} prev bid: {:.4} | mexc bid: {:.4} drift: {:.4}",
                        position_size,
                        mexc_best_book.bid_quantity_f64(),
                        bnc_best_book.weighted_mid_price_f64(),
                        bnc_best_book.bid_price_f64(),
                        prev_bnc_best_book.bid_price_f64(),
                        mexc_best_book.bid_price_f64(),
                        drift
                    );
                    let mut position = model::Position::new(
                        mexc_best_book.clone(),
                        mm::model::StrategySide::Sell,
                        q_bid,
                        q_ask
                    );
                    let open_order = position.update_entry_order_and_status(drift).clone();
                    positions.push(position);
                    // send position to mexc api thread for placing order
                    mexc_api_tx.send(mexc::MexcApiMsg::MmOrder(open_order)).map_err(|e|{
                        error!("Api channel error: {:?}", e)
                    }).ok();
                }
            }


            // close open positions when arbitrage opportunity disappears
            for position in positions.iter_mut().filter(|p| p.is_open()) {
                let upnl = position.calc_unrealized_pnl(&mexc_best_book);

                // only check for microprice exit if position is in NewEntry status
                if position.status != PositionStatus::NewEntry {
                    continue;
                }

                let _position_price_pnl = position.calc_unrealized_price_only_pnl(&mexc_best_book);
                match position.side {
                    mm::model::StrategySide::Buy => {
                        if bnc_best_book.weighted_mid_price_f64() < prev_bnc_best_book.bid_price_f64() {
                            info!("Closing BUY {:?} due to disappearance of opportunity pnl: {:.4}  wmid: {:.4} bid: {:.4}", position.id(), upnl
                                ,bnc_best_book.weighted_mid_price_f64(), bnc_best_book.bid_price_f64());
                            position.keep_exit_best_book(mexc_best_book.clone());

                            if position.entry_order.is_filled_some() {
                                // cancel any outstating static profit order ( posted after entry fill)
                                if position.exit_order.is_new() {
                                    let cancel_order = position.cancel_exit_order();
                                    mexc_api_tx.send(mexc::MexcApiMsg::MmCancel(cancel_order)).map_err(|e|{
                                        error!("Api channel error: {:?}", e)
                                    }).ok();
                                }

                                // DO NOT CLOSE POSITION THAT WAY, JUST WAIT FOR NEXT OPPORTUNITY
                                // let close_order = position.update_exit_order_and_status_when_signal_gone();
                                // mexc_api_tx.send(mexc::MexcApiMsg::MmOrder(close_order.clone())).map_err(|e|{
                                //     error!("Api channel error: {:?}", e)
                                // }).ok();

                                // if partial fill for entry_order, cancel any outstanding order
                                if position.entry_order.is_partial_fill() {
                                    let cancel_order = position.cancel_entry_order();
                                    mexc_api_tx.send(mexc::MexcApiMsg::MmCancel(cancel_order)).map_err(|e|{
                                        error!("Api channel error: {:?}", e)
                                    }).ok();
                                }
                            }
                            else {
                                let cancel_order = position.cancel_entry_order_and_change_status();
                                mexc_api_tx.send(mexc::MexcApiMsg::MmCancel(cancel_order)).map_err(|e|{
                                    error!("Api channel error: {:?}", e)
                                }).ok();
                            }
                            continue;
                        }
                        // if unrealized PnL negative and exceeds threshold, close position
                        //let loss_threshold = position.entry_best_book.ask_price_f64() * loss_threshold_bps;
                        // if upnl <= -loss_threshold {
                        //     info!("Closing long position {:?} due to loss threshold exceeded: {:.4}", position.id(), upnl);
                        //     position.close(mexc_best_book.clone());
                        //     continue;
                        // }

                        //let profit_threshold = position.entry_best_book.ask_price_f64() * profit_threshold_bps;
                        // if upnl >= profit_threshold {
                        //     info!("Closing long position {:?} due to profit threshold reached: {:.4}", position.id(), upnl);
                        //     position.close(mexc_best_book.clone());
                        //     continue;
                        // }
                    }
                    mm::model::StrategySide::Sell => {
                        if bnc_best_book.weighted_mid_price_f64() > prev_bnc_best_book.ask_price_f64() {
                            info!("Closing SELL {:?} due to disappearance of opportunity pnl: {:.4} wmid: {:.4} ask: {:.4}", position.id(), upnl
                                ,bnc_best_book.weighted_mid_price_f64(), bnc_best_book.ask_price_f64());
                            position.keep_exit_best_book(mexc_best_book.clone());

                            if position.entry_order.is_filled_some() {
                                // cancel any outstating static profit order ( posted anter entry fill)
                                if position.exit_order.is_new() {
                                    let cancel_order = position.cancel_exit_order();
                                    mexc_api_tx.send(mexc::MexcApiMsg::MmCancel(cancel_order)).map_err(|e|{
                                        error!("Api channel error: {:?}", e)
                                    }).ok();
                                }

                                // DO NOT CLOSE POSITION THAT WAY, JUST WAIT FOR NEXT OPPORTUNITY
                                // let exit_order = position.update_exit_order_and_status_when_signal_gone();
                                // mexc_api_tx.send(mexc::MexcApiMsg::MmOrder(exit_order.clone())).map_err(|e|{
                                //     error!("Api channel error: {:?}", e)
                                // }).ok();

                                // if partial fill for entry_order, cancel any outstanding order
                                if position.entry_order.is_partial_fill() {
                                    let cancel_order = position.cancel_entry_order();
                                    mexc_api_tx.send(mexc::MexcApiMsg::MmCancel(cancel_order)).map_err(|e|{
                                        error!("Api channel error: {:?}", e)
                                    }).ok();
                                }
                            }
                            else {
                                let cancel_order = position.cancel_entry_order_and_change_status();
                                mexc_api_tx.send(mexc::MexcApiMsg::MmCancel(cancel_order)).map_err(|e|{
                                    error!("Api channel error: {:?}", e)
                                }).ok();
                            }
                        }

                        //let loss_threshold = position.entry_best_book.bid_price_f64() * loss_threshold_bps;
                        // if upnl <= -loss_threshold {
                        //     info!("Closing short position {:?} due to loss threshold exceeded {:.4}", position.id(), upnl);
                        //     position.close(mexc_best_book.clone());
                        //     continue;
                        // }

                        //let profit_threshold = position.entry_best_book.bid_price_f64() * profit_threshold_bps;
                        // if upnl >= profit_threshold {
                        //     info!("Closing short position {:?} due to profit threshold reached {:.4} ", position.id(), upnl);
                        //     position.close(mexc_best_book.clone());
                        //     continue;
                        // }
                    }
                }
            }

            prev_bnc_best_book = bnc_best_book.clone();


            let now = std::time::Instant::now();
            if now.duration_since(current_timestamp).as_secs() >= 3 {
                current_timestamp = now;
                info!("Worker thread status: positions open: {}, closed: {}",
                    positions.iter().filter(|p| p.is_open()).count(),
                    positions.iter().filter(|p| !p.is_open()).count(),
                );

                // show open positions PnL
                for (idx, position) in positions.iter().filter(|p| p.is_open()).enumerate() {
                    let unrealized_pnl = position.calc_unrealized_pnl(&mexc_best_book);
                    info!("Position {} {}: side: {:?}, size: {:.4}, unrealized PnL: {:.4}",
                        idx,
                        position.id(),
                        position.side,
                        position.entry_order.size(),
                        unrealized_pnl,
                    );
                }

                let total_closed_positions = positions.iter().filter(|p| p.is_filled_some()).count();
                // calculate total realized PnL
                let mut total_realized_pnl: Decimal = positions.iter()
                    .map(|p| p.calc_realized_pnl())
                    .sum();

                let mut total_current_pnl = total_filled_pnl;
                if delta_position > dec!(0.0) {
                    total_realized_pnl -= delta_position * mexc_best_book.bid_price();
                    total_current_pnl += delta_position * mexc_best_book.bid_price();
                }
                else if delta_position < dec!(0.0) {
                    total_realized_pnl += delta_position * mexc_best_book.ask_price();
                    total_current_pnl += delta_position * mexc_best_book.ask_price();
                }
                info!("Total current filled Pnl {:?}, realized PnL from {:?} closed positions: {:.4} delta_position: {:?}", total_current_pnl, total_closed_positions, total_realized_pnl, delta_position);
            }

        }

        info!("Worker thread shutting down");
        anyhow::Ok(())
    });

    handles.push(worker_thread_id);
    for (idx, handle) in handles.into_iter().enumerate() {
    match handle.join() {
        Ok(v) => debug!("thread {idx} result -> {:?}", v),
        Err(error) => error!("thread {idx} panicked: {:?}", error.downcast_ref::<&str>()),
    }
}

    Ok(())

}
