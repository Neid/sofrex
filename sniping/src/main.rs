

use std::sync::Arc;

use chrono::Utc;
use dotenv::dotenv;
use entity::mm_order;
use mm::bnc::strategy_market_solusdc_perp;
use mm::model::ExchangeDatabase;
use tokio::sync::{watch, mpsc};
use tokio::{signal, time};
use tracing::{debug, info, error};
use sea_orm::ActiveModelTrait;
use clap::Parser;

use mm::{bnc, mexc};
use crate::bnc::bnc_streams::BncStreams;
use mm::model::MmCommand;
use mm::model::ExchangeStreams;

pub mod shot;
pub mod terminal_ui;
pub mod model;


#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dotenv()?;

    let cli = model::Cli::parse();
    let no_tui = cli.no_tui;

    // initialize tracing
    let file_appender = tracing_appender::rolling::daily("logs/", "sniping.log");
    let (non_blocking, _guard) = tracing_appender::non_blocking(file_appender);
    tracing_subscriber::fmt()
        .with_writer(non_blocking)
        .with_file(true)
        .with_line_number(true)
        .with_thread_ids(true)
        .with_thread_names(true)
        //.with_max_level(Level::TRACE)
        .with_env_filter("mm=trace,sniping=trace,mexc=debug,mexc_rs=debug,tokio=debug,tungstenite=debug,tokio_util=debug,tokio_tungstenite=debug,reqwest=trace")
        .init();

    // markets
    //let bnc_spot_market = strategy_market_solusdt();
    let bnc_perp_market = strategy_market_solusdc_perp();
    //let kucoin_fut_market = kucoin::strategy_market_kucoin_fut_solusdtm();
    let mut mexc_spot_market = mm::mexc::model::strategy_market_mexc_spot_solusdc();
    //let mut mexc_spot_market = mm::mexc::model::strategy_market_mexc_spot_solusdc();
    //let markets = vec![bnc_spot_market.clone(), kucoin_fut_market.clone(), mexc_spot_market.clone()];

    //let charming_markets = vec![bnc_spot_market.clone(), bnc_fut_market.clone(), kucoin_fut_market.clone(), mexc_spot_market.clone()];
    //let mut charming_charts = charming_charts::Charting::new(charming_markets);

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let shutdown_tui = shutdown_rx.clone();

    let (tr_date_tx, tr_data_rx) = mpsc::channel(100);
    if !cli.no_tui {
        let market = mexc_spot_market.clone();
        let ref_market = bnc_perp_market.clone();
        let mut _terminal_thread = tokio::spawn(async move {

            let res = terminal_ui::terminal_ui(shutdown_tui, tr_data_rx, market, ref_market).await;
            info!("terminal_ui finished: {:?}", res);
        });
    }

    // Command receiving channel
    let (bnc_tx, mut bnc_rx) = mpsc::channel(100);
    //let (perp_tx, mut perp_rx) = mpsc::channel(100);
    //let (kucoin_tx, mut kucoin_rx) = mpsc::channel(100);

    // let mut kucoin_thread = tokio::spawn(async move {

    //     let ret = kucoin::kucoin(&kucoin_fut_market,kucoin_tx).await;
    //     if let Err(e) = ret {
    //         error!("kucoin error: {:?}", e);
    //     }
    // });

    let (maxc_tx, mut mexc_rx) = mpsc::channel(100);
    let mexc_stream = mm::mexc::MexcStreams::new(shutdown_rx.clone(), maxc_tx.clone());
    let mut mexc_thread = mexc_stream.subscribe_to_spots(&[mexc_spot_market.clone()], false, false);

    let mut mexc_user_thread = mexc_stream.start_user_stream();
    
    let (event_sender, mut event_receiver) = mpsc::channel(100);
    let mexc_api = mexc::MexcApi::new(event_sender).await?;

    let market_info_db_id = mexc_api.save_market_info_in_db(&mexc_spot_market).await?;
    let db = mexc_api.db();
    mexc_spot_market.market_info_db_id = market_info_db_id;


    let mut target = shot::TargetMarkets::new(&mexc_spot_market, Arc::new(mexc_api), &bnc_perp_market, cli);
    let mut shots: Vec<shot::Shot> = vec![];

    let bnc_stream = BncStreams::new(shutdown_rx.clone(), bnc_tx);
    //let mut bnc_spot_thread = bnc_spot_stream.subscribe_to(&[bnc_spot_market], false);
    let mut bnc_perp_thread = bnc_stream.subscribe_to_perpetuals(&[bnc_perp_market], false, false);


    let mut interval = time::interval(time::Duration::from_secs(1));
    loop {
        tokio::select! {
            _ = signal::ctrl_c() => {
                info!("ctrl-c received, shutting down");
                shutdown_tx.send(true).unwrap();
                time::sleep(time::Duration::from_secs(1)).await;
            }
            _ = shutdown_tx.closed() => {
                info!("shutdown completed");
                break;
            }
            // _ = &mut terminal_thread, if !terminal_thread.is_finished() => {
            //     info!("terminal_ui finished");
            //     shutdown_tx.send(true).unwrap();
            // }
            _ = interval.tick() => {

                // periodically remove completed shots
                shots.retain(|shot| !shot.is_completed());
                
                for shot in shots.iter() {
                    shot.log_distances(&target);

                    let pnl = shot.calc_pnl_maker(&target.current_bb);
                    debug!("{:?} {:?} PnL: {:.5} shot avg: {:.5} -> {:.5} current diff: {:.5} -> {:.5}", shot.status(), shot.shot_side(), pnl,
                        shot.avg_diff, target.markets_diff_avg(), shot.current_diff, target.current_diff());
                }

                debug!("Current diff: {:.5} markets avg diff: {:.5} percent: %{:.2} kalman: {:.2}",
                    target.current_diff(), target.markets_diff_avg(),
                    target.calc_percent_current_diff_of_markets_diff_avg().unwrap_or_default(),
                    target.kalman_zscore()
                );

                //check_shots_when_best_books_changes(&mut shots, &target);

                //debug!("Writing chart");
                //charming_charts.write_charts("charts.html").map_err(|e| error!("Error writing charts: {:?}", e)).ok();
            }
            bnc_command = bnc_rx.recv() => {
                //debug!("SPOT BncCommand: {:?}", bnc_command);
                match  bnc_command {
                    Some(cmd) => {
                        if let MmCommand::BestBook(mut best_book) = cmd {
                            if best_book.server_time.timestamp() == 0 {
                                best_book.server_time = Utc::now();
                            }
                            //charming_charts.add_best_book(&best_book);

                            if !no_tui {
                                tr_date_tx.send(terminal_ui::TerminalData::BestBook(*best_book.clone())).await.map_err(|e| error!("Error sending spot to terminal_ui: {:?}", e)).ok();
                            }

                            // use bnc as market reference
                            // it will update markets inside only if they match market (for future multi-market support)
                            target.new_best_book(*best_book);

                            check_shots_when_best_books_changes(&mut shots, &target);
                        }
                        else {
                            //debug!("Ignoring non-BestBook command: {:?}", cmd);
                        }
                    }
                    None => {
                        error!("BncCommand spot channel is None");
                        break;
                    }
                }
            }
            // bnc_command = perp_rx.recv() => {
            //     //debug!("BncCommand: {:?}", bnc_command);
            //     match  bnc_command {
            //         Some(cmd) => {
            //             if let BncCommand::BestBook(best_book) = cmd {
            
            //                 tr_date_tx.send(terminal_ui::TerminalData::BestBook(best_book.clone())).await.map_err(|e| error!("Error sending perp to terminal_ui: {:?}", e)).ok();
            //                 match best_book.market_type {
            //                     MarketType::Spot => {
            //                         spot = best_book;
            //                     }
            //                     MarketType::Perpetual => {
            //                         perp = best_book;
            //                     }
            //                 }

            //                 if let Some(shot) = &current_shot {
            //                     let (spot_pnl, perp_pnl) = shot.calc_pnl(&spot, &perp);
            //                     //debug!("Spot PnL: {} Perp PnL: {}", spot_pnl, perp_pnl);
            //                     if spot_pnl >= dec!(0.01) && perp_pnl >= dec!(0.01) {
            //                         debug!("Closing profitable shot: {:?}", shot);
            //                         current_shot = None;
            //                     }
            //                 }
            //                 else {
            //                     if let Some(shot) = target.is_there_arbitrage(&spot, &perp) {
            //                         debug!("NEW Shot: {:?}", shot);
            //                         current_shot = Some(shot);
            //                     }
            //                 }
            //             }
            //         }
            //         None => {
            //             error!("BncCommand perp channel is None");
            //             break;
            //         }
            //     }
            // }
            // bnc_command = kucoin_rx.recv() => {
            //     //debug!("Kucoin BncCommand: {:?}", bnc_command);
            //     match  bnc_command {
            //         Some(cmd) => {
            //             if let MmCommand::BestBook(best_book) = cmd {
            //                 charming_charts.add_best_book(&best_book);
            //                 tr_date_tx.send(terminal_ui::TerminalData::BestBook(best_book.clone())).await.map_err(|e| error!("Error sending perp to terminal_ui: {:?}", e)).ok();
            //                 match best_book.market_type {
            //                     MarketType::Spot => {
            //                         market_bb = best_book;
            //                         //debug!("Spot Bid: {} WMid: {} Ask: {}", spot.bid_price(), spot.weighted_mid_price(), spot.ask_price());
            //                     }
            //                     MarketType::Perpetual => {
            //                         perp = best_book;
            //                         //debug!("Perp Bid: {} WMid: {} Ask: {}", perp.bid_price(), perp.weighted_mid_price(), perp.ask_price());
            //                     }
            //                 }

            //                 if let Some(shot) = &current_shot {
            //                     let (spot_pnl, perp_pnl) = shot.calc_pnl(&market_bb, &perp);
            //                     //debug!("Spot PnL: {} Perp PnL: {}", spot_pnl, perp_pnl);
            //                     if spot_pnl >= dec!(0.01) && perp_pnl >= dec!(0.01) {
            //                         debug!("Closing profitable shot: {:?}", shot);
            //                         current_shot = None;
            //                     }
            //                 }
            //                 else {
            //                     if let Some(shot) = target.is_there_arbitrage(&market_bb, &perp) {
            //                         debug!("NEW Shot: {:?}", shot);
            //                         current_shot = Some(shot);
            //                     }
            //                 }
            //             }
            //         }
            //         None => {
            //             error!("BncCommand kucoin channel is None");
            //             break;
            //         }
            //     }
            // }
            mexc_command = mexc_rx.recv() => {
                //debug!("Mexc BncCommand: {:?}", bnc_command);
                match mexc_command {
                    Some(cmd) => {
                        match cmd {
                            MmCommand::BestBook(best_book)=>{
                                if !no_tui {
                                    tr_date_tx.send(terminal_ui::TerminalData::BestBook(*best_book.clone())).await.map_err(|e|error!("Error sending perp to terminal_ui: {:?}",e)).ok();
                                }
                                target.new_best_book(*best_book);
                                check_shots_when_best_books_changes(&mut shots, &target);
                            }
                            MmCommand::IntervalTick => {
                                // check if it is still worh waiting for orders to fill
                            },
                            MmCommand::OrderInfo(order_update) => {
                                debug!("Order update: {:?}", order_update);

                                target.handle_current_position_updates_with_filled(&order_update);

                                if let Some(shot) = shots.iter_mut().filter(|shot| shot.market() == &target.market).find(|shot| {
                                    shot.is_shot_order_update(&order_update)
                                }) { shot.handle_order_update(&order_update); }

                                // save in db
                                let db_clone = db.clone();
                                tokio::spawn(async move {
                                    let mut ou_model: mm_order::ActiveModel = mm_order::ActiveModel::from(*order_update);
                                    ou_model.market_info_id = sea_orm::Set(market_info_db_id);
                                    ou_model.insert(&*db_clone).await.map_err(|e| error!("db.insert order_update error: {:?}", e)).ok();
                                });
                            },
                            MmCommand::OrderFilled(_filled) => {
                                //debug!("Order filled: {:?}", filled);
                            },
                            MmCommand::DoneWaitingForSecondFill => todo!("unused"),
                            MmCommand::BidsAsks(_limit_order_book) => {

                            },
                            MmCommand::PositionBalance(balances) => {
                                debug!("Position balances: {:?}", balances);
                            },
                            MmCommand::PlacingError(error) => {
                                if let Some(shot) = shots.iter_mut().filter(|shot| shot.market() == &target.market).find(|shot| {
                                    shot.is_shot_order_update(&error.order)
                                }) { shot.handle_failed_placing(error); }

                            }
                            MmCommand::OrderCancelResult(error) => {
                                if let Some(shot) = shots.iter_mut().filter(|shot| shot.market() == &target.market).find(|shot| {
                                    shot.is_matching_client_order_id(&error.cancel.client_order_id)
                                }) { shot.handle_failed_cancel(error); }
                            }
                        }
                    }
                    None => {
                        error!("BncCommand Mexc channel is None");
                        break;
                    }
                }
            }
            order_update_event = event_receiver.recv() => {
                info!("CombinedOrderUpdateEvent: {:?}", order_update_event);
                match  order_update_event {
                    Some(_order_update_event) => {
                        //strategy.handle_event(order_update_event.into());
                    }
                    None => {
                        error!("CombinedOrderUpdateEvent is None");
                        break;
                    }
                }
            }
            // result = &mut bnc_spot_thread => {
            //     match result {
            //         Ok(msg) => info!("bnc_spot_thread finished: {:?}", msg),
            //         Err(e) => error!("bnc_spot_thread error: {:?}", e),
            //     }
            //     // if perp_thread.is_finished() {
            //     //     info!("perp_thread is finished too");
            //     //     break;
            //     // }
            // }
            result = &mut bnc_perp_thread => {
                match result {
                    Ok(msg) => info!("bnc_fut_thread finished: {:?}", msg),
                    Err(e) => error!("bnc_fut_thread error: {:?}", e),
                }
                // if perp_thread.is_finished() {
                //     info!("perp_thread is finished too");
                //     break;
                // }
            }
            // result = &mut kucoin_thread => {
            //     match result {
            //         Ok(msg) => info!("kucoin_thread finished: {:?}", msg),
            //         Err(e) => error!("kucoin_thread error: {:?}", e),
            //     }
            // }
            result = &mut mexc_thread => {
                match result {
                    Ok(msg) => info!("mexc_thread finished: {:?}", msg),
                    Err(e) => error!("mexc_thread error: {:?}", e),
                }
            }
            result = &mut mexc_user_thread => {
                match result {
                    Ok(msg) => info!("mexc_user_thread finished: {:?}", msg),
                    Err(e) => error!("mexc_user_thread error: {:?}", e),
                }
            }
        }
    }

    Ok(())
}

pub fn check_shots_when_best_books_changes(shots: &mut Vec<shot::Shot>, target: &shot::TargetMarkets) {

    for shot in shots.iter_mut() {
        shot.handle_best_book_change(target);

        // let pnl = shot.calc_shot_order_pnl_maker(&target.current_bb);
        // debug!("{:?} PnL: {} shot avg: {} -> {} current diff: {} -> {}", shot.status(), pnl,
        //     shot.avg_diff, target.markets_diff_avg(), shot.current_diff, target.current_diff());

        // // TODO decide on how to handle pnl
        // if pnl >= dec!(0.01) {
        //     //debug!("Closing profitable shot: {:?}", shot);
        //     //shot.change_status(shot::ShotStatus::Completed);
        //     //shot.close_any_open_positions();
        // }
    }

    // clean up completed shots
    shots.retain(|shot| !shot.is_completed());

    if shots.is_empty()
        && let Some(shot) = target.is_there_wmid_arbitrage() {
            let (id1, id2) = shot.client_order_ids();
            debug!("NEW Shot {:?}: {:?}/{:?} %{:.2} kalman: {:.2}", shot.shot_side(), id1.unwrap_or_default(), id2.unwrap_or_default(),
            shot.calc_percent_current_diff_of_avg_diff().unwrap_or_default(),
            target.kalman_zscore()
        );
            shots.push(shot);
        }
}
