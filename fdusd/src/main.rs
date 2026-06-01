use std::time::Duration;
use std::env;
use dotenv::dotenv;

use crossterm::event::{Event, KeyCode};
use futures::StreamExt;
use tokio::sync::watch::Receiver;
use tokio::{sync::watch, signal};
use tracing::{Level, debug, info, error};


pub mod db;
pub mod model;
pub mod terminal_ui;
pub mod arbt;
pub mod involved;
pub mod event_handler;

use model::{MarketBestSet, Profits};
use involved::Involved;


#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dotenv()?;

    //log4rs::init_file("log4rs.yaml", Default::default()).unwrap();

    // initialize tracing
    let file_appender = tracing_appender::rolling::daily("logs/", "tracing.log");
    let (non_blocking, _guard) = tracing_appender::non_blocking(file_appender);
    tracing_subscriber::fmt()
        .with_writer(non_blocking)
        .with_file(true)
        .with_line_number(true)
        .with_thread_ids(true)
        //.with_thread_names(true)
        .with_max_level(Level::DEBUG)
        .with_env_filter("mm=debug,fdusd=debug")
        .init();

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let involved = Involved::new(shutdown_rx).await?;

    let args: Vec<String> = env::args().collect();
    if args.len() == 2 && args[1] == "--no-tui" {
        let mut handler = involved.bnc_event_handler().await;

        loop {
            tokio::select! {
                _ = signal::ctrl_c() => {
                    info!("ctrl-c received, shutting down");
                    shutdown_tx.send(true).ok();
                }
                _ = shutdown_tx.closed() => {
                    info!("shutdown completed");
                    break;
                }
                msg = &mut handler, if !handler.is_finished()  => {
                    if let Err(e) = msg {
                        error!("involved.bnc_event_handler error: {:?}", e);
                        if shutdown_tx.send(true).is_err() {
                            break;
                        }
                        //drop(involved.bnc_action.shutdown_rx);
                    }
                }
            }
        }
    }
    else {
        let balances = involved.balances();
        let market_best_set_rx = involved.best_set_rx();

        let mut handler = involved.bnc_event_handler().await;


        let mut terminal_handler = tokio::spawn(async move {
            terminal_loop(balances, market_best_set_rx).await
        });

        loop {
            tokio::select! {
                _ = signal::ctrl_c() => {
                    info!("ctrl-c received, shutting down");
                    shutdown_tx.send(true).ok();
                    break;
                }
                _ = shutdown_tx.closed() => {
                    info!("shutdown completed");
                    break;
                }
                msg = &mut handler, if !handler.is_finished() => {
                    if let Err(e) = msg {
                        error!("involved.bnc_event_handler error: {:?}", e);
                        if shutdown_tx.send(true).is_err() {
                            break;
                        }
                        //drop(involved.bnc_action.shutdown_rx);
                    }
                }
                msg = &mut terminal_handler, if !terminal_handler.is_finished() => {
                    info!("terminal_handler finished: {:?}", msg);
                    shutdown_tx.send(true).ok();
                }
            }
        }
    }

    Ok(())
}

async fn terminal_loop(
    balances: std::sync::Arc<std::sync::RwLock<binance::rest_model::AccountInformation>>,
    mut market_best_set_rx: Receiver<MarketBestSet>
) -> anyhow::Result<()> {

    let mut profits = Profits::default();
    let mut terminal = terminal_ui::TerminalUi::start()?;
    let mut interval = tokio::time::interval(Duration::from_millis(250));

    let mut market_best_set: MarketBestSet = market_best_set_rx.borrow_and_update().to_owned();

    loop {
        tokio::select! {
            _ = interval.tick() => {
                //let start = Instant::now();
                terminal.draw(&balances, &profits, &market_best_set)?;
                //let duration = start.elapsed();
                //debug!("terminal draw time micros: {:?}\r", duration.as_micros());
            }
            set = market_best_set_rx.changed() => {   // receive EVERY market best set
                match set {
                    Ok(_) => {
                        market_best_set = market_best_set_rx.borrow_and_update().to_owned();
                        profits.add_profits(&market_best_set);
                        //profits.add_profits(&*market_best_set_rx.borrow_and_update());
                        //terminal.draw(&balances, &profits)?;
                    },
                    Err(e) => {
                        error!("market_best_set_rx error (watch channel Sender is dropped): {:?}", e);
                        break
                    }
                }
            }
            event = terminal.reader.next() => {
                //debug!("event received from crossterminal: {:?}", event);
                if let Some(Ok(event)) = event {
        
                    if let Event::Key(key) = event {
                        if key.modifiers == crossterm::event::KeyModifiers::CONTROL {
                            if let KeyCode::Char('c') = key.code {
                                debug!("terminal ctrl-c received");
                                terminal.stop()?;
                                break;
                            }
                        }
                        match key.code {
                            KeyCode::Char('q') => {
                                debug!("terminal q received");
                                terminal.stop()?;
                                break;
                            },
                            KeyCode::Down => debug!("DOWN received"),
                            KeyCode::Up => debug!("UP received"),
                            _ => {}
                        }
                    }
                }
            }
        }
    }

    Ok(())
}
