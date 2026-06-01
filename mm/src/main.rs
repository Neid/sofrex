//! Sofrex demo binary.
//!
//! Connects to the live Binance USD-M perpetual book-ticker stream and runs the
//! classic Avellaneda-Stoikov market-making model on it, printing the quotes the
//! model would post. It is strictly read-only: no credentials are used and no
//! orders are ever sent. Order routing is wired to an in-memory fake exchange so
//! the full strategy data path exercises end to end without touching a venue.

use rust_decimal_macros::dec;
use tokio::sync::{mpsc, watch};
use tokio::{signal, time};
use tracing::{error, info};

use mm::bnc::bnc_streams::BncStreams;
use mm::bnc::strategy_market_btcusdc;
use mm::common_test::{account_information, FakeHftCommunication};
use mm::ingress::NoopExchangeStreams;
use mm::model::{AvailableExchange, AvailableMarket, Cli, ExchangeStreams, MmCommand, StrategyComm};
use mm::strategy::avellaneda_stoikov::AvellanedaStoikov;
use mm::strategy::simple::StrategyData;
use mm::strategy::{StrategyAction, StrategyCalc};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    rustls::crypto::aws_lc_rs::default_provider()
        .install_default()
        .ok();
    dotenv::dotenv().ok();

    tracing_subscriber::fmt()
        .with_target(false)
        .with_env_filter("mm=info")
        .init();

    let market = strategy_market_btcusdc();
    info!(
        "Sofrex demo: Avellaneda-Stoikov on Binance spot {} (read-only, no orders are placed)",
        market.name
    );

    // Read-only wiring. The strategy expects an exchange to route orders to; we
    // hand it a fake backed by an in-memory SQLite database so nothing leaves the
    // process. CLI is built as a literal so the demo runs with no arguments.
    let cli = Cli {
        no_user_stream: true,
        save_to_db: false,
        exchange: AvailableExchange::BNC,
        market: AvailableMarket::BTCUSDC,
    };
    let (command_sender, _command_receiver) = mpsc::channel::<MmCommand>(100);
    let exchange_api = Box::new(FakeHftCommunication::new().await?);
    let str_comm = StrategyComm {
        command_sender,
        exchange_api,
        exchange_stream: Box::new(NoopExchangeStreams),
        post_only: true,
        market: market.clone(),
        cli,
    };
    let sdata = StrategyData::new(str_comm, Box::new(account_information()), dec!(5), Some(dec!(150)));

    // Live Binance perpetual book stream. Updates arrive as MmCommand::BestBook.
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let (bnc_tx, mut bnc_rx) = mpsc::channel::<MmCommand>(100);
    let bnc_stream = BncStreams::new(shutdown_rx.clone(), bnc_tx);
    let _stream_thread = bnc_stream.subscribe_to_spots(&[market.clone()], false, false);

    // Seed the model with the first book we see.
    info!("Waiting for first book from Binance...");
    let first_book = loop {
        tokio::select! {
            _ = signal::ctrl_c() => { let _ = shutdown_tx.send(true); return Ok(()); }
            msg = bnc_rx.recv() => match msg {
                Some(MmCommand::BestBook(bb)) => break *bb,
                Some(_) => continue,
                None => anyhow::bail!("stream closed before first book"),
            },
        }
    };
    let mut strategy = AvellanedaStoikov::new(market.clone(), sdata, &first_book);
    let mut updates: u64 = 0;
    let mut report = time::interval(time::Duration::from_secs(5));

    loop {
        tokio::select! {
            _ = signal::ctrl_c() => {
                info!("shutting down");
                let _ = shutdown_tx.send(true);
                break;
            }
            _ = report.tick() => {
                // Ask the model for the quote it would post given the book and
                // volatility seen so far. Early on it returns None while the
                // volatility estimates warm up.
                match strategy.calculate_action() {
                    StrategyAction::Make(bid, ask) => info!(
                        "quote bid {} x {}  ask {} x {}  (position={} pnl={}, {} book updates)",
                        bid.price, bid.size, ask.price, ask.size,
                        strategy.current_position(), strategy.current_pnl(), updates
                    ),
                    _ => info!("warming up volatility estimates... ({} book updates)", updates),
                }
            }
            msg = bnc_rx.recv() => match msg {
                Some(MmCommand::BestBook(bb)) => {
                    updates += 1;
                    let _ = strategy.update_best_book(&bb);
                }
                Some(_) => {}
                None => { error!("Binance stream closed"); break; }
            },
        }
    }

    Ok(())
}
