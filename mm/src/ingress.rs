use std::sync::{Arc, atomic::{AtomicBool, Ordering}};
use std::time::Duration;

use crossbeam_channel::Receiver;
use tokio::sync::{mpsc, watch};
use tracing::debug;

use crate::model::{BestBook, MmCommand, StrategyMarket};

/// A no-op [`crate::model::ExchangeStreams`] implementation used when the real
/// market-data streams run as blocking std threads.  All methods return tasks
/// that pend forever so the main event-loop select arms remain enabled without
/// triggering a break.
pub struct NoopExchangeStreams;

impl crate::model::ExchangeStreams for NoopExchangeStreams {
    fn new(_shutdown: watch::Receiver<bool>, _sender: mpsc::Sender<MmCommand>) -> Self {
        Self
    }
    fn start_user_stream(&self) -> tokio::task::JoinHandle<()> {
        tokio::spawn(std::future::pending())
    }
    fn subscribe_to_spots(
        &self,
        _market: &[StrategyMarket],
        _include_trade_stream: bool,
        _include_book_depth: bool,
    ) -> tokio::task::JoinHandle<anyhow::Result<()>> {
        tokio::spawn(std::future::pending())
    }
    fn subscribe_to_perpetuals(
        &self,
        _market: &[StrategyMarket],
        _include_trade_stream: bool,
        _include_book_depth: bool,
    ) -> tokio::task::JoinHandle<anyhow::Result<()>> {
        tokio::spawn(std::future::pending())
    }
}

/// Spawn the ingress worker thread.
///
/// Receives [`MmCommand`]s from one or two crossbeam channels (MEXC and/or
/// Binance), coalesces back-to-back [`MmCommand::BestBook`] ticks into a single
/// forwarded tick (only the latest survives a burst), and forwards everything
/// else to the strategy tokio channel immediately.
///
/// The thread exits when `shutdown` is set or when all sender halves disconnect.
pub fn start_ingress_worker(
    mexc_rx: Option<Receiver<MmCommand>>,
    bnc_rx: Option<Receiver<MmCommand>>,
    strategy_tx: mpsc::Sender<MmCommand>,
    shutdown: Arc<AtomicBool>,
    market_name: String,
) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        let mut sel = crossbeam_channel::Select::new();
        let mexc_idx = mexc_rx.as_ref().map(|r| sel.recv(r));
        let bnc_idx = bnc_rx.as_ref().map(|r| sel.recv(r));

        loop {
            if shutdown.load(Ordering::Relaxed) {
                break;
            }

            let oper = match sel.select_timeout(Duration::from_millis(200)) {
                Ok(o) => o,
                Err(_) => continue,
            };

            let idx = oper.index();

            if Some(idx) == mexc_idx {
                let rx = mexc_rx.as_ref().unwrap();
                let first = match oper.recv(rx) {
                    Ok(m) => m,
                    Err(_) => break,
                };
                drain_and_forward("MEXC", first, rx, &strategy_tx, &market_name);
            } else if Some(idx) == bnc_idx {
                let rx = bnc_rx.as_ref().unwrap();
                let first = match oper.recv(rx) {
                    Ok(m) => m,
                    Err(_) => break,
                };
                drain_and_forward("BNC", first, rx, &strategy_tx, &market_name);
            }
        }

        debug!("Ingress worker exiting");
    })
}

fn drain_and_forward(
    label: &str,
    first: MmCommand,
    rx: &Receiver<MmCommand>,
    strategy_tx: &mpsc::Sender<MmCommand>,
    market_name: &str,
) {
    let mut latest_bbo: Option<Box<BestBook>> = None;
    let mut bbo_count = 0usize;
    let mut non_bbo: Vec<MmCommand> = vec![];

    collect_msg(first, &mut latest_bbo, &mut bbo_count, &mut non_bbo, market_name);

    loop {
        match rx.try_recv() {
            Ok(m) => collect_msg(m, &mut latest_bbo, &mut bbo_count, &mut non_bbo, market_name),
            Err(_) => break,
        }
    }

    if bbo_count > 20 {
        debug!("{} BBO burst: {} ticks drained", label, bbo_count);
    }

    for msg in non_bbo {
        if strategy_tx.blocking_send(msg).is_err() {
            return;
        }
    }
    if let Some(bb) = latest_bbo {
        strategy_tx.blocking_send(MmCommand::BestBook(bb)).ok();
    }
}

fn collect_msg(
    msg: MmCommand,
    latest_bbo: &mut Option<Box<BestBook>>,
    bbo_count: &mut usize,
    non_bbo: &mut Vec<MmCommand>,
    market_name: &str,
) {
    if let MmCommand::BestBook(bb) = msg {
        *latest_bbo = Some(bb);
        *bbo_count += 1;
    } else if let MmCommand::OrderInfo(ref o) = msg {
        if o.market_name != market_name {
            debug!("Ingress: dropping OrderInfo for {} (running {})", o.market_name, market_name);
            return;
        }
        non_bbo.push(msg);
    } else {
        non_bbo.push(msg);
    }
}
