// Run with: cargo test -p mm --features integration --test bitget_integration -- --ignored --nocapture

use std::sync::{Arc, atomic::{AtomicBool, Ordering}};

use rustls;

use mm::bitget::{BitgetApi, BitgetApiBlocking, BitgetApiSettings, BitgetStreams};
use mm::bitget::model::{
    strategy_market_bitget_spot_btcusdt,
    strategy_market_bitget_perp_btcusdt,
};
use mm::model::{
    BlockingExchangeStreams, ExchangeCommunication, ExchangeStreams, MarketType,
    MmCommand, MmOrder, MmOrderCancel, StrategyOrderStatus, StrategyOrderType, StrategySide,
};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use tracing::debug;

fn init_tracing() {
    let _ = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .with_test_writer()
        .try_init();
}

fn install_crypto_provider() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
}

// ── BitgetApiBlocking ─────────────────────────────────────────────────────────

#[test]
#[ignore = "requires live network"]
fn test_blocking_get_best_book_spot_btcusdt() {
    init_tracing();
    let api    = BitgetApiBlocking::new(BitgetApiSettings::default());
    let market = strategy_market_bitget_spot_btcusdt();
    let book   = api.get_best_book(&market).expect("get_best_book failed");
    debug!(
        "Blocking spot BTCUSDT — bid: {} (qty {}), ask: {} (qty {}), server_time: {}",
        book.bid_price(), book.bid_quantity(),
        book.ask_price(), book.ask_quantity(),
        book.server_time,
    );
    assert!(book.bid_price() > dec!(0));
    assert!(book.ask_price() > book.bid_price());
}

#[test]
#[ignore = "requires live network"]
fn test_blocking_get_best_book_futures_btcusdt() {
    init_tracing();
    let api    = BitgetApiBlocking::new(BitgetApiSettings::default());
    let market = strategy_market_bitget_perp_btcusdt();
    let book   = api.get_best_book(&market).expect("get_best_book failed");
    debug!(
        "Blocking futures BTCUSDT — bid: {} (qty {}), ask: {} (qty {}), server_time: {}",
        book.bid_price(), book.bid_quantity(),
        book.ask_price(), book.ask_quantity(),
        book.server_time,
    );
    assert!(book.bid_price() > dec!(0));
    assert!(book.ask_price() > book.bid_price());
}

// ── BitgetApi (async) ─────────────────────────────────────────────────────────

#[tokio::test]
#[ignore = "requires live network"]
async fn test_async_get_best_book_spot_btcusdt() {
    init_tracing();
    let (tx, _rx) = tokio::sync::mpsc::channel(10);
    let api    = BitgetApi::new_unauthenticated(MarketType::Spot, tx).await;
    let market = strategy_market_bitget_spot_btcusdt();
    let book   = api.get_best_book(&market).await.expect("get_best_book JoinHandle failed").expect("get_best_book failed");
    debug!(
        "Async spot BTCUSDT — bid: {} (qty {}), ask: {} (qty {}), server_time: {}",
        book.bid_price(), book.bid_quantity(),
        book.ask_price(), book.ask_quantity(),
        book.server_time,
    );
    assert!(book.bid_price() > dec!(0));
    assert!(book.ask_price() > book.bid_price());
}

#[tokio::test]
#[ignore = "requires live network"]
async fn test_async_get_best_book_futures_btcusdt() {
    init_tracing();
    let (tx, _rx) = tokio::sync::mpsc::channel(10);
    let api    = BitgetApi::new_unauthenticated(MarketType::Perpetual, tx).await;
    let market = strategy_market_bitget_perp_btcusdt();
    let book   = api.get_best_book(&market).await.expect("get_best_book JoinHandle failed").expect("get_best_book failed");
    debug!(
        "Async futures BTCUSDT — bid: {} (qty {}), ask: {} (qty {}), server_time: {}",
        book.bid_price(), book.bid_quantity(),
        book.ask_price(), book.ask_quantity(),
        book.server_time,
    );
    assert!(book.bid_price() > dec!(0));
    assert!(book.ask_price() > book.bid_price());
}

// ── WebSocket stream ──────────────────────────────────────────────────────────

/// Connect to the live Bitget public SBE WebSocket for BTCUSDT futures, collect
/// BBO and trade messages for 5 seconds, then signal shutdown.
/// No credentials required — SBE feed is public.
#[test]
#[ignore = "requires live network"]
fn test_stream_futures_btcusdt_3s() {
    init_tracing();
    install_crypto_provider();
    let market   = strategy_market_bitget_perp_btcusdt();
    let (tx, rx) = crossbeam_channel::bounded::<MmCommand>(256);
    let shutdown = Arc::new(AtomicBool::new(false));

    BitgetStreams::start_stream_thread(&market, tx, shutdown.clone());

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    let mut count = 0usize;
    while std::time::Instant::now() < deadline {
        match rx.recv_timeout(std::time::Duration::from_millis(200)) {
            Ok(cmd) => {
                match &cmd {
                    MmCommand::BestBook(book) => debug!(
                        "BBO BTCUSDT futures — bid: {}/{} ask: {}/{} server_time: {}",
                        book.bid_price(), book.bid_quantity(), book.ask_price(), book.ask_quantity(),book.server_time,
                    ),
                    MmCommand::OrderFilled(trade) => debug!(
                        "Trade BTCUSDT futures — price: {} size: {} side: {:?}",
                        trade.price, trade.size, trade.side,
                    ),
                    other => debug!("Stream cmd: {:?}", other),
                }
                count += 1;
            }
            Err(_) => {}
        }
    }
    shutdown.store(true, Ordering::Relaxed);
    debug!("Stream test done — received {} messages in 5 s", count);
    assert!(count > 0, "expected at least one message from the live stream");
}

// ── Private WebSocket user stream ────────────────────────────────────────────

/// Connect to the live Bitget v2 private WebSocket using credentials from .env,
/// wait up to 10 seconds for any push (account snapshot is delivered on
/// subscription), log every command received, then assert at least one arrived.
#[tokio::test]
#[ignore = "requires live network and BITGET_API_{KEY,SECRET,PASSPHRASE} env vars"]
async fn test_private_user_stream_10s() {
    init_tracing();
    install_crypto_provider();
    let _ = dotenv::dotenv();

    if std::env::var("BITGET_API_KEY").is_err() {
        println!("Skipping: BITGET_API_KEY not set");
        return;
    }

    let (tx, mut rx) = tokio::sync::mpsc::channel::<MmCommand>(256);
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);

    let streams = BitgetStreams::new(shutdown_rx, tx);
    let _handle = streams.start_user_stream();

    let deadline = std::time::Duration::from_secs(10);
    let mut count = 0usize;

    let _ = tokio::time::timeout(deadline, async {
        while let Some(cmd) = rx.recv().await {
            match &cmd {
                MmCommand::PositionBalance(balances) => {
                    debug!("Private stream — PositionBalance: {} coin(s)", balances.len());
                    for b in balances.iter() {
                        debug!("  coin: {}  available: {}", b.name, b.position);
                    }
                }
                MmCommand::OrderInfo(order) => {
                    debug!(
                        "Private stream — OrderInfo: {} {:?} {} @ {} qty={} status={:?}",
                        order.market_name, order.side, order.order_id,
                        order.price, order.size, order.status,
                    );
                }
                MmCommand::OrderFilled(trade) => {
                    debug!(
                        "Private stream — OrderFilled: {} id={} price={} size={} side={:?} maker={}",
                        trade.market_name, trade.id, trade.price, trade.size,
                        trade.side, trade.is_buyer_maker,
                    );
                }
                other => {
                    debug!("Private stream — cmd: {:?}", other);
                }
            }
            count += 1;
        }
    }).await;

    let _ = shutdown_tx.send(true);
    debug!("Private stream test done — received {} command(s) in 10 s", count);
    assert!(count > 0, "expected at least one push from the private stream (account snapshot)");
}

// ── WS limit order: place far from market, wait for ack, cancel ──────────────

/// Connect to the public SBE stream to get current BTCUSDT pricing, then
/// connect to the private WS, wait for account balance, and — if USDT balance
/// ≥ 10 — place a limit buy far below market (~80 % of bid), wait for the
/// order live confirmation, wait 2 s, cancel it, then wait for the cancel ack.
#[tokio::test]
#[ignore = "requires live network and BITGET_API_{KEY,SECRET,PASSPHRASE}; places and immediately cancels a real futures order"]
async fn test_ws_limit_order_place_and_cancel() {
    init_tracing();
    install_crypto_provider();
    let _ = dotenv::dotenv();

    if std::env::var("BITGET_API_KEY").is_err() {
        println!("Skipping: BITGET_API_KEY not set");
        return;
    }

    let market = strategy_market_bitget_perp_btcusdt();

    // ── Step 1: get current best price from public SBE stream ─────────────────
    let (sbe_tx, sbe_rx) = crossbeam_channel::bounded::<MmCommand>(256);
    let sbe_shutdown = Arc::new(AtomicBool::new(false));
    BitgetStreams::start_stream_thread(&market, sbe_tx, sbe_shutdown.clone());

    let current_book = loop {
        match sbe_rx.recv_timeout(std::time::Duration::from_secs(10)) {
            Ok(MmCommand::BestBook(book)) => break book,
            Ok(_) => continue,
            Err(_) => panic!("timed out waiting for BBO from SBE stream"),
        }
    };
    let bid = current_book.bid_price();
    let ask = current_book.ask_price();
    debug!("Current BTCUSDT futures — bid: {} ask: {}", bid, ask);
    sbe_shutdown.store(true, Ordering::Relaxed);

    // ── Step 2: connect to private WS ─────────────────────────────────────────
    let (tx, mut rx) = tokio::sync::mpsc::channel::<MmCommand>(256);
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let streams = BitgetStreams::new(shutdown_rx, tx);
    let _handle = streams.start_user_stream();

    // ── Step 3: wait for account balance snapshot ─────────────────────────────
    let usdt_balance = tokio::time::timeout(std::time::Duration::from_secs(15), async {
        while let Some(cmd) = rx.recv().await {
            if let MmCommand::PositionBalance(balances) = cmd {
                for b in balances.iter() {
                    debug!("Account balance — {}: {}", b.name, b.position);
                }
                for b in balances.iter() {
                    if b.name == "USDT" {
                        return b.position;
                    }
                }
            }
        }
        Decimal::ZERO
    })
    .await
    .expect("timed out waiting for account balance");

    debug!("USDT available: {}", usdt_balance);
    if usdt_balance < dec!(10) {
        debug!("Insufficient balance ({} USDT) — skipping order placement", usdt_balance);
        let _ = shutdown_tx.send(true);
        return;
    }

    // ── Step 4: place a limit buy far below market (≈ 80 % of bid) ───────────
    let order_price = (bid * dec!(0.8)).round_dp(1);
    let order_size  = dec!(0.001); // 0.001 BTC ≈ $100 notional at $100 k
    let client_oid  = format!("tc{}", chrono::Utc::now().timestamp_millis());

    debug!(
        "Placing limit buy — instId: BTCUSDT  price: {}  size: {}  clientOid: {}",
        order_price, order_size, client_oid
    );
    streams.ws_place_order(&MmOrder {
        market_name:      "BTCUSDT".to_string(),
        side:             StrategySide::Buy,
        order_type:       StrategyOrderType::Limit,
        price:            order_price,
        size:             order_size,
        client_order_id:  Some(client_oid.clone()),
        ..Default::default()
    });

    // ── Step 5: wait for order live confirmation, capture server order_id ─────
    let server_order_id = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while let Some(cmd) = rx.recv().await {
            if let MmCommand::OrderInfo(o) = cmd {
                debug!(
                    "OrderInfo — id: {}  clientOid: {:?}  status: {:?}  price: {}",
                    o.order_id, o.client_order_id, o.status, o.price
                );
                // Match by clientOid or accept any live BTCUSDT order
                let is_ours = o.client_order_id.as_deref() == Some(client_oid.as_str())
                    || (o.market_name == "BTCUSDT"
                        && matches!(o.status, StrategyOrderStatus::New));
                if is_ours {
                    return o.order_id.clone();
                }
            }
        }
        panic!("channel closed before order confirmation");
    })
    .await
    .expect("timed out waiting for order live confirmation");

    debug!("Order live — server id: {}", server_order_id);

    // ── Step 6: wait 2 s ──────────────────────────────────────────────────────
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;

    // ── Step 7: cancel the order ──────────────────────────────────────────────
    debug!("Cancelling order {}", server_order_id);
    streams.ws_cancel_order(&MmOrderCancel {
        market_name:      "BTCUSDT".to_string(),
        order_id:         server_order_id.clone(),
        client_order_id:  Some(client_oid.clone()),
    });

    // ── Step 8: wait for cancel confirmation ──────────────────────────────────
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while let Some(cmd) = rx.recv().await {
            if let MmCommand::OrderInfo(o) = cmd {
                debug!(
                    "OrderInfo — id: {}  status: {:?}",
                    o.order_id, o.status
                );
                if matches!(o.status, StrategyOrderStatus::Canceled) {
                    debug!("Order cancelled — test complete");
                    return;
                }
            }
        }
    })
    .await
    .expect("timed out waiting for cancel confirmation");

    let _ = shutdown_tx.send(true);
}

// ── WS market order round-trip: buy → fill → sell → fill, log PnL ────────────

/// Connect to the public SBE stream for current pricing, connect to the private
/// WS, wait for account balance, then place a small market buy (0.001 BTC),
/// wait for the fill, wait 2 s, place an equal market sell to flatten the
/// position, wait for that fill, then compute and log realised PnL and fees.
#[tokio::test]
#[ignore = "requires live network and BITGET_API_{KEY,SECRET,PASSPHRASE}; executes real market orders"]
async fn test_ws_market_order_round_trip() {
    init_tracing();
    install_crypto_provider();
    let _ = dotenv::dotenv();

    if std::env::var("BITGET_API_KEY").is_err() {
        println!("Skipping: BITGET_API_KEY not set");
        return;
    }

    let market = strategy_market_bitget_perp_btcusdt();

    // ── Step 1: get current best price from public SBE stream ─────────────────
    let (sbe_tx, sbe_rx) = crossbeam_channel::bounded::<MmCommand>(256);
    let sbe_shutdown = Arc::new(AtomicBool::new(false));
    BitgetStreams::start_stream_thread(&market, sbe_tx, sbe_shutdown.clone());

    let current_book = loop {
        match sbe_rx.recv_timeout(std::time::Duration::from_secs(10)) {
            Ok(MmCommand::BestBook(book)) => break book,
            Ok(_) => continue,
            Err(_) => panic!("timed out waiting for BBO from SBE stream"),
        }
    };
    let bid = current_book.bid_price();
    let ask = current_book.ask_price();
    debug!("Current BTCUSDT futures — bid: {} ask: {}", bid, ask);
    sbe_shutdown.store(true, Ordering::Relaxed);

    // ── Step 2: connect to private WS ─────────────────────────────────────────
    let (tx, mut rx) = tokio::sync::mpsc::channel::<MmCommand>(256);
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let streams = BitgetStreams::new(shutdown_rx, tx);
    let _handle = streams.start_user_stream();

    // ── Step 3: wait for account balance snapshot ─────────────────────────────
    let usdt_balance = tokio::time::timeout(std::time::Duration::from_secs(15), async {
        while let Some(cmd) = rx.recv().await {
            if let MmCommand::PositionBalance(balances) = cmd {
                for b in balances.iter() {
                    debug!("Account balance — {}: {}", b.name, b.position);
                }
                for b in balances.iter() {
                    if b.name == "USDT" {
                        return b.position;
                    }
                }
            }
        }
        Decimal::ZERO
    })
    .await
    .expect("timed out waiting for account balance");

    debug!("USDT available: {}", usdt_balance);

    // Estimated notional at current ask ≈ ask * 0.001; require 2× for margin
    let order_size = dec!(0.001);
    let estimated_notional = ask * order_size;
    if usdt_balance < estimated_notional * dec!(2) {
        debug!(
            "Insufficient balance ({} USDT, need ~{}) — skipping",
            usdt_balance, estimated_notional * dec!(2)
        );
        let _ = shutdown_tx.send(true);
        return;
    }

    // ── Step 4: place market buy ───────────────────────────────────────────────
    let buy_client_oid = format!("tcb{}", chrono::Utc::now().timestamp_millis());
    debug!(
        "Placing market buy — size: {}  clientOid: {}",
        order_size, buy_client_oid
    );
    streams.ws_place_order(&MmOrder {
        market_name:     "BTCUSDT".to_string(),
        side:            StrategySide::Buy,
        order_type:      StrategyOrderType::Market,
        size:            order_size,
        price:           Decimal::ZERO, // market order — price ignored
        client_order_id: Some(buy_client_oid.clone()),
        ..Default::default()
    });

    // ── Step 5: wait for buy fill ─────────────────────────────────────────────
    let buy_fill = tokio::time::timeout(std::time::Duration::from_secs(15), async {
        while let Some(cmd) = rx.recv().await {
            match cmd {
                MmCommand::OrderInfo(o) => debug!(
                    "OrderInfo — id: {}  status: {:?}  side: {:?}",
                    o.order_id, o.status, o.side
                ),
                MmCommand::OrderFilled(t) => {
                    debug!(
                        "Fill — id: {}  side: {:?}  price: {}  size: {}  fee: {}  maker: {}",
                        t.id, t.side, t.price, t.size, t.fee, t.is_buyer_maker
                    );
                    if t.side == Some(StrategySide::Buy) {
                        return t;
                    }
                }
                _ => {}
            }
        }
        panic!("channel closed before buy fill");
    })
    .await
    .expect("timed out waiting for buy fill");

    debug!(
        "Buy filled — price: {}  size: {}  fee: {}",
        buy_fill.price, buy_fill.size, buy_fill.fee
    );

    // ── Step 6: wait 2 s ──────────────────────────────────────────────────────
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;

    // ── Step 7: place market sell to flatten ──────────────────────────────────
    let sell_client_oid = format!("tcs{}", chrono::Utc::now().timestamp_millis());
    debug!(
        "Placing market sell — size: {}  clientOid: {}",
        buy_fill.size, sell_client_oid
    );
    streams.ws_place_order(&MmOrder {
        market_name:     "BTCUSDT".to_string(),
        side:            StrategySide::Sell,
        order_type:      StrategyOrderType::Market,
        size:            buy_fill.size,
        price:           Decimal::ZERO,
        client_order_id: Some(sell_client_oid.clone()),
        ..Default::default()
    });

    // ── Step 8: wait for sell fill ────────────────────────────────────────────
    let sell_fill = tokio::time::timeout(std::time::Duration::from_secs(15), async {
        while let Some(cmd) = rx.recv().await {
            match cmd {
                MmCommand::OrderInfo(o) => debug!(
                    "OrderInfo — id: {}  status: {:?}  side: {:?}",
                    o.order_id, o.status, o.side
                ),
                MmCommand::OrderFilled(t) => {
                    debug!(
                        "Fill — id: {}  side: {:?}  price: {}  size: {}  fee: {}  maker: {}",
                        t.id, t.side, t.price, t.size, t.fee, t.is_buyer_maker
                    );
                    if t.side == Some(StrategySide::Sell) {
                        return t;
                    }
                }
                _ => {}
            }
        }
        panic!("channel closed before sell fill");
    })
    .await
    .expect("timed out waiting for sell fill");

    debug!(
        "Sell filled — price: {}  size: {}  fee: {}",
        sell_fill.price, sell_fill.size, sell_fill.fee
    );

    // ── Step 9: calculate and log PnL & fees ──────────────────────────────────
    let size         = buy_fill.size.min(sell_fill.size);
    let gross_pnl    = (sell_fill.price - buy_fill.price) * size;
    let total_fees   = buy_fill.fee + sell_fill.fee;
    let net_pnl      = gross_pnl - total_fees;
    let buy_currency  = buy_fill.fee_currency.as_deref().unwrap_or("?");
    let sell_currency = sell_fill.fee_currency.as_deref().unwrap_or("?");

    debug!("─── Round-trip PnL summary ───────────────────────────────");
    debug!("  Buy  price : {}  size: {}", buy_fill.price,  buy_fill.size);
    debug!("  Sell price : {}  size: {}", sell_fill.price, sell_fill.size);
    debug!("  Gross PnL  : {:.6} USDT", gross_pnl);
    debug!("  Buy fee    : {} {}", buy_fill.fee,  buy_currency);
    debug!("  Sell fee   : {} {}", sell_fill.fee, sell_currency);
    debug!("  Net PnL    : {:.6} USDT", net_pnl);
    debug!("─────────────────────────────────────────────────────────");

    let _ = shutdown_tx.send(true);
}

// ── Unauthenticated order placement ──────────────────────────────────────────

/// Send a place-order request with empty credentials. The server must reject it
/// with an authentication error, which arrives as MmCommand::PlacingError.
#[tokio::test]
#[ignore = "requires live network; intentionally sends a rejected order to Bitget"]
async fn test_place_order_no_auth_returns_error() {
    init_tracing();
    let (tx, mut rx) = tokio::sync::mpsc::channel::<MmCommand>(10);
    let api = BitgetApi::new_unauthenticated(MarketType::Spot, tx).await;

    let order = MmOrder {
        market_name: "BTCUSDT".to_string(),
        side:        StrategySide::Buy,
        order_type:  StrategyOrderType::Limit,
        size:        dec!(0.001),
        price:       dec!(1.0),
        ..Default::default()
    };

    api.send_order_request(order);

    let cmd = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        rx.recv(),
    )
    .await
    .expect("timed out waiting for error response from Bitget")
    .expect("command channel closed unexpectedly");

    debug!("Received after unauthenticated order: {:?}", cmd);
    assert!(
        matches!(cmd, MmCommand::PlacingError(_)),
        "expected PlacingError, got {:?}", cmd
    );
}
