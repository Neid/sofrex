use std::sync::{Arc, atomic::{AtomicBool, Ordering}};

use crossbeam_channel::Sender as CrossbeamSender;
use serde_json::value::RawValue;
use tracing::{debug, error, info};
use tungstenite::{connect as ws_connect, Message as WsMessage};

use crate::model::{
    Balance, BestBook, BlockingExchangeStreams, ExchangeCommunication, ExchangeDatabase,
    MarketType, MmCommand, MmOrder, MmOrderCancel, MmOrderCancelResult, MmOrderModify,
    MmPlacingOrderError, StrategyMarket, StrategySide,
};

pub mod model;
use model::*;

// ── Constants ─────────────────────────────────────────────────────────────────

const WS_URL: &str = "wss://api.hyperliquid.xyz/ws";
/// Heartbeat interval — server drops idle connections after 60 s.
const KEEPALIVE_SECS: u64 = 50;
const RECONNECT_BACKOFF_SECS: u64 = 2;

fn set_read_timeout(
    socket: &mut tungstenite::WebSocket<tungstenite::stream::MaybeTlsStream<std::net::TcpStream>>,
    dur: std::time::Duration,
) {
    use tungstenite::stream::MaybeTlsStream;
    let d = Some(dur);
    match socket.get_mut() {
        MaybeTlsStream::Plain(tcp)  => { let _ = tcp.set_read_timeout(d); }
        MaybeTlsStream::Rustls(tls) => { let _ = tls.get_ref().set_read_timeout(d); }
        _ => {}
    }
}

#[inline]
fn is_would_block(e: &tungstenite::Error) -> bool {
    matches!(e, tungstenite::Error::Io(io_err) if
        io_err.kind() == std::io::ErrorKind::WouldBlock ||
        io_err.kind() == std::io::ErrorKind::TimedOut)
}

// ── Stream thread ─────────────────────────────────────────────────────────────

/// Spawns a blocking `std::thread` that connects to the Hyperliquid public
/// WebSocket, subscribes to market data channels and (if `wallet` is set)
/// private user channels, then forwards decoded [`MmCommand`]s over `sender`.
///
/// **Market-data subscriptions** (always active):
/// - `bbo` → [`MmCommand::BestBook`]
/// - `trades` → [`MmCommand::OrderFilled`]
/// - `l2Book` → [`MmCommand::BidsAsks`]
/// - `activeAssetCtx` → [`MmCommand::BestBook`] (mid price update)
///
/// **Private subscriptions** (enabled when `HYPERLIQUID_WALLET` is set):
/// - `orderUpdates` → [`MmCommand::OrderInfo`]
/// - `userFills` → [`MmCommand::OrderFilled`]
/// - `userEvents` → fills/funding dispatched as above
/// - `clearinghouseState` → [`MmCommand::PositionBalance`]
///
/// Sends `{"method":"ping"}` keepalives every 50 s.  Reconnects automatically.
pub fn start_hyperliquid_stream_thread(
    market:           &StrategyMarket,
    sender:           CrossbeamSender<MmCommand>,
    shutdown:         Arc<AtomicBool>,
    wallet:           Option<String>,
    write_config:     Option<HplWriteConfig>,
    include_l2_book:  bool,
) -> std::thread::JoinHandle<anyhow::Result<()>> {
    let coin        = market.base.clone();
    let market_name: Arc<str> = Arc::from(market.name_clone().as_str());
    let market_type = market.market_type;

    std::thread::spawn(move || {
        // Initialise the write-path state (if credentials were provided).
        let mut ws_write: Option<HplWsState> = write_config.map(|cfg| HplWsState {
            signer:        cfg.signer,
            vault_address: cfg.vault_address,
            coin_to_meta:  cfg.coin_to_meta,
            cmd_rx:        cfg.cmd_rx,
            req_id:          0u32,
            last_nonce:      0u64,
            pending_places:  HashMap::new(),
            pending_cancels: HashMap::new(),
            cloid_translation: HashMap::new(),
        });

        // ── Build subscription messages ───────────────────────────────────────
        // l2Book is the heaviest channel (full ladder updated every few ms);
        // consumers that only need BBO can opt out via `include_l2_book=false`
        // to save the bandwidth + JSON-parse cost.
        let mut subscriptions: Vec<String> = vec![
            serde_json::to_string(&Subscribe::bbo(coin.clone()))?,
            serde_json::to_string(&Subscribe::trades(coin.clone()))?,
            serde_json::to_string(&Subscribe::active_asset_ctx(coin.clone()))?,
        ];
        if include_l2_book {
            subscriptions.push(serde_json::to_string(&Subscribe::l2_book(coin.clone()))?);
        }

        if let Some(ref addr) = wallet {
            info!("Hyperliquid WS: enabling private channels for wallet {}", addr);
            subscriptions.push(serde_json::to_string(&Subscribe::order_updates(addr.clone()))?);
            subscriptions.push(serde_json::to_string(&Subscribe::user_fills(addr.clone()))?);
            subscriptions.push(serde_json::to_string(&Subscribe::user_events(addr.clone()))?);
        }

        let ping_msg = r#"{"method":"ping"}"#;
        let keepalive = std::time::Duration::from_secs(KEEPALIVE_SECS);
        let mut last_ping           = std::time::Instant::now();
        let mut last_balance_refresh = std::time::Instant::now()
            .checked_sub(std::time::Duration::from_secs(60))
            .unwrap_or(std::time::Instant::now());

        loop {
            // ── Connect ───────────────────────────────────────────────────────
            let (mut socket, _) = match ws_connect(WS_URL) {
                Ok(pair) => pair,
                Err(e) => {
                    error!("Hyperliquid WS connect error: {}", e);
                    std::thread::sleep(std::time::Duration::from_secs(RECONNECT_BACKOFF_SECS));
                    continue;
                }
            };
            debug!("Hyperliquid WS connected");

            // ── Subscribe ─────────────────────────────────────────────────────
            for msg in &subscriptions {
                if let Err(e) = socket.send(WsMessage::Text(msg.clone().into())) {
                    error!("Hyperliquid WS subscribe error: {}", e);
                    continue;
                }
            }
            debug!("Hyperliquid WS subscribed: {} channel(s) for coin={}", subscriptions.len(), coin);

            // Set a short read timeout so the write-drain at the top of the loop
            // is reached promptly even when no incoming messages are arriving.
            if ws_write.is_some() {
                set_read_timeout(&mut socket, std::time::Duration::from_micros(100));
            }

            // ── Read loop ─────────────────────────────────────────────────────
            'read: loop {
                // ── Drain outbound command queue first ────────────────────────
                // Orders placed by the CVM worker are sent immediately, before
                // we block on the next incoming message.
                if let Some(ref mut w) = ws_write {
                    while let Ok(cmd) = w.cmd_rx.try_recv() {
                        if let Err(e) = ws_send_cmd(cmd, &mut socket, w, &sender) {
                            error!("Hyperliquid WS write error: {e}");
                            break 'read;
                        }
                    }
                }

                let msg = match socket.read() {
                    Ok(m)  => m,
                    Err(e) if is_would_block(&e) => continue 'read,
                    Err(e) => {
                        error!("Hyperliquid WS read error: {} — reconnecting", e);
                        break 'read;
                    }
                };

                match msg {
                    WsMessage::Text(text) => {
                        let s = text.as_str();
                        if s.contains("\"pong\"") {
                            debug!("Hyperliquid WS pong");
                        } else if s.contains("\"subscriptionResponse\"") {
                            let channel = serde_json::from_str::<serde_json::Value>(s)
                                .ok()
                                .and_then(|v| v["data"]["subscription"]["type"].as_str().map(|t| t.to_string()))
                                .unwrap_or_else(|| "unknown".to_string());
                            debug!("Hyperliquid WS subscription confirmed: {}", channel);
                        } else {
                            match serde_json::from_str::<WsEnvelope<'_>>(s) {
                                Ok(env) if env.channel == "post" => {
                                    if let Some(ref mut w) = ws_write {
                                        handle_post_response(env.data, w, &sender);
                                    }
                                }
                                Ok(env) => {
                                    let is_fill = env.channel == "userFills";
                                    let cloid_map = ws_write.as_ref().map(|w| &w.cloid_translation);
                                    handle_envelope(env, &sender, market_type, &market_name, cloid_map);
                                    if is_fill && last_balance_refresh.elapsed() > std::time::Duration::from_secs(10) {
                                        if let Some(ref addr) = wallet {
                                            last_balance_refresh = std::time::Instant::now();
                                            let addr   = addr.clone();
                                            let sender = sender.clone();
                                            std::thread::spawn(move || {
                                                let rt = tokio::runtime::Builder::new_current_thread()
                                                    .enable_all().build()?;
                                                let spot = rt.block_on(async {
                                                    hypercore::mainnet()
                                                        .user_balances(addr.parse::<hypersdk::Address>()?)
                                                        .await
                                                })?;
                                                let balances: Vec<Balance> = spot.into_iter()
                                                    .filter(|b| b.total > rust_decimal::Decimal::ZERO)
                                                    .map(|b| Balance { name: b.coin, position: b.total })
                                                    .collect();
                                                info!("HL fill-triggered balance refresh: {:?}", balances);
                                                send(&sender, MmCommand::PositionBalance(Box::new(balances)));
                                                anyhow::Ok(())
                                            });
                                        }
                                    }
                                }
                                Err(e)  => error!("Hyperliquid WS parse error: {} — raw: {}", e, s),
                            }
                        }
                    }
                    WsMessage::Ping(payload) => {
                        if let Err(e) = socket.send(WsMessage::Pong(payload)) {
                            error!("Hyperliquid WS pong error: {}", e);
                            break 'read;
                        }
                    }
                    WsMessage::Close(frame) => {
                        error!("Hyperliquid WS closed: {:?} — reconnecting", frame);
                        break 'read;
                    }
                    WsMessage::Binary(_) | WsMessage::Pong(_) | WsMessage::Frame(_) => {}
                }

                if shutdown.load(Ordering::Relaxed) {
                    debug!("Hyperliquid WS shutting down");
                    return anyhow::Ok(());
                }

                if last_ping.elapsed() >= keepalive {
                    if let Err(e) = socket.send(WsMessage::Text(ping_msg.into())) {
                        error!("Hyperliquid WS ping error: {}", e);
                        break 'read;
                    }
                    last_ping = std::time::Instant::now();
                    debug!("Hyperliquid WS ping sent");
                }
            }

            if shutdown.load(Ordering::Relaxed) {
                debug!("Hyperliquid WS shutting down after reconnect");
                return anyhow::Ok(());
            }

            // Clear pending maps on reconnect — orders placed on the dead socket
            // will never confirm, so emit errors and let the runner repost.
            if let Some(ref mut w) = ws_write {
                for (_, order) in w.pending_places.drain() {
                    send(&sender, MmCommand::PlacingError(MmPlacingOrderError {
                        order,
                        error: anyhow::anyhow!("Hyperliquid WS reconnect"),
                    }));
                }
                for (_, cancel) in w.pending_cancels.drain() {
                    send(&sender, MmCommand::OrderCancelResult(MmOrderCancelResult {
                        cancel, error: Some(anyhow::anyhow!("Hyperliquid WS reconnect")), success: false,
                    }));
                }
            }
            debug!("Hyperliquid WS reconnecting...");
            std::thread::sleep(std::time::Duration::from_secs(RECONNECT_BACKOFF_SECS));
        }
    })
}

// ── Channel dispatch ──────────────────────────────────────────────────────────

// HL → local cloid translation map: populated by `ws_send_cmd` when it
// generates a random HL Cloid for an order whose strategy-side cloid
// (nanoid) doesn't parse as HL's hex 128-bit type.  Passing `Some(&map)`
// makes `handle_order_updates` / `handle_user_fills` rewrite incoming
// HL cloids back to our local cloid before emitting MmCommand events,
// so the strategy state machine routes them correctly.  `None` for
// read-only stream consumers that don't sign orders.
fn handle_envelope(
    env:               WsEnvelope<'_>,
    sender:            &CrossbeamSender<MmCommand>,
    market_type:       MarketType,
    market_name:       &Arc<str>,
    cloid_translation: Option<&HashMap<String, String>>,
) {
    match env.channel {
        "bbo"               => handle_bbo(env.data, sender, market_type, market_name),
        "trades"            => handle_trades(env.data, sender, market_name),
        "l2Book"            => handle_l2_book(env.data, sender, market_type),
        "activeAssetCtx"    => handle_active_asset_ctx(env.data, sender, market_type, market_name),
        "orderUpdates"      => handle_order_updates(env.data, sender, market_name, cloid_translation),
        "userFills"         => handle_user_fills(env.data, sender, market_name, cloid_translation),
        "userEvents" | "user" => handle_user_events(env.data, sender),
        "clearinghouseState"=> handle_clearinghouse_state(env.data, sender),
        "error"             => error!("Hyperliquid WS error: {}", env.data),
        other               => debug!("Hyperliquid WS: unhandled channel '{}' data: {}", other, env.data),
    }
}

// ── Per-channel handlers ──────────────────────────────────────────────────────

fn handle_bbo(
    data:        &RawValue,
    sender:      &CrossbeamSender<MmCommand>,
    market_type: MarketType,
    market_name: &Arc<str>,
) {
    match serde_json::from_str::<BboData>(data.get()) {
        Ok(d) => match bbo_to_best_book(d, market_type, market_name.as_ref()) {
            Some(bb) => send(sender, MmCommand::BestBook(Box::new(bb))),
            None     => error!("Hyperliquid bbo: incomplete level data"),
        },
        Err(e) => error!("Hyperliquid bbo deserialize: {}", e),
    }
}

fn handle_trades(data: &RawValue, sender: &CrossbeamSender<MmCommand>, market_name: &Arc<str>) {
    match serde_json::from_str::<Vec<TradeData>>(data.get()) {
        Ok(trades) => {
            for t in trades {
                match trade_to_mm_trade(t, market_name.clone()) {
                    Some(mt) => send(sender, MmCommand::OrderFilled(Box::new(mt))),
                    None     => error!("Hyperliquid trade: parse failed"),
                }
            }
        }
        Err(e) => error!("Hyperliquid trades deserialize: {}", e),
    }
}

fn handle_l2_book(data: &RawValue, sender: &CrossbeamSender<MmCommand>, market_type: MarketType) {
    match serde_json::from_str::<WsBook>(data.get()) {
        Ok(book) => send(sender, MmCommand::BidsAsks(Box::new(ws_book_to_lob(book, market_type)))),
        Err(e)   => error!("Hyperliquid l2Book deserialize: {}", e),
    }
}

fn handle_active_asset_ctx(
    data:        &RawValue,
    sender:      &CrossbeamSender<MmCommand>,
    market_type: MarketType,
    market_name: &Arc<str>,
) {
    match serde_json::from_str::<ActiveAssetCtxData>(data.get()) {
        Ok(ctx) => {
            // Use midPx if available, otherwise mark_px as best proxy.
            let mid_str = ctx.ctx.mid_px.unwrap_or(ctx.ctx.mark_px);
            let Some(mid) = parse_decimal(mid_str) else { return };
            let half_spread = rust_decimal_macros::dec!(0.01);

            let mut bb = match market_type {
                MarketType::Perpetual => crate::model::BestBook::new_perp(
                    crate::model::ExchangeName::Hyperliquid, market_name.as_ref(),
                ),
                _ => crate::model::BestBook::new_spot(
                    crate::model::ExchangeName::Hyperliquid, market_name.as_ref(),
                ),
            };
            bb.set_bid(mid - half_spread, rust_decimal_macros::dec!(0));
            bb.set_ask(mid + half_spread, rust_decimal_macros::dec!(0));
            bb.last_update = chrono::Utc::now();
            send(sender, MmCommand::BestBook(Box::new(bb)));
        }
        Err(e) => error!("Hyperliquid activeAssetCtx deserialize: {}", e),
    }
}

fn handle_order_updates(
    data:              &RawValue,
    sender:            &CrossbeamSender<MmCommand>,
    market_name:       &Arc<str>,
    cloid_translation: Option<&HashMap<String, String>>,
) {
    match serde_json::from_str::<Vec<WsOrderUpdate>>(data.get()) {
        Ok(updates) => {
            for u in updates {
                match order_update_to_mm_order(u, market_name.as_ref()) {
                    Some(mut o) => {
                        // Rewrite HL's hex Cloid back to our local cloid
                        // so the strategy state machine routes by cloid
                        // correctly.  Without translation, partial fills
                        // of resting LimitMakers (which only arrive via
                        // orderUpdates) never reach our position.
                        if let (Some(map), Some(hl_cid)) = (cloid_translation, o.client_order_id.as_ref()) {
                            if let Some(local) = map.get(hl_cid.as_str()) {
                                o.client_order_id = Some(local.clone());
                            }
                        }
                        send(sender, MmCommand::OrderInfo(Box::new(o)));
                    }
                    None => error!("Hyperliquid orderUpdates: parse failed"),
                }
            }
        }
        Err(e) => error!("Hyperliquid orderUpdates deserialize: {}", e),
    }
}

fn handle_user_fills(
    data:              &RawValue,
    sender:            &CrossbeamSender<MmCommand>,
    _market_name:      &Arc<str>,
    cloid_translation: Option<&HashMap<String, String>>,
) {
    match serde_json::from_str::<UserFillsData>(data.get()) {
        Ok(payload) => {
            // Skip the historical snapshot sent on subscription — only live fills
            // should update position and trigger balance refreshes.
            if payload.is_snapshot == Some(true) {
                debug!("HL userFills: skipping snapshot ({} fills)", payload.fills.len());
                return;
            }
            for fill in payload.fills {
                let fill_market: Arc<str> = Arc::from(fill.coin);
                let fill_market_err = fill_market.clone();
                match ws_fill_to_mm_trade(fill, fill_market) {
                    Some(mut t) => {
                        // userFills MmTrade carries the HL oid in order_id
                        // but no cloid field — translation is applied to
                        // mm_order via the fee UPDATE path which keys on
                        // order_id, so no rewrite needed here.  The
                        // parameter is accepted for symmetry and future
                        // use if userFills payloads grow a cloid field.
                        let _ = cloid_translation;
                        let _ = &mut t;
                        send(sender, MmCommand::OrderFilled(Box::new(t)));
                    }
                    None => error!("Hyperliquid userFills: parse failed for {}", fill_market_err),
                }
            }
        }
        Err(e) => error!("Hyperliquid userFills deserialize: {}", e),
    }
}

fn handle_user_events(data: &RawValue, _sender: &CrossbeamSender<MmCommand>) {
    match serde_json::from_str::<UserEventData>(data.get()) {
        Ok(event) => {
            if let Some(funding) = event.funding {
                debug!(
                    "Hyperliquid funding: coin={} rate={} usdc={}",
                    funding.coin, funding.funding_rate, funding.usdc
                );
            }
            if let Some(liq) = event.liquidation {
                error!(
                    "Hyperliquid liquidation: lid={} user={} ntl_pos={}",
                    liq.lid, liq.liquidated_user, liq.liquidated_ntl_pos
                );
            }
            if let Some(cancels) = event.non_user_cancel {
                for c in cancels {
                    debug!("Hyperliquid non-user cancel: coin={} oid={}", c.coin, c.oid);
                }
            }
        }
        Err(e) => error!("Hyperliquid userEvents deserialize: {}", e),
    }
}

fn handle_clearinghouse_state(data: &RawValue, sender: &CrossbeamSender<MmCommand>) {
    // The clearinghouse envelope wraps state under a "clearinghouseState" key.
    // Since this is infrequent, we parse through serde_json::Value for the nested access.
    #[derive(serde::Deserialize)]
    struct Outer { #[serde(rename = "clearinghouseState")] state: serde_json::Value }
    let inner = match serde_json::from_str::<Outer>(data.get()) {
        Ok(o) => o.state,
        Err(e) => { error!("Hyperliquid clearinghouseState outer deserialize: {}", e); return; }
    };
    info!("HL clearinghouseState inner raw: {}", inner);
    match serde_json::from_value::<ClearinghouseStateData>(inner) {
        Ok(state) => {
            let balances = clearinghouse_to_balances(state);
            info!("HL clearinghouseState balances: {:?}", balances);
            send(sender, MmCommand::PositionBalance(Box::new(balances)));
        }
        Err(e) => error!("Hyperliquid clearinghouseState deserialize: {}", e),
    }
}


// ── Send helper ───────────────────────────────────────────────────────────────

#[inline]
fn send(sender: &CrossbeamSender<MmCommand>, cmd: MmCommand) {
    if let Err(e) = sender.send(cmd) {
        error!("Hyperliquid WS channel send error: {}", e);
    }
}

// ── HyperliquidStream ─────────────────────────────────────────────────────────

/// Stream handle for the Hyperliquid public WebSocket.
///
/// Market-data subscriptions (`bbo`, `trades`, `l2Book`, `activeAssetCtx`) are
/// always active.  Private subscriptions (`orderUpdates`, `userFills`,
/// `userEvents`, `clearinghouseState`) are enabled when `wallet` is `Some`.
pub struct HyperliquidStream {
    /// EVM wallet address for private channel subscriptions.
    /// When `None`, only public market-data channels are subscribed.
    pub wallet: Option<String>,
}

impl HyperliquidStream {
    /// Create a new stream handle.
    ///
    /// Pass `wallet = Some("0x…")` to enable private account channels
    /// (`orderUpdates`, `userFills`, `userEvents`, `clearinghouseState`).
    pub fn new(wallet: Option<String>) -> Self {
        Self { wallet }
    }

    /// Start the WebSocket thread using this handle's wallet configuration.
    pub fn start_stream_thread(
        &self,
        market:   &StrategyMarket,
        sender:   CrossbeamSender<MmCommand>,
        shutdown: Arc<AtomicBool>,
    ) -> std::thread::JoinHandle<anyhow::Result<()>> {
        // Default trampoline: keep l2Book on — mm-crate strategies
        // (cross_venue_maker) read full depth.  Direct callers that only
        // need BBO + trades (microalpha) should bypass this and call
        // `start_hyperliquid_stream_thread` with `include_l2_book=false`.
        start_hyperliquid_stream_thread(market, sender, shutdown, self.wallet.clone(), None, true)
    }
}

impl BlockingExchangeStreams for HyperliquidStream {
    fn start_stream_thread(
        market:   &StrategyMarket,
        sender:   CrossbeamSender<MmCommand>,
        shutdown: Arc<AtomicBool>,
    ) -> std::thread::JoinHandle<anyhow::Result<()>> {
        start_hyperliquid_stream_thread(market, sender, shutdown, None, None, true)
    }
}

// ── HplApi ───────────────────────────────────────────────────────────────────

use std::collections::HashMap;
use hypersdk::hypercore::{
    self as hypercore,
    Action, ActionRequest, BatchCancel, Cancel, Chain, Cloid, NonceHandler, PrivateKeySigner,
    types::{BatchOrder, OrderGrouping, OrderRequest, OrderTypePlacement, TimeInForce},
};
use hypersdk::Address;
use sea_orm::Database;
use sea_orm::DatabaseConnection;
use tokio::sync::mpsc;
use model::HplApiMsg;

/// Async Hyperliquid REST API client implementing [`ExchangeCommunication`].
///
/// Wraps `hypersdk`'s [`hypercore::HttpClient`] with a [`PrivateKeySigner`] and
/// [`NonceHandler`].  Constructed once inside the tokio runtime; each
/// `ExchangeCommunication` method spawns an independent tokio task so the
/// caller never blocks.
pub struct HplApi {
    client: Arc<hypercore::HttpClient>,
    signer: PrivateKeySigner,
    nonce: Arc<NonceHandler>,
    btc_asset: usize,
    vault_address: Option<Address>,
    coin_to_asset: Arc<HashMap<String, usize>>,
    command_sender: mpsc::Sender<MmCommand>,
    db: Arc<DatabaseConnection>,
}

impl std::fmt::Debug for HplApi {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HplApi")
            .field("btc_asset", &self.btc_asset)
            .field("vault_address", &self.vault_address)
            .finish_non_exhaustive()
    }
}

impl HplApi {
    pub async fn new(
        private_key: &str,
        command_sender: mpsc::Sender<MmCommand>,
    ) -> anyhow::Result<Self> {
        let client = Arc::new(hypercore::mainnet());
        let signer = private_key
            .parse::<PrivateKeySigner>()
            .map_err(|e| anyhow::anyhow!("Invalid Hyperliquid private key: {:?}", e))?;

        let vault_address = match client.user_role(signer.address()).await {
            Ok(hypercore::UserRole::SubAccount { master }) => Some(master),
            Ok(_) => None,
            Err(e) => {
                tracing::warn!("Failed to fetch Hyperliquid user role (assuming no vault): {:?}", e);
                None
            }
        };

        let perps = client
            .perps()
            .await
            .map_err(|e| anyhow::anyhow!("Failed to fetch Hyperliquid perps universe: {:?}", e))?;

        let btc_asset = perps
            .iter()
            .find(|p| p.name == "BTC")
            .map(|p| p.index)
            .unwrap_or_else(|| {
                tracing::warn!("BTC not found in Hyperliquid perps universe, defaulting to 0");
                0
            });

        let coin_to_asset: HashMap<String, usize> =
            perps.iter().map(|p| (p.name.clone(), p.index)).collect();

        let db_url = std::env::var("DATABASE_URL").expect("DATABASE_URL not set");
        let db = Arc::new(Database::connect(&db_url).await?);

        info!(
            "HplApi ready: BTC asset={} vault={:?}",
            btc_asset, vault_address
        );

        Ok(Self {
            client,
            signer,
            nonce: Arc::new(NonceHandler::default()),
            btc_asset,
            vault_address,
            coin_to_asset: Arc::new(coin_to_asset),
            command_sender,
            db,
        })
    }

    /// Cancel all open orders across all assets.  Fetches open orders first,
    /// then submits a single batch cancel.
    pub async fn cancel_all(&self) {
        let open_orders = match self.client.open_orders(self.signer.address(), None).await {
            Ok(orders) => orders,
            Err(e) => {
                error!("HplApi cancel_all: failed to fetch open orders: {:?}", e);
                return;
            }
        };
        if open_orders.is_empty() {
            info!("HplApi cancel_all: no open orders");
            return;
        }
        let cancels: Vec<Cancel> = open_orders
            .iter()
            .filter_map(|o| {
                let asset = self.coin_to_asset.get(&o.coin).copied()?;
                Some(Cancel { asset, oid: o.oid })
            })
            .collect();
        if cancels.is_empty() {
            tracing::warn!(
                "HplApi cancel_all: {} open orders but none matched known assets",
                open_orders.len()
            );
            return;
        }
        match self
            .client
            .cancel(
                &self.signer,
                BatchCancel { cancels },
                self.nonce.next(),
                self.vault_address,
                None,
            )
            .await
        {
            Ok(resp) => info!("HplApi cancel_all done: {:?}", resp),
            Err(e) => error!("HplApi cancel_all failed: {:?}", e),
        }
    }
}

impl ExchangeDatabase for HplApi {
    fn db(&self) -> Arc<DatabaseConnection> {
        self.db.clone()
    }
}

impl ExchangeCommunication for HplApi {

    // Spawns a tokio task; order id arrives via WebSocket orderUpdates or PlacingError.
    fn send_order_request(&self, order: MmOrder) -> Option<MmOrder> {
        let client = self.client.clone();
        let signer = self.signer.clone();
        let nonce_val = self.nonce.next();
        let vault_address = self.vault_address;
        let asset = self.btc_asset;
        let sender = self.command_sender.clone();
        tokio::spawn(async move {
            let req = OrderRequest {
                asset,
                is_buy: order.side == StrategySide::Buy,
                limit_px: order.price,
                sz: order.size,
                reduce_only: false,
                order_type: OrderTypePlacement::Limit { tif: TimeInForce::Gtc },
                cloid: Cloid::random(),
            };
            match client
                .place(
                    &signer,
                    BatchOrder { orders: vec![req], grouping: OrderGrouping::Na },
                    nonce_val,
                    vault_address,
                    None,
                )
                .await
            {
                Ok(resp) => tracing::trace!("HplApi order placed: {:?}", resp),
                Err(e) => {
                    error!("HplApi place_order failed: {:?}", e);
                    sender
                        .send(MmCommand::PlacingError(MmPlacingOrderError {
                            order,
                            error: e.into(),
                        }))
                        .await
                        .map_err(|e| error!("HplApi result channel error: {:?}", e))
                        .ok();
                }
            }
        });
        None
    }

    fn cancel_order(&self, order_cancel: MmOrderCancel) -> bool {
        let oid = match order_cancel.order_id.as_str().parse::<u64>() {
            Ok(id) => id,
            Err(_) => {
                error!("HplApi cancel_order: unparseable oid {:?}", order_cancel.order_id);
                return false;
            }
        };
        let client = self.client.clone();
        let signer = self.signer.clone();
        let nonce_val = self.nonce.next();
        let vault_address = self.vault_address;
        let asset = self.btc_asset;
        let sender = self.command_sender.clone();
        tokio::spawn(async move {
            match client
                .cancel(
                    &signer,
                    BatchCancel { cancels: vec![Cancel { asset, oid }] },
                    nonce_val,
                    vault_address,
                    None,
                )
                .await
            {
                Ok(resp) => info!("HplApi cancel_order {}: {:?}", oid, resp),
                Err(e) => {
                    error!("HplApi cancel_order {} failed: {:?}", oid, e);
                    sender
                        .send(MmCommand::OrderCancelResult(MmOrderCancelResult {
                            cancel: order_cancel,
                            error: Some(e.into()),
                            success: false,
                        }))
                        .await
                        .map_err(|e| error!("HplApi result channel error: {:?}", e))
                        .ok();
                }
            }
        });
        false
    }

    fn cancel_replace_order(&self, _order_modify: MmOrderModify) {
        unimplemented!("Hyperliquid does not support cancel-replace; use cancel + new order");
    }

    fn is_cancel_replace_atomic(&self) -> bool {
        false
    }

    fn request_account_balance_update(&self) -> Vec<Balance> {
        let client = self.client.clone();
        let address = self.signer.address();
        let ret = tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(async move {
                let state = client
                    .clearinghouse_state(address, None)
                    .await
                    .map_err(|e| format!("clearinghouse_state failed: {}", e))?;
                let balances = state
                    .asset_positions
                    .into_iter()
                    .filter_map(|ap| {
                        Some(Balance { name: ap.position.coin, position: ap.position.szi })
                    })
                    .collect();
                Ok::<Vec<Balance>, String>(balances)
            })
        });
        match ret {
            Ok(b) => b,
            Err(e) => {
                error!("HplApi balance update failed: {}", e);
                vec![]
            }
        }
    }

    fn get_best_book(&self, market: &StrategyMarket) -> tokio::task::JoinHandle<anyhow::Result<BestBook>> {
        let client = self.client.clone();
        let coin = market.base.clone();
        let market_name = market.name_clone();
        let market_type = market.market_type;
        tokio::spawn(async move {
            let mids = client
                .all_mids(None)
                .await
                .map_err(|e| anyhow::anyhow!("HplApi all_mids failed: {}", e))?;
            let mid = mids
                .get(&coin)
                .copied()
                .ok_or_else(|| anyhow::anyhow!("coin {} not found in all_mids", coin))?;
            // Synthetic half-spread — REST doesn't give a real BBO.
            let half_spread = rust_decimal_macros::dec!(0.5);
            let mut bb = match market_type {
                MarketType::Perpetual => BestBook::new_perp(crate::model::ExchangeName::Hyperliquid, &market_name),
                _ => BestBook::new_spot(crate::model::ExchangeName::Hyperliquid, &market_name),
            };
            bb.set_bid(mid - half_spread, rust_decimal_macros::dec!(0));
            bb.set_ask(mid + half_spread, rust_decimal_macros::dec!(0));
            bb.last_update = chrono::Utc::now();
            Ok(bb)
        })
    }
}

/// Async dispatch loop for Hyperliquid API commands.
///
/// Creates a [`HplApi`] from `private_key` (hex-encoded EVM private key from
/// `HYPERLIQUID_PRIVATE_KEY` env var), then receives [`HplApiMsg`]s from the
/// worker thread and dispatches them.  Run inside the shared tokio runtime
/// alongside the dashboard and [`super::super::mexc::MexcApi`] task.
pub async fn run_hpl_api_loop(
    mut rx: tokio::sync::mpsc::Receiver<HplApiMsg>,
    private_key: String,
    command_sender: mpsc::Sender<MmCommand>,
) {
    let api = match HplApi::new(&private_key, command_sender).await {
        Ok(a) => a,
        Err(e) => {
            error!("Failed to initialize HplApi, task exiting: {:?}", e);
            return;
        }
    };
    while let Some(msg) = rx.recv().await {
        match msg {
            HplApiMsg::PlaceOrder(order) => { api.send_order_request(order); }
            HplApiMsg::CancelOrder(cancel) => { api.cancel_order(cancel); }
            HplApiMsg::CancelAll => api.cancel_all().await,
        }
    }
    info!("HplApi loop exited (channel closed)");
}

// ── WS write path ────────────────────────────────────────────────────────────
//
// Architecture:
//   CVM worker thread  ──crossbeam HplCmd──▶  stream std thread
//                                                  │
//                                        sign_sync (pure CPU, no tokio)
//                                                  │
//                                        socket.send(WsMessage::Text)
//                                        over the already-open connection
//
// The stream thread drains HplCmd on every received WS message (so latency
// is bounded by the next incoming tick, typically ≤ 1 ms on the bbo channel).
//
// Priority fees (docs: https://hyperliquid.gitbook.io/…/priority-fees) only
// apply to all-IOC perp actions; we use ALO (Add Liquidity Only / post-only)
// for maker orders so they are intentionally not applied here.

/// Command sent from the CVM worker thread to the HL stream thread write path.
/// Both variants are handled synchronously — no tokio spawn required.
pub enum HplCmd {
    Place(MmOrder),
    Cancel(MmOrderCancel),
}

/// Slippage tolerance applied to the limit price when a `Market` order is
/// converted to an HL `IOC` limit.  10 bps absorbs a few ticks of intra-RTT
/// book movement on liquid markets (SOL/ETH/BTC) without giving HL room to
/// fill at clearly adverse prices.  Was 50 bps — overkill for sub-1-cent
/// tick markets and pushed the `limit_px` HL records in orderUpdates a long
/// way from the touch (visually confusing in logs).
/// Slippage tolerance applied to the limit price when a `Market` order is
/// converted to an HL `IOC` limit.  Was 10 bps but production showed IOCs
/// occasionally rejected with "Order could not immediately match against
/// any resting orders" during fast moves — the HL ask had walked past
/// our limit_px by the time the action landed.  20 bps gives enough head
/// room for a few-tick adverse drift between snapshot and match without
/// inviting clearly toxic fills.
const IOC_SLIPPAGE: rust_decimal::Decimal = rust_decimal_macros::dec!(0.002);

/// Per-coin perp metadata cached at session start so `ws_send_cmd` can round
/// outgoing prices to a valid HL grid without re-fetching the universe.
#[derive(Debug, Clone, Copy)]
pub struct HplPerpMeta {
    /// HL asset index (the integer the trading API expects).
    pub asset:       usize,
    /// `sz_decimals` from the perps universe — drives the price tick rule
    /// (`max_decimals = 6 - sz_decimals` for perps).
    pub sz_decimals: i64,
}

/// Signing credentials and inbound command channel consumed by
/// [`start_hyperliquid_stream_thread`] when `Some`.
/// Construct with [`build_hpl_write_config`].
pub struct HplWriteConfig {
    pub signer:        PrivateKeySigner,
    pub vault_address: Option<Address>,
    /// Coin name → asset index + size-decimals.  HL prices must satisfy
    /// ≤ 5 sig figs AND ≤ `6 - sz_decimals` decimal places; the metadata
    /// is what lets the WS-write path round to a venue-valid tick.
    pub coin_to_meta:  Arc<HashMap<String, HplPerpMeta>>,
    pub cmd_rx:        crossbeam_channel::Receiver<HplCmd>,
}

/// Internal mutable state for the write path, owned by the stream thread.
struct HplWsState {
    signer:          PrivateKeySigner,
    vault_address:   Option<Address>,
    coin_to_meta:    Arc<HashMap<String, HplPerpMeta>>,
    cmd_rx:          crossbeam_channel::Receiver<HplCmd>,
    req_id:          u32,
    last_nonce:      u64,
    /// Pending place requests awaiting a "post" channel response.
    pending_places:  HashMap<u32, MmOrder>,
    /// Pending cancel requests awaiting a "post" channel response.
    pending_cancels: HashMap<u32, MmOrderCancel>,
    /// HL Cloid (hex `0x…`) → our local cloid (`ma-…`).
    ///
    /// `ws_send_cmd` populates this when generating a random `Cloid`
    /// because the strategy-side cloid (nanoid format) doesn't parse as
    /// HL's hex 128-bit type.  `handle_order_updates` and
    /// `handle_user_fills` then rewrite the incoming cloid back to our
    /// local cloid before emitting `MmCommand` events, so the strategy
    /// state machine sees a stable cloid across the post-channel synth
    /// and the orderUpdates / userFills echoes.  Without translation,
    /// orderUpdates events were dropped as "orphans" and partial fills
    /// of resting LimitMakers never propagated to local accounting,
    /// causing phantom inventory.
    cloid_translation: HashMap<String, String>,
}

/// Async setup: fetch the coin→asset index map, then return (`HplWriteConfig`,
/// command sender, and wallet address string suitable for private WS channel
/// subscriptions).
///
/// Requires two env vars:
///   `HYPERLIQUID_PRIVATE_KEY` — private key of the API wallet (signs orders)
///   `HYPERLIQUID_WALLET`      — main wallet address (holds funds, receives fills)
///
/// Call this once at startup (inside the tokio runtime) before spawning the
/// stream thread.
pub async fn build_hpl_write_config(
    private_key: &str,
    wallet_address: &str,
) -> anyhow::Result<(HplWriteConfig, crossbeam_channel::Sender<HplCmd>, String)> {
    let client = hypercore::mainnet();
    let signer: PrivateKeySigner = private_key
        .parse()
        .map_err(|e| anyhow::anyhow!("invalid HL private key: {:?}", e))?;

    // Validate the wallet address parses but don't pass it as vault_address —
    // HL vault_address is for vault contracts only. API wallet agents sign with
    // vault_address=None; HL resolves the agent→master mapping server-side.
    let _: Address = wallet_address
        .parse()
        .map_err(|e| anyhow::anyhow!("invalid HYPERLIQUID_WALLET address: {:?}", e))?;

    let perps = client
        .perps()
        .await
        .map_err(|e| anyhow::anyhow!("HL perps universe fetch failed: {:?}", e))?;
    let coin_to_meta: HashMap<String, HplPerpMeta> = perps.iter()
        .map(|p| (p.name.clone(), HplPerpMeta { asset: p.index, sz_decimals: p.sz_decimals }))
        .collect();

    info!(
        "HplWriteConfig ready: {} assets known, api_wallet={} main_wallet={}",
        coin_to_meta.len(), signer.address(), wallet_address
    );

    let (tx, rx) = crossbeam_channel::bounded::<HplCmd>(256);
    Ok((
        HplWriteConfig { signer, vault_address: None, coin_to_meta: Arc::new(coin_to_meta), cmd_rx: rx },
        tx,
        wallet_address.to_string(),
    ))
}

/// WS post-request envelope.
#[derive(serde::Serialize)]
struct WsPostEnvelope<'a> {
    method:  &'static str,
    id:      u32,
    request: WsPostRequest<'a>,
}
#[derive(serde::Serialize)]
struct WsPostRequest<'a> {
    r#type:  &'static str,
    payload: &'a ActionRequest,
}

/// Sign and send one `HplCmd` over the open WebSocket; record in pending maps.
fn ws_send_cmd(
    cmd:    HplCmd,
    socket: &mut tungstenite::WebSocket<tungstenite::stream::MaybeTlsStream<std::net::TcpStream>>,
    w:      &mut HplWsState,
    sender: &CrossbeamSender<MmCommand>,
) -> anyhow::Result<()> {
    w.req_id = w.req_id.wrapping_add(1);
    let id    = w.req_id;
    let now   = chrono::Utc::now().timestamp_millis() as u64;
    let nonce = if now > w.last_nonce { now } else { w.last_nonce + 1 };
    w.last_nonce = nonce;

    let (action, is_place, _order_opt, _cancel_opt) = match &cmd {
        HplCmd::Place(order) => {
            // Resolve coin → (asset_index, sz_decimals) using the universe
            // snapshot we fetched at session start.
            let meta = w.coin_to_meta.get(&order.market_name)
                .or_else(|| w.coin_to_meta.get(
                    order.market_name.strip_suffix("USDT")
                        .or_else(|| order.market_name.strip_suffix("USDC"))
                        .unwrap_or(&order.market_name)))
                .copied()
                .unwrap_or(HplPerpMeta { asset: 0, sz_decimals: 0 });
            let asset = meta.asset;
            // Strategy cloids are nanoid ("ma-XXX") and don't parse as
            // HL's hex 128-bit Cloid.  When we have to generate a random
            // one to send to HL, record the (HL → local) mapping so the
            // private-channel echoes (orderUpdates / userFills) can be
            // translated back to our cloid by handle_envelope.
            let cloid = match order.client_order_id.as_deref()
                .and_then(|s| s.parse::<Cloid>().ok())
            {
                Some(c) => c,
                None => {
                    let c = Cloid::random();
                    if let Some(local) = order.client_order_id.as_deref() {
                        w.cloid_translation.insert(c.to_string(), local.to_string());
                    }
                    c
                }
            };

            // Map strategy-level order type to HL TIF.  `Market` is sent as
            // an IOC limit at a slippage-widened price so the order crosses
            // even if the touch ticks between our snapshot and HL's match.
            //
            // HL rejects prices that exceed 5 significant figures OR
            // (MAX_DECIMALS - szDecimals) decimal places — sometimes silently,
            // sometimes as a per-order "Price must be divisible by tick size"
            // error in the post response.  ALL outgoing prices go through
            // PriceTick::for_perp(sz_decimals).round(...) below regardless of
            // their source (strategy-rounded, basis-adjusted, slippage-shifted,
            // copied from a stale BBO etc.) so the WS-write boundary becomes
            // the single point where HL's grid is enforced.
            use crate::model::StrategyOrderType;
            use rust_decimal::RoundingStrategy;
            let tick = hypercore::PriceTick::for_perp(meta.sz_decimals);
            let round_to_grid = |px: rust_decimal::Decimal| -> rust_decimal::Decimal {
                tick.round(px).unwrap_or(px)
            };
            let (tif, raw_limit_px) = match order.order_type {
                StrategyOrderType::LimitMaker => (TimeInForce::Alo, order.price),
                StrategyOrderType::Limit      => (TimeInForce::Gtc, order.price),
                StrategyOrderType::Market     => {
                    let scale  = order.price.scale();
                    let slip   = order.price * IOC_SLIPPAGE;
                    let (raw, rounding) = if order.side == crate::model::StrategySide::Buy {
                        // Buy IOC: limit slightly above touch — round UP so we
                        // never end up just inside the spread after rounding.
                        (order.price + slip, RoundingStrategy::AwayFromZero)
                    } else {
                        // Sell IOC: limit slightly below touch — round DOWN.
                        (order.price - slip, RoundingStrategy::ToZero)
                    };
                    (TimeInForce::Ioc, raw.round_dp_with_strategy(scale, rounding))
                }
                other => {
                    error!("Hyperliquid place: unsupported order_type {:?} on cloid={:?} — defaulting to Alo", other, order.client_order_id);
                    (TimeInForce::Alo, order.price)
                }
            };
            let limit_px = round_to_grid(raw_limit_px);

            // HL size rule: sz must have at most `sz_decimals` decimal
            // places (e.g. 2 for SOL perp).  Strategy-side rounding can
            // miss this if its StrategyMarket was created with
            // qty_precision=8 (default for new_fut/new_spot), so enforce
            // here at the WS-write boundary in the same way we enforce
            // the price grid.  Use floor (ToZero) so we never round up
            // and exceed an available reduce-only inventory amount.
            let sz_rounded = order.size
                .round_dp_with_strategy(
                    meta.sz_decimals.max(0) as u32,
                    rust_decimal::RoundingStrategy::ToZero,
                );
            if sz_rounded <= rust_decimal_macros::dec!(0) {
                error!(
                    "Hyperliquid place: size {} rounds to 0 at sz_decimals={} on cloid={:?} — dropping order",
                    order.size, meta.sz_decimals, order.client_order_id,
                );
                // Synthesise a PlacingError so the strategy can clean up
                // the local position (sweep_stale_pending_exits also
                // catches it as a last resort).
                send(sender, MmCommand::PlacingError(MmPlacingOrderError {
                    order: order.clone(),
                    error: anyhow::anyhow!(
                        "size {} rounds to 0 at sz_decimals={}", order.size, meta.sz_decimals
                    ),
                }));
                // pending_places untouched — there is no order on the wire
                // to wait for an ack on.  The wasted req_id is harmless.
                return Ok(());
            }

            let req = OrderRequest {
                asset,
                is_buy:      order.side == crate::model::StrategySide::Buy,
                limit_px,
                sz:          sz_rounded,
                reduce_only: order.reduce_only,
                order_type:  OrderTypePlacement::Limit { tif },
                cloid,
            };
            (
                Action::Order(BatchOrder { orders: vec![req], grouping: OrderGrouping::Na }),
                true, Some(order), None,
            )
        }
        HplCmd::Cancel(cancel) => {
            let asset = w.coin_to_meta.get(&cancel.market_name)
                .or_else(|| w.coin_to_meta.get(
                    cancel.market_name.strip_suffix("USDT")
                        .or_else(|| cancel.market_name.strip_suffix("USDC"))
                        .unwrap_or(&cancel.market_name)))
                .map(|m| m.asset)
                .unwrap_or(0);
            let oid = cancel.order_id.as_str().parse::<u64>().unwrap_or(0);
            (
                Action::Cancel(BatchCancel { cancels: vec![Cancel { asset, oid }] }),
                false, None, Some(cancel),
            )
        }
    };

    let signed = action.sign_sync(&w.signer, nonce, w.vault_address, None, Chain::Mainnet)?;
    let envelope = WsPostEnvelope {
        method: "post",
        id,
        request: WsPostRequest { r#type: "action", payload: &signed },
    };
    let json = serde_json::to_string(&envelope)?;
    socket.send(WsMessage::Text(json.into()))?;
    debug!("Hyperliquid WS post id={id} nonce={nonce} is_place={is_place}");

    match cmd {
        HplCmd::Place(order)   => { w.pending_places.insert(id, order); }
        HplCmd::Cancel(cancel) => { w.pending_cancels.insert(id, cancel); }
    }
    Ok(())
}

/// Handle `{"channel":"post","data":{"id":N,"response":{...}}}` responses.
fn handle_post_response(
    data:   &RawValue,
    w:      &mut HplWsState,
    sender: &CrossbeamSender<MmCommand>,
) {
    let data: serde_json::Value = match serde_json::from_str(data.get()) {
        Ok(v) => v,
        Err(e) => { error!("Hyperliquid post response parse error: {}", e); return; }
    };
    let id      = data["id"].as_u64().unwrap_or(0) as u32;
    let resp    = &data["response"];
    let rtype   = resp["type"].as_str().unwrap_or("");

    match rtype {
        "action" => {
            let status = resp["payload"]["status"].as_str().unwrap_or("");
            if status == "ok" {
                // Inspect the first status entry.  Three shapes are possible
                // depending on whether the order rested, filled immediately
                // (IOC / aggressive limit) or was rejected per-order:
                //   { "resting": { "oid": N } }
                //   { "filled":  { "totalSz": "0.5", "avgPx": "85.701", "oid": N } }
                //   { "error":   "Order has zero size." }   (or similar)
                if let Some(order) = w.pending_places.remove(&id) {
                    let s = &resp["payload"]["response"]["data"]["statuses"];
                    let entry = s.get(0).cloned().unwrap_or(serde_json::Value::Null);

                    if let Some(oid) = entry["resting"]["oid"].as_u64() {
                        // Resting maker — order is live on the book.
                        use crate::model::{StrategyOrderStatus, OrderId};
                        let mut confirmed = order.clone();
                        confirmed.order_id = OrderId::from_i64(oid as i64);
                        confirmed.status   = StrategyOrderStatus::New;
                        send(sender, MmCommand::OrderInfo(Box::new(confirmed)));
                        debug!("Hyperliquid WS place confirmed (resting): oid={oid} req_id={id}");
                    } else if let Some(filled) = entry.get("filled") {
                        // IOC / immediate fill — populate the fill fields so
                        // the strategy can advance the Position state machine
                        // and place the exit leg.
                        use crate::model::{StrategyOrderStatus, OrderId};
                        use rust_decimal::Decimal;
                        use std::str::FromStr;
                        let oid     = filled["oid"].as_u64().unwrap_or(0);
                        let total   = filled["totalSz"].as_str()
                            .and_then(|s| Decimal::from_str(s).ok())
                            .unwrap_or(order.size);
                        let avg_px  = filled["avgPx"].as_str()
                            .and_then(|s| Decimal::from_str(s).ok())
                            .unwrap_or(order.price);
                        let mut confirmed = order.clone();
                        confirmed.order_id          = OrderId::from_i64(oid as i64);
                        confirmed.status            = StrategyOrderStatus::Filled;
                        confirmed.last_filled_size  = total;
                        confirmed.cumulative_size   = total;
                        confirmed.cumulative_amount = total * avg_px;
                        confirmed.remaining_size    = (order.size - total).max(rust_decimal_macros::dec!(0));
                        confirmed.price             = avg_px;
                        confirmed.creation_time     = Some(chrono::Utc::now());
                        confirmed.trade_time        = Some(chrono::Utc::now());
                        send(sender, MmCommand::OrderInfo(Box::new(confirmed)));
                        debug!("Hyperliquid WS place confirmed (filled): oid={oid} sz={total} avg_px={avg_px} req_id={id}");
                    } else if let Some(err) = entry["error"].as_str() {
                        // Per-order rejection.  Surface as PlacingError so
                        // the strategy can clean up the local Position.
                        error!("Hyperliquid WS per-order error (req_id={id}): {err}");
                        send(sender, MmCommand::PlacingError(MmPlacingOrderError {
                            order, error: anyhow::anyhow!("HL: {err}"),
                        }));
                    } else {
                        // Unknown success shape — log so we can extend later.
                        debug!("Hyperliquid WS place response (req_id={id}) unrecognized status entry: {}", entry);
                    }
                }
                if let Some(cancel) = w.pending_cancels.remove(&id) {
                    // Emit OrderCancelResult — NOT a synthetic OrderInfo.
                    // OrderInfo's cancel-stub path wholesale-clones the
                    // partial MmOrder onto the position's entry/exit slot,
                    // erasing side/order_type/price (the cancel ack only
                    // knows cloid/oid/market_name).  That used to flip a
                    // Sell exit into a Buy default and caused inventory
                    // to accumulate.  OrderCancelResult routes through
                    // Position::order_cancel_update_and_change_status,
                    // which sets status to Canceled without touching the
                    // rest of the order fields.
                    send(sender, MmCommand::OrderCancelResult(MmOrderCancelResult {
                        cancel,
                        success: true,
                        error:   None,
                    }));
                    debug!("Hyperliquid WS cancel confirmed: req_id={id}");
                }
            } else {
                let err_msg = resp["payload"]["response"].to_string();
                error!("Hyperliquid WS action rejected (id={id}): {err_msg}");
                if let Some(order) = w.pending_places.remove(&id) {
                    send(sender, MmCommand::PlacingError(MmPlacingOrderError {
                        order, error: anyhow::anyhow!("HL rejected: {err_msg}"),
                    }));
                } else if let Some(cancel) = w.pending_cancels.remove(&id) {
                    send(sender, MmCommand::OrderCancelResult(MmOrderCancelResult {
                        cancel, error: Some(anyhow::anyhow!("HL rejected: {err_msg}")), success: false,
                    }));
                }
            }
        }
        "error" => {
            let msg = resp["payload"].as_str().unwrap_or("unknown error");
            error!("Hyperliquid WS post error (id={id}): {msg}");
            if let Some(order) = w.pending_places.remove(&id) {
                send(sender, MmCommand::PlacingError(MmPlacingOrderError {
                    order, error: anyhow::anyhow!("HL error: {msg}"),
                }));
            } else if let Some(cancel) = w.pending_cancels.remove(&id) {
                send(sender, MmCommand::OrderCancelResult(MmOrderCancelResult {
                    cancel, error: Some(anyhow::anyhow!("HL error: {msg}")), success: false,
                }));
            }
        }
        _ => debug!("Hyperliquid WS post response id={id} type={rtype}"),
    }
}

// ── HplWsApi ──────────────────────────────────────────────────────────────────

/// [`ExchangeCommunication`] that routes orders/cancels to the HL stream thread
/// via a crossbeam channel.  All methods are **fully synchronous** — no tokio
/// spawn, no async overhead on the hot path.
pub struct HplWsApi {
    cmd_tx:         crossbeam_channel::Sender<HplCmd>,
    /// Wallet address used for REST balance queries at startup.
    wallet_address: String,
    db:             Arc<DatabaseConnection>,
}

impl std::fmt::Debug for HplWsApi {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HplWsApi").finish_non_exhaustive()
    }
}

impl HplWsApi {
    pub fn new(
        cmd_tx:         crossbeam_channel::Sender<HplCmd>,
        wallet_address: String,
        db:             Arc<DatabaseConnection>,
    ) -> Self {
        Self { cmd_tx, wallet_address, db }
    }
}

impl crate::model::ExchangeDatabase for HplWsApi {
    fn db(&self) -> Arc<DatabaseConnection> { self.db.clone() }
}

impl crate::model::ExchangeCommunication for HplWsApi {
    fn send_order_request(&self, order: MmOrder) -> Option<MmOrder> {
        if let Err(e) = self.cmd_tx.try_send(HplCmd::Place(order)) {
            error!("HplWsApi: cmd channel error: {e}");
        }
        None
    }

    fn cancel_order(&self, order_cancel: MmOrderCancel) -> bool {
        if let Err(e) = self.cmd_tx.try_send(HplCmd::Cancel(order_cancel)) {
            error!("HplWsApi: cmd channel error: {e}");
        }
        false
    }

    fn cancel_replace_order(&self, _: MmOrderModify) {
        unimplemented!("Hyperliquid does not support cancel-replace atomically")
    }

    fn is_cancel_replace_atomic(&self) -> bool { false }

    fn request_account_balance_update(&self) -> Vec<Balance> {
        let addr_str = self.wallet_address.clone();
        let result = tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(async move {
                let client  = hypercore::mainnet();
                let address: hypersdk::Address = addr_str.parse()
                    .map_err(|e| format!("invalid HL address: {:?}", e))?;
                let state = client.clearinghouse_state(address, None).await
                    .map_err(|e| format!("clearinghouse_state failed: {:?}", e))?;
                info!("HL REST clearinghouse_state raw: {:?}", state);

                let mut balances: Vec<Balance> = state.asset_positions.iter()
                    .map(|ap| Balance { name: ap.position.coin.clone(), position: ap.position.szi })
                    .collect();

                // For unified accounts USDC lives in spot, not in perp clearinghouse.
                // Try perp margin_summary first; fall back to spot user_balances.
                let perp_usdc = state.margin_summary.account_value;
                if perp_usdc > rust_decimal::Decimal::ZERO {
                    balances.push(Balance { name: "USDC".to_string(), position: perp_usdc });
                } else {
                    let spot = client.user_balances(address).await
                        .map_err(|e| format!("user_balances failed: {:?}", e))?;
                    info!("HL REST user_balances raw: {:?}", spot);
                    if let Some(usdc) = spot.iter().find(|b| b.coin == "USDC") {
                        if usdc.total > rust_decimal::Decimal::ZERO {
                            balances.push(Balance { name: "USDC".to_string(), position: usdc.total });
                        }
                    }
                }
                Ok::<Vec<Balance>, String>(balances)
            })
        });
        match result {
            Ok(b)  => {
                info!("HplWsApi balances: {:?}", b);
                b
            }
            Err(e) => { error!("HplWsApi balance fetch: {e}"); vec![] }
        }
    }

    fn get_best_book(&self, market: &StrategyMarket) -> tokio::task::JoinHandle<anyhow::Result<BestBook>> {
        let coin        = market.base.clone();
        let market_name = market.name_clone();
        let market_type = market.market_type;
        tokio::spawn(async move {
            let client  = hypercore::mainnet();
            let mids    = client.all_mids(None).await
                .map_err(|e| anyhow::anyhow!("HplWsApi all_mids: {}", e))?;
            let mid     = mids.get(&coin).copied()
                .ok_or_else(|| anyhow::anyhow!("coin {} not found in all_mids", coin))?;
            let hs      = rust_decimal_macros::dec!(0.5);
            let mut bb  = match market_type {
                MarketType::Perpetual => BestBook::new_perp(crate::model::ExchangeName::Hyperliquid, &market_name),
                _ => BestBook::new_spot(crate::model::ExchangeName::Hyperliquid, &market_name),
            };
            bb.set_bid(mid - hs, rust_decimal_macros::dec!(0));
            bb.set_ask(mid + hs, rust_decimal_macros::dec!(0));
            Ok(bb)
        })
    }
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use std::sync::{Arc, atomic::{AtomicBool, Ordering}};

    use crossbeam_channel::unbounded;
    use tracing::info;

    use crate::model::{ExchangeName, MmCommand, StrategyMarket};
    use super::start_hyperliquid_stream_thread;

    fn init() {
        let _ = rustls::crypto::ring::default_provider().install_default();
        crate::common_test::init_logger();
    }

    fn sol_perp_market() -> StrategyMarket {
        StrategyMarket::new_fut(ExchangeName::Hyperliquid, "SOL-USD-PERP", "SOL", "USD")
    }

    /// HL `PriceTick::for_perp(sz_decimals=2)` (SOL) must enforce both the
    /// 5-significant-figures cap and the `max_decimals = 6 - sz_decimals = 4`
    /// rule.  Production regression: 87.7875 has 4 decimals (within the
    /// decimal cap) but 6 sig figs (violates the sig-fig cap), and HL
    /// rejected it as "Price must be divisible by tick size".
    #[test]
    fn test_perp_price_tick_rounds_87_7875_to_5_sig_figs() {
        use rust_decimal_macros::dec;
        let tick = super::hypercore::PriceTick::for_perp(2);
        let rounded = tick.round(dec!(87.7875)).unwrap();
        assert_eq!(rounded, dec!(87.787),
            "87.7875 must collapse to 5 sig figs (banker's rounds half down here)");
        // Smaller magnitude — sig-fig limit isn't binding, decimal cap is.
        let rounded_small = tick.round(dec!(0.012345)).unwrap();
        assert_eq!(rounded_small.scale() <= 4, true,
            "perp price scale must respect max_decimals = 4 for sz_decimals=2");
    }

    /// Unit-test helper that runs [`super::handle_post_response`] against a
    /// hand-crafted response and returns the resulting `MmCommand`s.
    /// Bypasses the WS plumbing entirely.
    fn run_post_response(
        response_json: &str,
        pending: super::MmOrder,
        req_id: u32,
    ) -> Vec<MmCommand> {
        use std::collections::HashMap;
        use serde_json::value::RawValue;
        let mut w = super::HplWsState {
            signer:          "0x0000000000000000000000000000000000000000000000000000000000000001"
                .parse().unwrap(),
            vault_address:   None,
            coin_to_meta:    Arc::new(HashMap::new()),
            cmd_rx:          crossbeam_channel::bounded(1).1,
            req_id,
            last_nonce:      0,
            pending_places:  HashMap::from([(req_id, pending)]),
            pending_cancels: HashMap::new(),
            cloid_translation: HashMap::new(),
        };
        let raw: Box<RawValue> = serde_json::from_str(response_json).unwrap();
        let (tx, rx) = unbounded::<MmCommand>();
        super::handle_post_response(&raw, &mut w, &tx);
        drop(tx);
        rx.try_iter().collect()
    }

    fn buy_order(size: f64, price: f64) -> super::MmOrder {
        use rust_decimal::Decimal;
        use std::str::FromStr;
        super::MmOrder {
            market_name:     "SOLUSDC".to_string(),
            client_order_id: Some("test-cloid".to_string()),
            price:           Decimal::from_str(&format!("{price}")).unwrap(),
            size:            Decimal::from_str(&format!("{size}")).unwrap(),
            side:            crate::model::StrategySide::Buy,
            ..super::MmOrder::default()
        }
    }

    /// Resting maker confirmation → OrderInfo with status=New.
    #[test]
    fn test_handle_post_response_resting() {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let resp = r#"{
            "id": 7,
            "response": {
                "type": "action",
                "payload": {
                    "status": "ok",
                    "response": { "type": "order", "data": { "statuses": [{ "resting": { "oid": 12345 } }] } }
                }
            }
        }"#;
        let msgs = run_post_response(resp, buy_order(0.5, 85.70), 7);
        assert_eq!(msgs.len(), 1, "exactly one OrderInfo expected");
        match &msgs[0] {
            MmCommand::OrderInfo(o) => {
                assert_eq!(o.status, crate::model::StrategyOrderStatus::New);
                assert_eq!(format!("{:?}", o.order_id).contains("12345"), true);
            }
            other => panic!("expected OrderInfo, got {:?}", other),
        }
    }

    /// IOC immediate fill → OrderInfo with status=Filled and populated
    /// last_filled_size / cumulative_size / cumulative_amount / price.
    #[test]
    fn test_handle_post_response_filled() {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let resp = r#"{
            "id": 8,
            "response": {
                "type": "action",
                "payload": {
                    "status": "ok",
                    "response": { "type": "order", "data": { "statuses": [
                        { "filled": { "totalSz": "0.5", "avgPx": "85.701", "oid": 99 } }
                    ] } }
                }
            }
        }"#;
        let msgs = run_post_response(resp, buy_order(0.5, 85.70), 8);
        assert_eq!(msgs.len(), 1);
        match &msgs[0] {
            MmCommand::OrderInfo(o) => {
                use rust_decimal_macros::dec;
                assert_eq!(o.status,            crate::model::StrategyOrderStatus::Filled);
                assert_eq!(o.last_filled_size,  dec!(0.5));
                assert_eq!(o.cumulative_size,   dec!(0.5));
                assert_eq!(o.cumulative_amount, dec!(0.5) * dec!(85.701));
                assert_eq!(o.price,             dec!(85.701));
                assert!(o.creation_time.is_some(), "filled order must have creation_time");
            }
            other => panic!("expected OrderInfo, got {:?}", other),
        }
    }

    /// Per-order error response → PlacingError command emitted, position
    /// gets a chance to clean up.
    #[test]
    fn test_handle_post_response_per_order_error() {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let resp = r#"{
            "id": 9,
            "response": {
                "type": "action",
                "payload": {
                    "status": "ok",
                    "response": { "type": "order", "data": { "statuses": [
                        { "error": "Order has zero size." }
                    ] } }
                }
            }
        }"#;
        let msgs = run_post_response(resp, buy_order(0.5, 85.70), 9);
        assert_eq!(msgs.len(), 1);
        assert!(matches!(msgs[0], MmCommand::PlacingError(_)),
            "per-order error must emit PlacingError, got {:?}", msgs[0]);
    }

    /// Connects to the live Hyperliquid WebSocket and waits for 5 BBO updates.
    /// Logs each update as it arrives.
    #[test]
    #[ignore = "live network test — run with `cargo test -- --ignored`"]
    fn test_live_bbo_5_updates() {
        init();
        let (tx, rx) = unbounded::<MmCommand>();
        let shutdown = Arc::new(AtomicBool::new(false));
        let market   = sol_perp_market();

        let handle = start_hyperliquid_stream_thread(&market, tx, Arc::clone(&shutdown), None, None, true);

        let mut count = 0usize;
        while count < 5 {
            match rx.recv() {
                Ok(MmCommand::BestBook(bb)) => {
                    count += 1;
                    info!("[bbo {}/5] bid={} ask={} market={}",
                        count, bb.bid_price(), bb.ask_price(), bb.market_name);
                }
                Ok(_) => {}
                Err(e) => {
                    panic!("channel error: {}", e);
                }
            }
        }

        shutdown.store(true, Ordering::Relaxed);
        drop(handle);
        info!("test_live_bbo_5_updates: received {} BBO updates", count);
    }

    /// Connects to the live Hyperliquid WebSocket and waits for 5 trade updates.
    /// Logs each trade as it arrives.
    #[test]
    #[ignore = "live network test — run with `cargo test -- --ignored`"]
    fn test_live_trades_5_updates() {
        init();
        let (tx, rx) = unbounded::<MmCommand>();
        let shutdown = Arc::new(AtomicBool::new(false));
        let market   = sol_perp_market();

        let handle = start_hyperliquid_stream_thread(&market, tx, Arc::clone(&shutdown), None, None, true);

        let mut count = 0usize;
        while count < 5 {
            match rx.recv() {
                Ok(MmCommand::OrderFilled(trade)) => {
                    count += 1;
                    info!("[trade {}/5] price={} size={} buyer_maker={} market={}",
                        count, trade.price, trade.size, trade.is_buyer_maker, trade.market_name);
                }
                Ok(_) => {}
                Err(e) => {
                    panic!("channel error: {}", e);
                }
            }
        }

        shutdown.store(true, Ordering::Relaxed);
        drop(handle);
        info!("test_live_trades_5_updates: received {} trade updates", count);
    }
}
