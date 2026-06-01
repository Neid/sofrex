use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, atomic::{AtomicBool, Ordering}};
use tokio::sync::{broadcast, RwLock};

pub use mm::strategy::TradingMetrics;
pub use crate::pnl::PnlReport;

pub const CHART_WINDOW_MS:  i64   = 5 * 3600 * 1000; // 5 hours
pub const TRADE_WINDOW_MS:  i64   = 5 * 3600 * 1000; // 5 hours
pub const MARKET_HISTORY:   usize = 300;
pub const EARNINGS_HISTORY: usize = 1080; // 3h at 10s

// ── Point types ───────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChartPoint {
    pub ts: i64,
    pub value: f64,
    pub label: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TradePoint {
    pub ts:     i64,
    pub price:  f64,
    pub qty:    f64,
    pub is_buy: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct StrategyStats {
    pub symbol: String,
    pub exchange: String,
    pub position: Decimal,
    pub pnl_bps: Decimal,
    pub pnl_value: Decimal,
    pub trade_count: u64,
    pub win_rate: Decimal,
    pub updated_at: DateTime<Utc>,
}

// ── Multi-market charts ───────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct MarketInfo {
    pub id: String,
    pub name: String,
    pub exchange: String,
    pub market_type: String,
    pub base: String,
    pub quote: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MarketPoint {
    pub ts: i64,
    pub market_id: String,
    pub bid: f64,
    pub ask: f64,
    pub wmid: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PositionPoint {
    pub ts: i64,
    pub position: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EarningsPoint {
    pub ts: i64,
    pub pnl: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct BalanceEntry {
    pub asset:  String,
    pub free:   f64,
    pub locked: f64,
}

// ── Per-connection shared state ───────────────────────────────────────────────

pub struct DashboardState {
    pub chart_tx: broadcast::Sender<ChartPoint>,
    pub history: Arc<RwLock<VecDeque<ChartPoint>>>,
    pub trade_tx: broadcast::Sender<TradePoint>,
    pub trade_history: Arc<RwLock<VecDeque<TradePoint>>>,
    pub stats: Arc<RwLock<Vec<StrategyStats>>>,
    pub market_tx: broadcast::Sender<MarketPoint>,
    pub market_infos: Arc<RwLock<Vec<MarketInfo>>>,
    pub market_history: Arc<RwLock<HashMap<String, VecDeque<MarketPoint>>>>,
    pub metrics: Arc<RwLock<TradingMetrics>>,
    pub position_history: Arc<RwLock<VecDeque<PositionPoint>>>,
    pub pnl_report: Arc<RwLock<Option<PnlReport>>>,
    pub earnings_history: Arc<RwLock<VecDeque<EarningsPoint>>>,
    pub connected: Arc<AtomicBool>,
    pub balances: Arc<RwLock<Vec<BalanceEntry>>>,
}

impl DashboardState {
    pub fn new() -> Arc<Self> {
        let (chart_tx, _)  = broadcast::channel(1024);
        let (trade_tx, _)  = broadcast::channel(1024);
        let (market_tx, _) = broadcast::channel(1024);
        Arc::new(Self {
            chart_tx,
            history: Arc::new(RwLock::new(VecDeque::new())),
            trade_tx,
            trade_history: Arc::new(RwLock::new(VecDeque::new())),
            stats: Arc::new(RwLock::new(Vec::new())),
            market_tx,
            market_infos: Arc::new(RwLock::new(Vec::new())),
            market_history: Arc::new(RwLock::new(HashMap::new())),
            metrics: Arc::new(RwLock::new(TradingMetrics::default())),
            position_history: Arc::new(RwLock::new(VecDeque::with_capacity(MARKET_HISTORY))),
            pnl_report: Arc::new(RwLock::new(None)),
            earnings_history: Arc::new(RwLock::new(VecDeque::with_capacity(EARNINGS_HISTORY))),
            connected: Arc::new(AtomicBool::new(false)),
            balances: Arc::new(RwLock::new(Vec::new())),
        })
    }

    pub async fn push_trade_point(&self, point: TradePoint) {
        let mut h = self.trade_history.write().await;
        let cutoff = point.ts - TRADE_WINDOW_MS;
        while h.front().map_or(false, |p| p.ts < cutoff) { h.pop_front(); }
        h.push_back(point.clone());
        drop(h);
        let _ = self.trade_tx.send(point);
    }

    pub async fn push_chart_point(&self, point: ChartPoint) {
        let mut h = self.history.write().await;
        let cutoff = point.ts - CHART_WINDOW_MS;
        while h.front().map_or(false, |p| p.ts < cutoff) { h.pop_front(); }
        h.push_back(point.clone());
        drop(h);
        let _ = self.chart_tx.send(point);
    }

    pub async fn set_stats(&self, stats: Vec<StrategyStats>) {
        *self.stats.write().await = stats;
    }

    pub async fn push_market_point(&self, point: MarketPoint) {
        let mut histories = self.market_history.write().await;
        let h = histories
            .entry(point.market_id.clone())
            .or_insert_with(|| VecDeque::with_capacity(MARKET_HISTORY));
        if h.len() >= MARKET_HISTORY { h.pop_front(); }
        h.push_back(point.clone());
        drop(histories);
        let _ = self.market_tx.send(point);
    }

    pub async fn set_market_infos(&self, infos: Vec<MarketInfo>) {
        *self.market_infos.write().await = infos;
    }

    pub async fn set_pnl_report(&self, report: PnlReport) {
        let ts  = Utc::now().timestamp_millis();
        let pnl: f64 = report.summary.net_pnl_usdt.try_into().unwrap_or(0.0);
        {
            let mut h = self.earnings_history.write().await;
            if h.len() >= EARNINGS_HISTORY { h.pop_front(); }
            h.push_back(EarningsPoint { ts, pnl });
        }
        *self.pnl_report.write().await = Some(report);
    }

    pub async fn set_balances(&self, entries: Vec<BalanceEntry>) {
        *self.balances.write().await = entries;
    }

    pub async fn set_metrics(&self, m: TradingMetrics) {
        let pt = PositionPoint { ts: Utc::now().timestamp_millis(), position: m.position };
        {
            let mut h = self.position_history.write().await;
            if h.len() >= MARKET_HISTORY { h.pop_front(); }
            h.push_back(pt);
        }
        *self.metrics.write().await = m;
    }
}

// ── Connection registry ───────────────────────────────────────────────────────

/// JSON-serializable snapshot of a connection's status (for the API).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectionInfo {
    pub id:             String,
    pub label:          String,
    pub addr:           String,
    pub connected:      bool,
    pub strategy_name:  Option<String>,
    pub strategy_db_id: Option<i32>,
}

/// One live connection to a strategy gRPC server.
pub struct ConnectionEntry {
    pub id:             String,
    pub label:          String,
    pub addr:           String,
    pub state:          Arc<DashboardState>,
    pub grpc_started:   AtomicBool,
    /// Set to true by `ConnectionRegistry::remove` to signal the gRPC task to stop.
    pub removed:        Arc<AtomicBool>,
    pub strategy_name:  Option<String>,
    pub strategy_db_id: Option<i32>,
}

/// Registry of all active connections. New connections can be added at runtime.
pub struct ConnectionRegistry {
    entries: RwLock<Vec<Arc<ConnectionEntry>>>,
}

impl ConnectionRegistry {
    pub fn new() -> Arc<Self> {
        Arc::new(Self { entries: RwLock::new(Vec::new()) })
    }

    /// Add a connection. Returns the new entry (so the caller can spawn a gRPC task).
    /// If an entry with the same id already exists, returns the existing one unchanged.
    pub async fn add(
        &self,
        label:          String,
        addr:           String,
        strategy_name:  Option<String>,
        strategy_db_id: Option<i32>,
    ) -> Arc<ConnectionEntry> {
        let id = slugify(&label);
        {
            let guard = self.entries.read().await;
            if let Some(existing) = guard.iter().find(|e| e.id == id) {
                return Arc::clone(existing);
            }
        }
        let entry = Arc::new(ConnectionEntry {
            id,
            label,
            addr,
            state: DashboardState::new(),
            grpc_started:   AtomicBool::new(false),
            removed:        Arc::new(AtomicBool::new(false)),
            strategy_name,
            strategy_db_id,
        });
        self.entries.write().await.push(Arc::clone(&entry));
        entry
    }

    pub async fn list(&self) -> Vec<Arc<ConnectionEntry>> {
        self.entries.read().await.clone()
    }

    pub async fn list_info(&self) -> Vec<ConnectionInfo> {
        self.entries.read().await.iter().map(|e| ConnectionInfo {
            id:             e.id.clone(),
            label:          e.label.clone(),
            addr:           e.addr.clone(),
            connected:      e.state.connected.load(Ordering::Relaxed),
            strategy_name:  e.strategy_name.clone(),
            strategy_db_id: e.strategy_db_id,
        }).collect()
    }

    /// Remove a connection by id. Sets its `removed` flag so the gRPC task exits
    /// at the next reconnect cycle.
    pub async fn remove(&self, id: &str) {
        let mut entries = self.entries.write().await;
        if let Some(entry) = entries.iter().find(|e| e.id == id) {
            entry.removed.store(true, Ordering::Relaxed);
        }
        entries.retain(|e| e.id != id);
    }

    pub async fn get(&self, id: &str) -> Option<Arc<ConnectionEntry>> {
        self.entries.read().await.iter().find(|e| e.id == id).cloned()
    }

    pub async fn first(&self) -> Option<Arc<ConnectionEntry>> {
        self.entries.read().await.first().cloned()
    }
}

/// Convert a human label into a URL-safe slug used as the connection id.
pub fn slugify(s: &str) -> String {
    s.to_lowercase()
        .chars()
        .map(|c| if c.is_alphanumeric() { c } else { '-' })
        .collect::<String>()
        .split('-')
        .filter(|p| !p.is_empty())
        .collect::<Vec<_>>()
        .join("-")
}
