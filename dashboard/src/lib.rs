pub mod auth;
pub mod db;
pub mod market_stream;
pub mod grpc_client;
pub mod model;
pub mod pnl;
pub mod routes;
pub mod server;
pub mod templates;

pub use model::{
    BalanceEntry, ChartPoint, ConnectionEntry, ConnectionInfo, ConnectionRegistry,
    DashboardState, EarningsPoint, MarketInfo, MarketPoint, PositionPoint,
    StrategyStats, TradePoint, slugify,
};
pub use mm::strategy::TradingMetrics;
pub use pnl::{PnlReport, fetch_pnl, fetch_pnl_all, fetch_pnl_for_strategy_id, fetch_pnl_by_strategy, pnl_from_csv, pnl_all_markets_from_csv};
pub use server::{DashboardConfig, serve};
