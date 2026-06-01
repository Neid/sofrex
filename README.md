# Sofrex

A Rust workspace for cryptocurrency market making and quantitative trading
research. It connects to exchange WebSocket and REST APIs, runs configurable
quoting strategies over live order-book data, tracks P&L, persists fills to
PostgreSQL, and serves a live web dashboard.

This is a public, self-contained subset of a larger private trading system,
shared to demonstrate the engineering: async exchange integrations, a strategy
abstraction, a gRPC-fed dashboard, and a SQL-backed analytics pipeline. The
runnable strategy here is the classic Avellaneda-Stoikov model; the live
production strategies are not included.

## Workspace

| Crate | Description |
|-------|-------------|
| `mm` | Core engine: exchange integrations (Binance, MEXC, KuCoin, Hyperliquid, Bitget), the `StrategyCalc` strategy trait, Avellaneda-Stoikov and step strategies, P&L tracking, and a SQL diagnostics report. |
| `dashboard` | Axum web dashboard. Live strategy metrics over gRPC plus P&L and fill-rate views read from PostgreSQL. |
| `microprice` | Cross-venue micro-pricing signal built from two order-book feeds. |
| `sniping` | Latency and cross-venue arbitrage execution. |
| `fdusd` | BTC against USD/FDUSD arbitrage maker. |
| `options` | Black-Scholes option pricing and greeks (library). |
| `entity` | SeaORM database entities. |
| `migration` | PostgreSQL schema migrations. |
| `rpc` | Protobuf and gRPC service definitions shared by the engine and dashboard. |

## Architecture

```
Exchange WebSocket / REST
        |
        v
  Best book / depth updates
        |
        v
  StrategyCalc::update_*  ->  StrategyAction (quote / take / hold)
        |                         |
        v                         v
   order routing            P&L and metrics
        |                         |
        v                         v
   exchange API          PostgreSQL  +  gRPC  ->  dashboard
```

Every strategy implements one trait:

```rust
pub trait StrategyCalc {
    fn update_best_book(&mut self, bbo: &BestBook) -> StrategyAction;
    fn update_order_book(&mut self, lob: &LimitOrderBook) -> StrategyAction;
    fn update_fill_data(&mut self, fill: &dyn StrategyTrade) -> StrategyAction;
    fn current_pnl(&self) -> Decimal;
    fn current_position(&self) -> Decimal;
    // ...
}
```

## Build

Requires a recent stable Rust toolchain. The `rpc` crate compiles Protobuf, so
`protoc` should be available on the system.

```bash
cargo build --workspace
```

Exchange client libraries are pulled as git dependencies, so a clean checkout
builds with no extra setup. The dashboard's database queries are checked at
runtime, so the workspace compiles without a database connection.

## Run the demo

The default binary streams the live Binance spot book for BTCUSDC and runs the
Avellaneda-Stoikov model on it, printing the bid and ask it would quote. It is
strictly read-only: no API keys are used and no orders are ever placed.

```bash
cargo run -p mm
```

## Dashboard and analytics

The dashboard and the diagnostics report read from a PostgreSQL database of
recorded fills. Point `DATABASE_URL` at a database, apply the migrations, then:

```bash
# apply schema
cd migration && cargo run -- up

# serve the live dashboard
cargo run -p dashboard

# generate an HTML diagnostics report (adverse selection, fill rate, P&L)
cargo run -p mm --bin diagnose
```

## Configuration

Runtime configuration is read from a `.env` file (not committed):

```
DATABASE_URL=postgres://user:password@localhost:5432/sofrex

# Dashboard login. If unset, defaults to admin / changeme, which must be
# overridden before exposing the dashboard anywhere.
DASHBOARD_USER=admin
DASHBOARD_PASSWORD=changeme
```

The dashboard reads its login from `DASHBOARD_USER` and `DASHBOARD_PASSWORD`;
no credentials are baked into the binary.

Trading against a live account additionally needs exchange API credentials;
the demo binary does not require any.

## Conventions

- `rust_decimal::Decimal` is used for all prices, sizes, and P&L; never `f64`.
- Async runtime is Tokio.
- Database access uses SeaORM entities and `sqlx` for reporting queries.

## Disclaimer

For educational and demonstration purposes. Trading cryptocurrencies carries
substantial risk. Nothing here is financial advice.
