use anyhow::Result;
use chrono::{DateTime, NaiveDateTime, Timelike, Utc};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use std::collections::BTreeMap;
use std::path::Path;
use std::str::FromStr;

// ── Data structures ───────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PnlSummary {
    pub market_name: String,
    pub strategy_name: Option<String>,
    pub first_order: Option<DateTime<Utc>>,
    pub last_order: Option<DateTime<Utc>>,
    pub total_fills: i64,
    pub net_pnl_usdt: Decimal,
    pub net_position: Decimal,
    pub total_bought: Decimal,
    pub total_sold: Decimal,
    pub avg_buy_price: Decimal,
    pub avg_sell_price: Decimal,
    /// Price of the most recent fill — used to mark open inventory to market.
    pub last_price: Decimal,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PnlHour {
    pub hour: DateTime<Utc>,
    pub pnl_usdt: Decimal,
    pub bought_qty: Decimal,
    pub sold_qty: Decimal,
    pub fill_events: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PnlReport {
    pub summary: PnlSummary,
    pub by_hour: Vec<PnlHour>,
}

// ── DB queries ────────────────────────────────────────────────────────────

pub async fn fetch_pnl(pool: &PgPool, market_name: &str) -> Result<PnlReport> {
    let summary = fetch_summary(pool, market_name).await?;
    let by_hour = fetch_by_hour(pool, market_name).await?;
    Ok(PnlReport { summary, by_hour })
}

async fn fetch_summary(pool: &PgPool, market_name: &str) -> Result<PnlSummary> {
    // Cast everything to TEXT/FLOAT8 to avoid sqlx type-mapping divergence
    // between the chrono / time feature flags and bigdecimal / rust_decimal.
    let row = sqlx::query_as::<_, SummaryRow>(
        r#"
        SELECT
            MIN(creation_time)::TEXT AS first_order,
            MAX(creation_time)::TEXT AS last_order,
            COUNT(DISTINCT order_id) AS total_fills,
            CAST(SUM(CASE WHEN side = 'sell' THEN filled_size * price ELSE 0 END)
               - SUM(CASE WHEN side = 'buy'  THEN filled_size * price ELSE 0 END) AS FLOAT8) AS net_pnl_usdt,
            CAST(SUM(CASE WHEN side = 'buy'  THEN filled_size ELSE 0 END)
               - SUM(CASE WHEN side = 'sell' THEN filled_size ELSE 0 END) AS FLOAT8) AS net_position,
            CAST(SUM(CASE WHEN side = 'buy'  THEN filled_size ELSE 0 END) AS FLOAT8) AS total_bought,
            CAST(SUM(CASE WHEN side = 'sell' THEN filled_size ELSE 0 END) AS FLOAT8) AS total_sold,
            CAST(SUM(CASE WHEN side = 'buy'  THEN filled_size * price ELSE 0 END)
               / NULLIF(SUM(CASE WHEN side = 'buy'  THEN filled_size ELSE 0 END), 0) AS FLOAT8) AS avg_buy_price,
            CAST(SUM(CASE WHEN side = 'sell' THEN filled_size * price ELSE 0 END)
               / NULLIF(SUM(CASE WHEN side = 'sell' THEN filled_size ELSE 0 END), 0) AS FLOAT8) AS avg_sell_price,
            CAST((SELECT price FROM mm_order
               WHERE status IN ('filled', 'partially_filled') AND market_name = $1
               ORDER BY COALESCE(trade_time, creation_time) DESC NULLS LAST
               LIMIT 1) AS FLOAT8) AS last_price,
            MAX(market_name) AS market_name
        FROM mm_order
        WHERE status IN ('filled', 'partially_filled')
          AND market_name = $1
        "#,
    )
    .bind(market_name)
    .fetch_one(pool)
    .await?;

    let parse_ts = |s: Option<String>| -> Option<DateTime<Utc>> {
        s.and_then(|t| chrono::NaiveDateTime::parse_from_str(&t, "%Y-%m-%d %H:%M:%S%.f")
            .ok()
            .map(|ndt| ndt.and_utc()))
    };

    let f = |v: Option<f64>| Decimal::from_str(&format!("{:.8}", v.unwrap_or(0.0))).unwrap_or(Decimal::ZERO);

    Ok(PnlSummary {
        market_name: market_name.to_string(),
        strategy_name: None,
        first_order: parse_ts(row.first_order),
        last_order: parse_ts(row.last_order),
        total_fills: row.total_fills,
        net_pnl_usdt: f(row.net_pnl_usdt),
        net_position: f(row.net_position),
        total_bought: f(row.total_bought),
        total_sold: f(row.total_sold),
        avg_buy_price: f(row.avg_buy_price),
        avg_sell_price: f(row.avg_sell_price),
        last_price: f(row.last_price),
    })
}

// ── Strategy-filtered DB queries (runtime SQL, no compile-time check) ─────────

#[derive(sqlx::FromRow)]
struct SummaryRow {
    first_order:    Option<String>,
    last_order:     Option<String>,
    total_fills:    i64,
    net_pnl_usdt:   Option<f64>,
    net_position:   Option<f64>,
    total_bought:   Option<f64>,
    total_sold:     Option<f64>,
    avg_buy_price:  Option<f64>,
    avg_sell_price: Option<f64>,
    last_price:     Option<f64>,
    market_name:    Option<String>,
}

#[derive(sqlx::FromRow)]
struct HourRow {
    hour:        Option<String>,
    pnl_usdt:    Option<f64>,
    bought_qty:  Option<f64>,
    sold_qty:    Option<f64>,
    fill_events: i64,
}

async fn fetch_summary_for_strategy(pool: &PgPool, strategy_id: i32, strategy_name: &str) -> Result<PnlSummary> {
    let row = sqlx::query_as::<_, SummaryRow>(
        r#"
        SELECT
            MIN(creation_time)::TEXT AS first_order,
            MAX(creation_time)::TEXT AS last_order,
            COUNT(DISTINCT order_id) AS total_fills,
            CAST(SUM(CASE WHEN side='sell' THEN filled_size*price ELSE 0 END)
               - SUM(CASE WHEN side='buy'  THEN filled_size*price ELSE 0 END) AS FLOAT8) AS net_pnl_usdt,
            CAST(SUM(CASE WHEN side='buy'  THEN filled_size ELSE 0 END)
               - SUM(CASE WHEN side='sell' THEN filled_size ELSE 0 END) AS FLOAT8) AS net_position,
            CAST(SUM(CASE WHEN side='buy'  THEN filled_size ELSE 0 END) AS FLOAT8) AS total_bought,
            CAST(SUM(CASE WHEN side='sell' THEN filled_size ELSE 0 END) AS FLOAT8) AS total_sold,
            CAST(SUM(CASE WHEN side='buy'  THEN filled_size*price ELSE 0 END)
               / NULLIF(SUM(CASE WHEN side='buy'  THEN filled_size ELSE 0 END),0) AS FLOAT8) AS avg_buy_price,
            CAST(SUM(CASE WHEN side='sell' THEN filled_size*price ELSE 0 END)
               / NULLIF(SUM(CASE WHEN side='sell' THEN filled_size ELSE 0 END),0) AS FLOAT8) AS avg_sell_price,
            CAST((SELECT price FROM mm_order
                  WHERE status IN ('filled','partially_filled') AND strategy_id=$1
                  ORDER BY COALESCE(trade_time,creation_time) DESC NULLS LAST LIMIT 1) AS FLOAT8) AS last_price,
            (SELECT market_name FROM mm_order WHERE strategy_id=$1 LIMIT 1) AS market_name
        FROM mm_order
        WHERE status IN ('filled','partially_filled') AND strategy_id=$1
        "#,
    )
    .bind(strategy_id)
    .fetch_one(pool)
    .await?;

    let parse_ts = |s: Option<String>| -> Option<DateTime<Utc>> {
        s.and_then(|t| chrono::NaiveDateTime::parse_from_str(&t, "%Y-%m-%d %H:%M:%S%.f")
            .ok().map(|ndt| ndt.and_utc()))
    };
    let f = |v: Option<f64>| Decimal::from_str(&format!("{:.8}", v.unwrap_or(0.0))).unwrap_or(Decimal::ZERO);

    Ok(PnlSummary {
        market_name:   row.market_name.unwrap_or_default(),
        strategy_name: Some(strategy_name.to_string()),
        first_order:   parse_ts(row.first_order),
        last_order:    parse_ts(row.last_order),
        total_fills:   row.total_fills,
        net_pnl_usdt:  f(row.net_pnl_usdt),
        net_position:  f(row.net_position),
        total_bought:  f(row.total_bought),
        total_sold:    f(row.total_sold),
        avg_buy_price: f(row.avg_buy_price),
        avg_sell_price: f(row.avg_sell_price),
        last_price:    f(row.last_price),
    })
}

async fn fetch_by_hour_for_strategy(pool: &PgPool, strategy_id: i32) -> Result<Vec<PnlHour>> {
    let rows = sqlx::query_as::<_, HourRow>(
        r#"
        SELECT
            DATE_TRUNC('hour', creation_time)::TEXT AS hour,
            CAST(SUM(CASE WHEN side='sell' THEN filled_size*price ELSE 0 END)
               - SUM(CASE WHEN side='buy'  THEN filled_size*price ELSE 0 END) AS FLOAT8) AS pnl_usdt,
            CAST(SUM(CASE WHEN side='buy'  THEN filled_size ELSE 0 END) AS FLOAT8) AS bought_qty,
            CAST(SUM(CASE WHEN side='sell' THEN filled_size ELSE 0 END) AS FLOAT8) AS sold_qty,
            COUNT(*) AS fill_events
        FROM mm_order
        WHERE status IN ('filled','partially_filled') AND strategy_id=$1
        GROUP BY 1 ORDER BY 1
        "#,
    )
    .bind(strategy_id)
    .fetch_all(pool)
    .await?;

    let parse_ts = |s: Option<String>| -> Option<DateTime<Utc>> {
        s.and_then(|t| chrono::NaiveDateTime::parse_from_str(&t, "%Y-%m-%d %H:%M:%S%.f")
            .ok().map(|ndt| ndt.and_utc()))
    };
    let f = |v: Option<f64>| Decimal::from_str(&format!("{:.8}", v.unwrap_or(0.0))).unwrap_or(Decimal::ZERO);

    Ok(rows.into_iter().filter_map(|r| {
        let hour = parse_ts(r.hour)?;
        Some(PnlHour { hour, pnl_usdt: f(r.pnl_usdt), bought_qty: f(r.bought_qty), sold_qty: f(r.sold_qty), fill_events: r.fill_events })
    }).collect())
}

/// Fetch PnL for a specific strategy by its database id.
pub async fn fetch_pnl_for_strategy_id(pool: &PgPool, strategy_id: i32, strategy_name: &str) -> Result<PnlReport> {
    let summary = fetch_summary_for_strategy(pool, strategy_id, strategy_name).await?;
    let by_hour = fetch_by_hour_for_strategy(pool, strategy_id).await?;
    Ok(PnlReport { summary, by_hour })
}

/// Fetch PnL aggregated across all orders (no market or strategy filter).
pub async fn fetch_pnl_all(pool: &PgPool) -> Result<PnlReport> {
    let row = sqlx::query_as::<_, SummaryRow>(
        r#"
        SELECT
            MIN(creation_time)::TEXT AS first_order,
            MAX(creation_time)::TEXT AS last_order,
            COUNT(DISTINCT order_id) AS total_fills,
            CAST(SUM(CASE WHEN side='sell' THEN filled_size*price ELSE 0 END)
               - SUM(CASE WHEN side='buy'  THEN filled_size*price ELSE 0 END) AS FLOAT8) AS net_pnl_usdt,
            CAST(SUM(CASE WHEN side='buy'  THEN filled_size ELSE 0 END)
               - SUM(CASE WHEN side='sell' THEN filled_size ELSE 0 END) AS FLOAT8) AS net_position,
            CAST(SUM(CASE WHEN side='buy'  THEN filled_size ELSE 0 END) AS FLOAT8) AS total_bought,
            CAST(SUM(CASE WHEN side='sell' THEN filled_size ELSE 0 END) AS FLOAT8) AS total_sold,
            CAST(SUM(CASE WHEN side='buy'  THEN filled_size*price ELSE 0 END)
               / NULLIF(SUM(CASE WHEN side='buy'  THEN filled_size ELSE 0 END),0) AS FLOAT8) AS avg_buy_price,
            CAST(SUM(CASE WHEN side='sell' THEN filled_size*price ELSE 0 END)
               / NULLIF(SUM(CASE WHEN side='sell' THEN filled_size ELSE 0 END),0) AS FLOAT8) AS avg_sell_price,
            NULL::float8 AS last_price,
            NULL::text   AS market_name
        FROM mm_order
        WHERE status IN ('filled','partially_filled')
        "#,
    )
    .fetch_one(pool)
    .await?;

    let parse_ts = |s: Option<String>| -> Option<DateTime<Utc>> {
        s.and_then(|t| chrono::NaiveDateTime::parse_from_str(&t, "%Y-%m-%d %H:%M:%S%.f")
            .ok().map(|ndt| ndt.and_utc()))
    };
    let f = |v: Option<f64>| Decimal::from_str(&format!("{:.8}", v.unwrap_or(0.0))).unwrap_or(Decimal::ZERO);

    let rows = sqlx::query_as::<_, HourRow>(
        r#"
        SELECT
            DATE_TRUNC('hour', creation_time)::TEXT AS hour,
            CAST(SUM(CASE WHEN side='sell' THEN filled_size*price ELSE 0 END)
               - SUM(CASE WHEN side='buy'  THEN filled_size*price ELSE 0 END) AS FLOAT8) AS pnl_usdt,
            CAST(SUM(CASE WHEN side='buy'  THEN filled_size ELSE 0 END) AS FLOAT8) AS bought_qty,
            CAST(SUM(CASE WHEN side='sell' THEN filled_size ELSE 0 END) AS FLOAT8) AS sold_qty,
            COUNT(*) AS fill_events
        FROM mm_order
        WHERE status IN ('filled','partially_filled')
        GROUP BY 1 ORDER BY 1
        "#,
    )
    .fetch_all(pool)
    .await?;

    let summary = PnlSummary {
        market_name:    "All".to_string(),
        strategy_name:  None,
        first_order:    parse_ts(row.first_order),
        last_order:     parse_ts(row.last_order),
        total_fills:    row.total_fills,
        net_pnl_usdt:   f(row.net_pnl_usdt),
        net_position:   f(row.net_position),
        total_bought:   f(row.total_bought),
        total_sold:     f(row.total_sold),
        avg_buy_price:  f(row.avg_buy_price),
        avg_sell_price: f(row.avg_sell_price),
        last_price:     Decimal::ZERO,
    };
    let by_hour = rows.into_iter().filter_map(|r| {
        let hour = parse_ts(r.hour)?;
        Some(PnlHour { hour, pnl_usdt: f(r.pnl_usdt), bought_qty: f(r.bought_qty), sold_qty: f(r.sold_qty), fill_events: r.fill_events })
    }).collect();

    Ok(PnlReport { summary, by_hour })
}

/// Find all strategies whose name contains `pattern` (case-insensitive) and
/// return one [`PnlReport`] per match.
pub async fn fetch_pnl_by_strategy(pool: &PgPool, pattern: &str) -> Result<Vec<PnlReport>> {
    let ilike = format!("%{}%", pattern);
    let strategies = sqlx::query_as::<_, (i32, String)>(
        "SELECT id, name FROM strategy WHERE name ILIKE $1 ORDER BY name",
    )
    .bind(&ilike)
    .fetch_all(pool)
    .await?;

    if strategies.is_empty() {
        anyhow::bail!("no strategy matching '{pattern}' found in the database");
    }

    let mut reports = Vec::new();
    for (id, name) in strategies {
        let summary = fetch_summary_for_strategy(pool, id, &name).await?;
        let by_hour = fetch_by_hour_for_strategy(pool, id).await?;
        reports.push(PnlReport { summary, by_hour });
    }
    Ok(reports)
}

async fn fetch_by_hour(pool: &PgPool, market_name: &str) -> Result<Vec<PnlHour>> {
    let rows = sqlx::query_as::<_, HourRow>(
        r#"
        SELECT
            DATE_TRUNC('hour', creation_time)::TEXT AS hour,
            CAST(SUM(CASE WHEN side = 'sell' THEN filled_size * price ELSE 0 END)
               - SUM(CASE WHEN side = 'buy'  THEN filled_size * price ELSE 0 END) AS FLOAT8) AS pnl_usdt,
            CAST(SUM(CASE WHEN side = 'buy'  THEN filled_size ELSE 0 END) AS FLOAT8) AS bought_qty,
            CAST(SUM(CASE WHEN side = 'sell' THEN filled_size ELSE 0 END) AS FLOAT8) AS sold_qty,
            COUNT(*) AS fill_events
        FROM mm_order
        WHERE status IN ('filled', 'partially_filled')
          AND market_name = $1
        GROUP BY 1
        ORDER BY 1
        "#,
    )
    .bind(market_name)
    .fetch_all(pool)
    .await?;

    let parse_ts = |s: Option<String>| -> Option<DateTime<Utc>> {
        s.and_then(|t| chrono::NaiveDateTime::parse_from_str(&t, "%Y-%m-%d %H:%M:%S%.f")
            .ok()
            .map(|ndt| ndt.and_utc()))
    };

    let f = |v: Option<f64>| Decimal::from_str(&format!("{:.8}", v.unwrap_or(0.0))).unwrap_or(Decimal::ZERO);

    Ok(rows
        .into_iter()
        .filter_map(|r| {
            let hour = parse_ts(r.hour)?;
            Some(PnlHour {
                hour,
                pnl_usdt: f(r.pnl_usdt),
                bought_qty: f(r.bought_qty),
                sold_qty: f(r.sold_qty),
                fill_events: r.fill_events,
            })
        })
        .collect())
}

// ── Pretty-printer ────────────────────────────────────────────────────────

pub fn print_report(report: &PnlReport) {
    let s = &report.summary;

    println!("╔══════════════════════════════════════════════════════╗");
    println!("║  PnL Report — {:<38} ║", s.market_name);
    if let Some(ref strat) = s.strategy_name {
        println!("║  Strategy    — {:<38} ║", strat);
    }
    println!("╚══════════════════════════════════════════════════════╝");
    println!();

    let period = match (s.first_order, s.last_order) {
        (Some(f), Some(l)) => format!("{} → {}", f.format("%Y-%m-%d %H:%M UTC"), l.format("%Y-%m-%d %H:%M UTC")),
        _ => "no data".to_string(),
    };
    println!("  Period       : {}", period);
    println!("  Fill events  : {}", s.total_fills);
    println!("  Bought       : {} SOL  @ avg {:.4} USDT", s.total_bought, s.avg_buy_price);
    println!("  Sold         : {} SOL  @ avg {:.4} USDT", s.total_sold, s.avg_sell_price);
    println!("  Net position : {} SOL", s.net_position);

    let two_way = s.total_bought + s.total_sold;
    let edge_bps = if two_way > Decimal::ZERO {
        let half_vol = two_way / Decimal::from(2);
        let avg_price = (s.avg_buy_price + s.avg_sell_price) / Decimal::from(2);
        if avg_price > Decimal::ZERO {
            (s.net_pnl_usdt / half_vol / avg_price) * Decimal::from(10_000)
        } else {
            Decimal::ZERO
        }
    } else {
        Decimal::ZERO
    };

    println!(
        "  Net PnL      : {:+.4} USDT  ({:+.2} bps / leg)",
        s.net_pnl_usdt, edge_bps
    );
    if s.net_position != Decimal::ZERO && s.last_price > Decimal::ZERO {
        let flat_pnl = s.net_pnl_usdt + s.net_position * s.last_price;
        println!(
            "  If flat @{:.4}: {:+.4} USDT  (inventory {} × last {:.4})",
            s.last_price, flat_pnl, s.net_position, s.last_price
        );
    }
    println!();

    if !report.by_hour.is_empty() {
        println!("  ┌──────────────────────┬──────────────┬──────────┬──────────┬────────┐");
        println!("  │ Hour (UTC)           │   PnL (USDT) │  Buy qty │  Sell qty│ Fills  │");
        println!("  ├──────────────────────┼──────────────┼──────────┼──────────┼────────┤");
        let mut cumulative = Decimal::ZERO;
        for h in &report.by_hour {
            cumulative += h.pnl_usdt;
            println!(
                "  │ {} │ {:>+12.4} │ {:>8.3} │ {:>8.3} │ {:>6} │",
                h.hour.format("%Y-%m-%d %H:%M UTC"),
                h.pnl_usdt,
                h.bought_qty,
                h.sold_qty,
                h.fill_events,
            );
        }
        println!("  ├──────────────────────┼──────────────┼──────────┼──────────┼────────┤");
        println!(
            "  │ TOTAL                │ {:>+12.4} │ {:>8.3} │ {:>8.3} │ {:>6} │",
            cumulative,
            s.total_bought,
            s.total_sold,
            s.total_fills,
        );
        println!("  └──────────────────────┴──────────────┴──────────┴──────────┴────────┘");
    }
    println!();
}

// ── CSV import ────────────────────────────────────────────────────────────────

/// Raw CSV row matching the columns written by `dump_mm_orders.sh`.
#[derive(Debug, Deserialize)]
struct CsvRow {
    #[allow(dead_code)] id: i32,
    market_name: String,
    #[allow(dead_code)] market_info_id: Option<String>,
    #[allow(dead_code)] order_id: String,
    #[allow(dead_code)] client_order_id: String,
    price: Decimal,
    side: String,
    #[allow(dead_code)] status: String,
    #[allow(dead_code)] size: Decimal,
    filled_size: Decimal,
    #[allow(dead_code)] remaining_size: Decimal,
    fee: Decimal,
    #[allow(dead_code)] order_type: String,
    #[allow(dead_code)] time_in_force: Option<String>,
    creation_time: Option<String>,
    trade_time: Option<String>,
}

fn parse_csv_ts(s: Option<&str>) -> Option<DateTime<Utc>> {
    let s = s?;
    if s.is_empty() { return None; }
    // PostgreSQL COPY exports timestamptz with a timezone suffix such as
    // "+00" or "+00:00".  Strip it before parsing as NaiveDateTime.
    let s = if s.len() > 19 {
        let rest = &s[19..];
        if let Some(tz_pos) = rest.find(|c: char| c == '+' || c == '-') {
            &s[..19 + tz_pos]
        } else {
            s
        }
    } else {
        s
    };
    NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f")
        .or_else(|_| NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S"))
        .ok()
        .map(|ndt| ndt.and_utc())
}

fn truncate_to_hour(ts: DateTime<Utc>) -> DateTime<Utc> {
    ts.with_minute(0).unwrap()
      .with_second(0).unwrap()
      .with_nanosecond(0).unwrap()
}

/// Build a [`PnlReport`] from a CSV file produced by `dump_mm_orders.sh`.
/// If the CSV contains multiple markets, the first market (alphabetically) is
/// returned; call [`pnl_all_markets_from_csv`] to iterate over all of them.
pub fn pnl_from_csv(path: &Path, market: &str) -> Result<PnlReport> {
    let all = pnl_all_markets_from_csv(path)?;
    all.into_iter()
        .find(|r| r.summary.market_name == market)
        .ok_or_else(|| anyhow::anyhow!("market '{}' not found in CSV", market))
}

/// Build a [`PnlReport`] per market found in the CSV.
pub fn pnl_all_markets_from_csv(path: &Path) -> Result<Vec<PnlReport>> {
    // Per-market accumulators: (summary fields, by-hour map)
    struct Acc {
        total_fills:     i64,
        buy_qty:         Decimal,
        buy_usdt:        Decimal,
        sell_qty:        Decimal,
        sell_usdt:       Decimal,
        fees:            Decimal,
        first_order:     Option<DateTime<Utc>>,
        last_order:      Option<DateTime<Utc>>,
        last_price:      Decimal,
        by_hour:         BTreeMap<DateTime<Utc>, (Decimal, Decimal, Decimal, i64)>,
        //                hour  →  (pnl_usdt, bought_qty, sold_qty, fills)
    }

    impl Default for Acc {
        fn default() -> Self {
            Self {
                total_fills: 0,
                buy_qty: dec!(0), buy_usdt: dec!(0),
                sell_qty: dec!(0), sell_usdt: dec!(0),
                fees: dec!(0),
                first_order: None, last_order: None,
                last_price: dec!(0),
                by_hour: BTreeMap::new(),
            }
        }
    }

    let mut markets: BTreeMap<String, Acc> = BTreeMap::new();

    let mut rdr = csv::ReaderBuilder::new()
        .has_headers(true)
        .flexible(false)
        .from_path(path)?;

    for result in rdr.deserialize::<CsvRow>() {
        let row = match result {
            Ok(r) => r,
            Err(e) => { eprintln!("warn: skipping CSV row: {e}"); continue; }
        };

        let fill_ts = parse_csv_ts(row.trade_time.as_deref())
            .or_else(|| parse_csv_ts(row.creation_time.as_deref()));

        let acc = markets.entry(row.market_name.clone()).or_default();
        acc.total_fills += 1;
        acc.fees += row.fee;

        if let Some(ts) = fill_ts {
            acc.first_order = Some(match acc.first_order {
                None => ts,
                Some(prev) => prev.min(ts),
            });
            acc.last_order = Some(match acc.last_order {
                None => ts,
                Some(prev) => prev.max(ts),
            });
        }

        // CSV rows are ORDER BY trade_time ASC, so the last row is always the
        // most recent fill — unconditionally overwrite last_price.
        acc.last_price = row.price;

        let notional = row.price * row.filled_size;
        let is_buy = row.side == "buy";
        if is_buy {
            acc.buy_qty  += row.filled_size;
            acc.buy_usdt += notional;
        } else {
            acc.sell_qty  += row.filled_size;
            acc.sell_usdt += notional;
        }

        if let Some(ts) = fill_ts {
            let hour = truncate_to_hour(ts);
            let h = acc.by_hour.entry(hour).or_insert((dec!(0), dec!(0), dec!(0), 0));
            h.3 += 1;
            if is_buy { h.0 -= notional; h.1 += row.filled_size; }
            else       { h.0 += notional; h.2 += row.filled_size; }
        }
    }

    let f = |v: Decimal| -> Decimal { v };
    let avg = |usdt: Decimal, qty: Decimal| -> Decimal {
        if qty.is_zero() { dec!(0) } else { usdt / qty }
    };

    let reports = markets
        .into_iter()
        .map(|(market_name, acc)| {
            let net_pnl = acc.sell_usdt - acc.buy_usdt;
            let summary = PnlSummary {
                market_name,
                strategy_name:  None,
                first_order:    acc.first_order,
                last_order:     acc.last_order,
                total_fills:    acc.total_fills,
                net_pnl_usdt:   f(net_pnl),
                net_position:   f(acc.buy_qty - acc.sell_qty),
                total_bought:   f(acc.buy_qty),
                total_sold:     f(acc.sell_qty),
                avg_buy_price:  avg(acc.buy_usdt,  acc.buy_qty),
                avg_sell_price: avg(acc.sell_usdt, acc.sell_qty),
                last_price:     acc.last_price,
            };
            let by_hour = acc.by_hour
                .into_iter()
                .map(|(hour, (pnl_usdt, bought_qty, sold_qty, fill_events))| PnlHour {
                    hour,
                    pnl_usdt,
                    bought_qty,
                    sold_qty,
                    fill_events,
                })
                .collect();
            PnlReport { summary, by_hour }
        })
        .collect();

    Ok(reports)
}
