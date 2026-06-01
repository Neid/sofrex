/// Shared diagnostic module.
///
/// Provides `list_recent_strategies` and `generate_report` for use by
/// the CLI binary (`mm/src/bin/diagnose.rs`) and the `charts` web server.

use std::collections::{HashMap, VecDeque};

use anyhow::Result;
use chrono::{NaiveDateTime, Timelike};
use plotters::prelude::*;
use sea_orm::{ConnectionTrait, DatabaseConnection, DbBackend, Statement};

// ── Public API types ──────────────────────────────────────────────────────

pub struct StrategyInfo {
    pub id:   i32,
    pub name: String,
}

pub async fn list_recent_strategies(db: &DatabaseConnection) -> Result<Vec<StrategyInfo>> {
    let rows = db.query_all(Statement::from_string(
        DbBackend::Postgres,
        "SELECT id, name FROM strategy ORDER BY created_at DESC LIMIT 5".to_string(),
    )).await?;
    Ok(rows.iter().map(|r| StrategyInfo {
        id:   r.try_get("", "id").unwrap_or(0),
        name: r.try_get("", "name").unwrap_or_default(),
    }).collect())
}

pub async fn generate_report(strategy_id: i32, db: &DatabaseConnection) -> Result<String> {
    // ── Load strategy name ───────────────────────────────────────────────
    let name_rows = db.query_all(Statement::from_sql_and_values(
        DbBackend::Postgres,
        "SELECT name FROM strategy WHERE id = $1",
        [strategy_id.into()],
    )).await?;
    let strategy_name: String = name_rows.first()
        .and_then(|r| r.try_get("", "name").ok())
        .unwrap_or_else(|| format!("strategy #{strategy_id}"));

    // ── Load order rows ──────────────────────────────────────────────────
    let raw_orders = db.query_all(Statement::from_sql_and_values(
        DbBackend::Postgres,
        "SELECT client_order_id, side::text, status::text,
                price, size, filled_size, fee,
                market_price, ref_price, reservation_price,
                creation_time, trade_time, created
         FROM mm_order
         WHERE strategy_id = $1
         ORDER BY created ASC",
        [strategy_id.into()],
    )).await?;

    if raw_orders.is_empty() {
        anyhow::bail!("No orders found for strategy_id={strategy_id}.");
    }

    let order_rows: Vec<OrderRow> = raw_orders.iter().map(|r| OrderRow {
        client_order_id:       get_str(r, "client_order_id"),
        side:                  get_str(r, "side"),
        status:                get_str(r, "status"),
        price:                 get_f64_req(r, "price"),
        size:                  get_f64_req(r, "size"),
        filled_size:           get_f64_req(r, "filled_size"),
        fee:                   get_f64_req(r, "fee"),
        decision_market_price: get_f64(r, "market_price"),
        decision_ref_price:    get_f64(r, "ref_price"),
        decision_reservation:  get_f64(r, "reservation_price"),
        creation_time:         get_ts(r, "creation_time"),
        trade_time:            get_ts(r, "trade_time"),
        created:               get_ts(r, "created").unwrap_or_default(),
    }).collect();

    // ── Load price log ───────────────────────────────────────────────────
    let raw_log = db.query_all(Statement::from_sql_and_values(
        DbBackend::Postgres,
        "SELECT created, market_price, ref_price
         FROM mm_price_log
         WHERE strategy_id = $1
         ORDER BY created ASC",
        [strategy_id.into()],
    )).await?;

    let price_log: Vec<PricePoint> = raw_log.iter().map(|r| PricePoint {
        ts:        get_ts(r, "created").unwrap_or_default(),
        bnc_mid:   get_f64(r, "ref_price"),
        quote_mid: get_f64(r, "market_price"),
    }).collect();

    // ── Reconstruct order lifecycles ─────────────────────────────────────
    let mut lives_map: HashMap<String, OrderLife> = HashMap::new();

    for row in &order_rows {
        let life = lives_map.entry(row.client_order_id.clone()).or_insert_with(|| OrderLife {
            client_order_id: row.client_order_id.clone(),
            side:            row.side.clone(),
            order_price:     row.price,
            order_size:      row.size,
            ..Default::default()
        });

        if life.creation_time.is_none() {
            life.creation_time = row.creation_time;
        }

        match row.status.as_str() {
            "new" => {
                if life.new_at.is_none() { life.new_at = Some(row.created); }
                if life.decision_ref_price.is_none() {
                    life.decision_ref_price   = row.decision_ref_price;
                    life.decision_reservation = row.decision_reservation;
                }
            }
            "filled" | "trade" => {
                life.filled_at   = Some(row.created);
                life.trade_time  = row.trade_time.or(Some(row.created));
                life.fill_bnc_mid   = row.decision_ref_price;
                life.fill_quote_mid = row.decision_market_price;
                life.total_fee      = row.fee;
                if row.filled_size > life.max_filled_size {
                    life.max_filled_size = row.filled_size;
                }
            }
            "partially_filled" => {
                if life.fill_bnc_mid.is_none() {
                    life.fill_bnc_mid   = row.decision_ref_price;
                    life.fill_quote_mid = row.decision_market_price;
                }
                if row.filled_size > life.max_filled_size {
                    life.max_filled_size = row.filled_size;
                }
            }
            "canceled" | "expired" => {
                life.canceled_at    = Some(row.created);
                life.cancel_bnc_mid = row.decision_ref_price;
            }
            _ => {}
        }
    }

    let lives: Vec<OrderLife> = lives_map.into_values().collect();

    // ── Metric 1: Fill rate by side ──────────────────────────────────────
    let (mut buy_fills, mut buy_cancels)   = (0u32, 0u32);
    let (mut sell_fills, mut sell_cancels) = (0u32, 0u32);

    for l in &lives {
        let filled   = l.filled_at.is_some();
        let canceled = l.canceled_at.is_some() && !filled;
        if !filled && !canceled { continue; }
        match l.side.as_str() {
            "buy"  => { if filled { buy_fills  += 1; } else { buy_cancels  += 1; } }
            "sell" => { if filled { sell_fills += 1; } else { sell_cancels += 1; } }
            _ => {}
        }
    }
    let buy_total  = buy_fills  + buy_cancels;
    let sell_total = sell_fills + sell_cancels;
    let fill_rate_buy  = if buy_total  > 0 { buy_fills  as f64 / buy_total  as f64 } else { 0.0 };
    let fill_rate_sell = if sell_total > 0 { sell_fills as f64 / sell_total as f64 } else { 0.0 };

    // ── Metric 2: Post-fill toxicity ─────────────────────────────────────
    let mut fill_pnls: Vec<FillPnl> = Vec::new();

    for l in &lives {
        if l.filled_at.is_none() { continue; }
        let fill_ts = l.trade_time.or(l.filled_at).unwrap();
        let sign = if l.side == "buy" { -1.0 } else { 1.0 };
        let Some(mid0) = l.fill_bnc_mid.or_else(|| bnc_at(&price_log, fill_ts)) else { continue };

        let tox = |secs: i64| -> Option<f64> {
            let m = bnc_at(&price_log, offset_ts(fill_ts, secs))?;
            Some((m - mid0) * sign)
        };

        fill_pnls.push(FillPnl {
            side:       l.side.clone(),
            fill_price: l.order_price,
            bnc_mid:    mid0,
            size:       if l.max_filled_size > 0.0 { l.max_filled_size } else { l.order_size },
            fee:        l.total_fee,
            tox_1s:     tox(1),
            tox_5s:     tox(5),
            tox_30s:    tox(30),
            fill_ts,
        });
    }

    fill_pnls.sort_by_key(|f| f.fill_ts);

    let tox_1s:  Vec<f64> = fill_pnls.iter().filter_map(|f| f.tox_1s).collect();
    let tox_5s:  Vec<f64> = fill_pnls.iter().filter_map(|f| f.tox_5s).collect();
    let tox_30s: Vec<f64> = fill_pnls.iter().filter_map(|f| f.tox_30s).collect();
    let fill_times_bnc: Vec<(f64, f64)> = fill_pnls.iter()
        .map(|f| (f.fill_price, f.bnc_mid)).collect();

    let toxic_pct = |v: &[f64]| -> f64 {
        if v.is_empty() { return 0.0; }
        v.iter().filter(|&&x| x > 0.0).count() as f64 / v.len() as f64 * 100.0
    };

    // ── Metric 3: Time-in-queue ──────────────────────────────────────────
    let mut tiq_filled:   Vec<f64> = Vec::new();
    let mut tiq_canceled: Vec<f64> = Vec::new();

    for l in &lives {
        let enter = l.creation_time.or(l.new_at);
        if let Some(t0) = enter {
            if let Some(t1) = l.trade_time.or(l.filled_at) {
                let secs = (t1 - t0).num_milliseconds() as f64 / 1000.0;
                if secs >= 0.0 && secs < 3600.0 { tiq_filled.push(secs); }
            } else if let Some(t1) = l.canceled_at {
                let secs = (t1 - t0).num_milliseconds() as f64 / 1000.0;
                if secs >= 0.0 && secs < 3600.0 { tiq_canceled.push(secs); }
            }
        }
    }

    // ── Metric 4: Good vs bad cancels ────────────────────────────────────
    let mut protective_cancels = 0u32;
    let mut reprice_cancels    = 0u32;
    let mut cancel_moves: Vec<f64> = Vec::new();

    for l in &lives {
        let Some(cancel_at) = l.canceled_at else { continue };
        if l.filled_at.is_some() { continue; }

        let ref_at_placement = l.decision_ref_price;
        let ref_at_cancel = l.cancel_bnc_mid.or_else(|| bnc_at(&price_log, cancel_at));

        if let (Some(r0), Some(r1)) = (ref_at_placement, ref_at_cancel) {
            let move_ = r1 - r0;
            cancel_moves.push(move_);
            let adverse = match l.side.as_str() {
                "buy"  => move_ < -0.01,
                "sell" => move_ >  0.01,
                _      => false,
            };
            if adverse { protective_cancels += 1; } else { reprice_cancels += 1; }
        }
    }
    let total_classified = protective_cancels + reprice_cancels;

    // ── Metric 5: Spread captured per fill ───────────────────────────────
    let mut spread_vs_reservation:     Vec<f64> = Vec::new();
    let mut spread_vs_reservation_bps: Vec<f64> = Vec::new();
    let mut spread_vs_fill_bnc:        Vec<f64> = Vec::new();
    let mut spread_vs_fill_bnc_bps:    Vec<f64> = Vec::new();
    let mut spread_at_placement:       Vec<f64> = Vec::new();

    for l in &lives {
        if l.filled_at.is_none() { continue; }
        let sign = if l.side == "sell" { 1.0 } else { -1.0 };
        if let Some(r) = l.decision_reservation.or(l.decision_ref_price) {
            let dollars = (l.order_price - r) * sign;
            spread_vs_reservation.push(dollars);
            spread_at_placement.push((l.order_price - r).abs() * 2.0);
            if l.order_price > 0.0 {
                spread_vs_reservation_bps.push(dollars / l.order_price * 10_000.0);
            }
        }
        if let Some(b) = l.fill_bnc_mid {
            let dollars = (l.order_price - b) * sign;
            spread_vs_fill_bnc.push(dollars);
            if b > 0.0 {
                spread_vs_fill_bnc_bps.push(dollars / b * 10_000.0);
            }
        }
    }
    let spread_captured = &spread_vs_reservation;

    // ── Metric 6: P&L breakdown: toxic vs non-toxic fills ────────────────
    let (mut tox_pnl, mut tox_n) = (0f64, 0u32);
    let (mut cln_pnl, mut cln_n) = (0f64, 0u32);
    let mut tox_pnl_per: Vec<f64> = Vec::new();
    let mut cln_pnl_per: Vec<f64> = Vec::new();

    for fp in &fill_pnls {
        let pnl = fp.pnl_net();
        if fp.is_toxic() {
            tox_pnl += pnl; tox_n += 1; tox_pnl_per.push(pnl);
        } else {
            cln_pnl += pnl; cln_n += 1; cln_pnl_per.push(pnl);
        }
    }
    let avg = |t: f64, n: u32| if n > 0 { t / n as f64 } else { 0.0 };

    // ── Metric 7: Fill rate by hour of day (UTC) ─────────────────────────
    let mut hourly_fills:   [u32; 24] = [0; 24];
    let mut hourly_cancels: [u32; 24] = [0; 24];

    for l in &lives {
        let filled   = l.filled_at.is_some();
        let canceled = l.canceled_at.is_some() && !filled;
        if !filled && !canceled { continue; }
        let ts = l.creation_time.or(l.new_at);
        if let Some(ts) = ts {
            let h = ts.hour() as usize;
            if filled   { hourly_fills[h]   += 1; }
            if canceled { hourly_cancels[h] += 1; }
        }
    }

    let hourly_fill_rate: Vec<f64> = (0..24usize).map(|h| {
        let t = hourly_fills[h] + hourly_cancels[h];
        if t > 0 { hourly_fills[h] as f64 / t as f64 * 100.0 } else { 0.0 }
    }).collect();
    let hourly_order_count: Vec<f64> = (0..24usize)
        .map(|h| (hourly_fills[h] + hourly_cancels[h]) as f64).collect();

    // ── Metric 8: Round trips ─────────────────────────────────────────────
    let mut buy_q:  VecDeque<&FillPnl> = VecDeque::new();
    let mut sell_q: VecDeque<&FillPnl> = VecDeque::new();
    let mut round_trips: Vec<RoundTrip> = Vec::new();

    for fp in &fill_pnls {
        if fp.side == "buy" {
            if let Some(sell) = sell_q.pop_front() {
                // sell came first → entry was a short.
                let size    = fp.size.min(sell.size);
                let sfrac_b = size / fp.size.max(1e-9);
                let sfrac_s = size / sell.size.max(1e-9);
                round_trips.push(RoundTrip {
                    first_ts:   sell.fill_ts,
                    second_ts:  fp.fill_ts,
                    buy_price:  fp.fill_price,
                    sell_price: sell.fill_price,
                    size,
                    buy_fee:    fp.fee   * sfrac_b,
                    sell_fee:   sell.fee * sfrac_s,
                    entry_side: "sell".to_string(),
                });
            } else {
                buy_q.push_back(fp);
            }
        } else {
            if let Some(buy) = buy_q.pop_front() {
                // buy came first → entry was a long.
                let size    = fp.size.min(buy.size);
                let sfrac_s = size / fp.size.max(1e-9);
                let sfrac_b = size / buy.size.max(1e-9);
                round_trips.push(RoundTrip {
                    first_ts:   buy.fill_ts,
                    second_ts:  fp.fill_ts,
                    buy_price:  buy.fill_price,
                    sell_price: fp.fill_price,
                    size,
                    buy_fee:    buy.fee  * sfrac_b,
                    sell_fee:   fp.fee   * sfrac_s,
                    entry_side: "buy".to_string(),
                });
            } else {
                sell_q.push_back(fp);
            }
        }
    }

    let rt_pnl:    Vec<f64> = round_trips.iter().map(|r| r.pnl_net()).collect();
    let rt_cycles: Vec<f64> = round_trips.iter().map(|r| r.cycle_secs()).collect();

    // ── Metric 9: Position inventory over time ────────────────────────────
    let mut position_series: Vec<(NaiveDateTime, f64)> = Vec::new();
    let mut running_pos = 0f64;
    let mut max_long    = 0f64;
    let mut max_short   = 0f64;
    let mut sum_abs_pos = 0f64;

    for fp in &fill_pnls {
        running_pos += if fp.side == "buy" { fp.size } else { -fp.size };
        max_long  = max_long.max(running_pos);
        max_short = max_short.min(running_pos);
        sum_abs_pos += running_pos.abs();
        position_series.push((fp.fill_ts, running_pos));
    }

    let avg_abs_pos = if fill_pnls.is_empty() { 0.0 }
                      else { sum_abs_pos / fill_pnls.len() as f64 };
    let final_bnc_mid = price_log.iter().rev()
        .find_map(|p| p.bnc_mid)
        .or_else(|| fill_pnls.last().map(|f| f.bnc_mid));
    let mtm = running_pos * final_bnc_mid.unwrap_or(0.0);

    // ── Metric 10: Pre-fill Binance move ─────────────────────────────────
    let mut pre_fill_bps_buy:  Vec<f64> = Vec::new();
    let mut pre_fill_bps_sell: Vec<f64> = Vec::new();
    let mut pre_fill_adverse_bps: Vec<f64> = Vec::new();

    for l in &lives {
        if l.filled_at.is_none() { continue; }
        let (Some(r0), Some(r1)) = (l.decision_ref_price, l.fill_bnc_mid) else { continue };
        if r0 == 0.0 { continue; }
        let raw_bps = (r1 - r0) / r0 * 10_000.0;
        let sign    = if l.side == "buy" { -1.0 } else { 1.0 };
        let adv_bps = raw_bps * sign;
        pre_fill_adverse_bps.push(adv_bps);
        if l.side == "buy"  { pre_fill_bps_buy.push(raw_bps);  }
        else                { pre_fill_bps_sell.push(raw_bps); }
    }

    // ── Metric 11-14: Price-log-driven cross-checks ──────────────────────
    //
    // For each round-trip, walk the mm_price_log between entry_ts and
    // exit_ts (clamped to a sensible upper bound) and compute the mid
    // trajectory.  These four metrics answer:
    //
    //   11. MFE / MAE — max favorable / adverse excursion during hold.
    //       Tells us how much P&L the strategy *could* have captured
    //       and how much pain it sat through.
    //   12. Time-to-MFE — when in the cycle was the best exit moment?
    //       If consistently early, taker_min_hold_ms is too high.
    //   13. Take-target hit rate — would a wider take have triggered
    //       during the hold?  Useful for sizing taker_take_bps.
    //   14. Pre-entry drift — did Binance mid move in our direction
    //       in the 60s BEFORE the entry?  Real informed flow should
    //       show pre-entry drift; spike-only fires shouldn't.
    //
    // The take/stop bps used here are the new taker-mode defaults:
    // 20 bps / 10 bps.  These probe the hypothesis "the new target
    // would have been hit if we'd held longer", not the live config.
    const PROBE_TAKE_BPS: f64 = 0.0020;   // 20 bps target
    const PROBE_STOP_BPS: f64 = 0.0010;   // 10 bps stop
    const PRE_ENTRY_WINDOW_S: i64 = 60;   // look back this far for drift

    let mut mfe_bps_list:        Vec<f64> = Vec::new();
    let mut mae_bps_list:        Vec<f64> = Vec::new();
    let mut time_to_mfe_secs:    Vec<f64> = Vec::new();
    let mut take_would_hit:      u32      = 0;
    let mut stop_would_hit_first:u32      = 0;
    let mut hold_samples:        u32      = 0;
    let mut pre_entry_drift_bps: Vec<f64> = Vec::new();

    for rt in &round_trips {
        let entry_px = rt.entry_price();
        if entry_px <= 0.0 { continue; }
        let sign = if rt.entry_side == "buy" { 1.0 } else { -1.0 };

        // Walk the price log between entry_ts and exit_ts.
        let log_slice: Vec<&PricePoint> = price_log.iter()
            .filter(|p| p.ts >= rt.first_ts && p.ts <= rt.second_ts && p.bnc_mid.is_some())
            .collect();
        if log_slice.is_empty() { continue; }
        hold_samples += 1;

        let mut mfe_bps = f64::NEG_INFINITY;
        let mut mae_bps = f64::INFINITY;
        let mut mfe_at:  Option<NaiveDateTime> = None;
        let mut take_hit = false;
        let mut stop_hit_before_take = false;

        for p in &log_slice {
            let mid = p.bnc_mid.unwrap();
            let move_bps = (mid - entry_px) / entry_px * sign * 10_000.0;
            if move_bps > mfe_bps { mfe_bps = move_bps; mfe_at = Some(p.ts); }
            if move_bps < mae_bps { mae_bps = move_bps; }
            // Track the first threshold hit.  If stop hits before take,
            // a wider take wouldn't have helped.
            if !take_hit && !stop_hit_before_take {
                if move_bps >= PROBE_TAKE_BPS * 10_000.0 {
                    take_hit = true;
                } else if move_bps <= -PROBE_STOP_BPS * 10_000.0 {
                    stop_hit_before_take = true;
                }
            }
        }

        mfe_bps_list.push(mfe_bps);
        mae_bps_list.push(mae_bps);
        if let Some(mfe_ts) = mfe_at {
            time_to_mfe_secs.push(
                (mfe_ts - rt.first_ts).num_milliseconds() as f64 / 1000.0,
            );
        }
        if take_hit { take_would_hit += 1; }
        if stop_hit_before_take { stop_would_hit_first += 1; }

        // Pre-entry drift: mid at (entry - PRE_ENTRY_WINDOW_S) → mid at entry.
        let lookback_ts = offset_ts(rt.first_ts, -PRE_ENTRY_WINDOW_S);
        let mid_then = bnc_at(&price_log, lookback_ts);
        let mid_now  = bnc_at(&price_log, rt.first_ts);
        if let (Some(then_), Some(now_)) = (mid_then, mid_now) {
            if then_ > 0.0 {
                let drift_bps = (now_ - then_) / then_ * sign * 10_000.0;
                pre_entry_drift_bps.push(drift_bps);
            }
        }
    }

    // ── Build verdict text ────────────────────────────────────────────────
    let mut verdict = String::new();
    let has_tox    = !tox_1s.is_empty();
    let has_spread = !spread_captured.is_empty();
    let mut adverse_sel_score = 0i32;
    let mut fill_rate_score   = 0i32;
    let mut notes: Vec<String> = Vec::new();

    // Metric 1 stats for verdict
    verdict.push_str(&format!(
        "═══ 1. Fill rate by side ═══\n\
         Buy:  {buy_fills} filled / {buy_total} terminal  = {:.1}%\n\
         Sell: {sell_fills} filled / {sell_total} terminal = {:.1}%\n\n",
        fill_rate_buy * 100.0, fill_rate_sell * 100.0
    ));

    // Metric 2 stats
    verdict.push_str("═══ 2. Post-fill toxicity (Binance mid move) ═══\n");
    if tox_1s.is_empty() {
        verdict.push_str("  (no price-log data)\n\n");
    } else {
        verdict.push_str(&format!(
            "+1s:  mean={:.3}  toxic={:.1}%  (n={})\n\
             +5s:  mean={:.3}  toxic={:.1}%  (n={})\n\
             +30s: mean={:.3}  toxic={:.1}%  (n={})\n\n",
            mean(&tox_1s),  toxic_pct(&tox_1s),  tox_1s.len(),
            mean(&tox_5s),  toxic_pct(&tox_5s),  tox_5s.len(),
            mean(&tox_30s), toxic_pct(&tox_30s), tox_30s.len(),
        ));
    }

    // Metric 3 stats
    verdict.push_str("═══ 3. Time-in-queue (seconds) ═══\n");
    if tiq_filled.is_empty() && tiq_canceled.is_empty() {
        verdict.push_str("  (no creation_time or new_at data yet)\n\n");
    } else {
        let mut tiq_f_sorted = tiq_filled.clone();
        let mut tiq_c_sorted = tiq_canceled.clone();
        verdict.push_str(&format!(
            "Filled   (n={}): median={:.1}s  mean={:.1}s  p90={:.1}s\n\
             Canceled (n={}): median={:.1}s  mean={:.1}s  p90={:.1}s\n\n",
            tiq_filled.len(), median(&mut tiq_f_sorted), mean(&tiq_filled), percentile(&tiq_f_sorted, 90.0),
            tiq_canceled.len(), median(&mut tiq_c_sorted), mean(&tiq_canceled), percentile(&tiq_c_sorted, 90.0),
        ));
    }

    // Metric 4 stats
    verdict.push_str("═══ 4. Cancel classification ═══\n");
    if total_classified == 0 {
        verdict.push_str("  (need decision_ref_price + price_log data to classify)\n\n");
    } else {
        let mut cs = cancel_moves.clone();
        verdict.push_str(&format!(
            "Protective (adverse Binance move): {protective_cancels} ({:.1}%)\n\
             Reprice    (stable/benign move):   {reprice_cancels} ({:.1}%)\n\
             Binance mid Δ at cancel: median={:.3} mean={:.3}\n\n",
            protective_cancels as f64 / total_classified as f64 * 100.0,
            reprice_cancels    as f64 / total_classified as f64 * 100.0,
            median(&mut cs), mean(&cancel_moves),
        ));
    }

    // Metric 5 stats
    verdict.push_str("═══ 5. Spread captured per fill ═══\n");
    if spread_vs_reservation.is_empty() && spread_vs_fill_bnc.is_empty() {
        verdict.push_str("  (need reservation_price or ref_price in mm_order rows)\n\n");
    } else {
        if !spread_vs_reservation.is_empty() {
            let pos_pct = spread_vs_reservation.iter().filter(|&&v| v > 0.0).count() as f64
                          / spread_vs_reservation.len() as f64 * 100.0;
            let mut sc_sorted  = spread_vs_reservation.clone();
            let mut scb_sorted = spread_vs_reservation_bps.clone();
            verdict.push_str(&format!(
                "vs reservation at placement: {pos_pct:.1}% positive (ideal ≈ 100%)\n\
                 $ USDT  median={:.3}  mean={:.3}  p10={:.3}  p90={:.3}\n",
                median(&mut sc_sorted),
                mean(&spread_vs_reservation),
                percentile(&sc_sorted, 10.0),
                percentile(&sc_sorted, 90.0),
            ));
            if !spread_vs_reservation_bps.is_empty() {
                verdict.push_str(&format!(
                    "bps     median={:.1}  mean={:.1}  p10={:.1}  p90={:.1}\n",
                    median(&mut scb_sorted),
                    mean(&spread_vs_reservation_bps),
                    percentile(&scb_sorted, 10.0),
                    percentile(&scb_sorted, 90.0),
                ));
            }
            if !spread_at_placement.is_empty() {
                let mut sp_s = spread_at_placement.clone();
                let m = median(&mut sp_s);
                let mut fill_prices: Vec<f64> = lives.iter()
                    .filter(|l| l.filled_at.is_some() && l.order_price > 0.0)
                    .map(|l| l.order_price).collect();
                let ref_price = median(&mut fill_prices);
                let bps_str = if ref_price > 0.0 {
                    format!(" = {:.1} bps", m / ref_price * 10_000.0)
                } else { String::new() };
                verdict.push_str(&format!("spread at placement (2×half-spread): {m:.3} ${bps_str}\n"));
            }
        }
        if !spread_vs_fill_bnc.is_empty() {
            let mut sb_s  = spread_vs_fill_bnc.clone();
            let mut sbb_s = spread_vs_fill_bnc_bps.clone();
            let pos_pct2  = spread_vs_fill_bnc.iter().filter(|&&v| v > 0.0).count() as f64
                            / spread_vs_fill_bnc.len() as f64 * 100.0;
            verdict.push_str(&format!(
                "vs Binance mid at fill time: {pos_pct2:.1}% positive\n\
                 $ USDT  median={:.3}  mean={:.3}  p10={:.3}  p90={:.3}\n",
                median(&mut sb_s), mean(&spread_vs_fill_bnc),
                percentile(&sb_s, 10.0), percentile(&sb_s, 90.0),
            ));
            if !spread_vs_fill_bnc_bps.is_empty() {
                verdict.push_str(&format!(
                    "bps     median={:.1}  mean={:.1}  p10={:.1}  p90={:.1}\n",
                    median(&mut sbb_s), mean(&spread_vs_fill_bnc_bps),
                    percentile(&sbb_s, 10.0), percentile(&sbb_s, 90.0),
                ));
            }
        }
        verdict.push('\n');
    }

    // Metric 6 stats
    verdict.push_str("═══ 6. P&L breakdown: toxic vs non-toxic fills ═══\n");
    if fill_pnls.is_empty() {
        verdict.push_str("  (no fills with price data)\n\n");
    } else {
        verdict.push_str(&format!(
            "Toxic    (n={tox_n:4}): total={tox_pnl:+.4}  avg/fill={:+.4}\n\
             Non-toxic(n={cln_n:4}): total={cln_pnl:+.4}  avg/fill={:+.4}\n\
             Overall  (n={:4}): total={:+.4}\n",
            avg(tox_pnl, tox_n),
            avg(cln_pnl, cln_n),
            tox_n + cln_n, tox_pnl + cln_pnl,
        ));
        if tox_pnl < 0.0 && cln_pnl > 0.0 {
            verdict.push_str(&format!(
                "Toxic fills erase {:.0}% of non-toxic profit\n",
                tox_pnl.abs() / cln_pnl * 100.0
            ));
        }
        verdict.push('\n');
    }

    // Metric 7 stats (omit per-hour detail — available in chart)
    verdict.push_str("═══ 7. Fill rate by hour of day (UTC) ═══\n");
    if hourly_fills.iter().sum::<u32>() == 0 {
        verdict.push_str("  (no creation_time / new_at data)\n\n");
    } else {
        for h in 0..24usize {
            let total = hourly_fills[h] + hourly_cancels[h];
            if total > 0 {
                verdict.push_str(&format!(
                    "{:02}:00  {:4} fills / {:4} total = {:.1}%\n",
                    h, hourly_fills[h], total, hourly_fill_rate[h],
                ));
            }
        }
        verdict.push('\n');
    }

    // Metric 8 stats
    verdict.push_str("═══ 8. Round-trip (paired fill) analysis ═══\n");
    if round_trips.is_empty() {
        verdict.push_str("  (not enough fills to form pairs yet)\n\n");
    } else {
        let prof_pct = rt_pnl.iter().filter(|&&v| v > 0.0).count() as f64
                       / rt_pnl.len() as f64 * 100.0;
        let total_rt_pnl = rt_pnl.iter().sum::<f64>();
        let mut rt_sorted = rt_pnl.clone();
        rt_sorted.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let mut cy_s = rt_cycles.clone();
        verdict.push_str(&format!(
            "Pairs: {}  (unmatched: {} buys, {} sells)\n\
             Profitable: {prof_pct:.1}%\n\
             P&L net: total={total_rt_pnl:+.4}  avg={:+.4}  median={:+.4}  p10={:+.4}  p90={:+.4}\n\
             Cycle time (s): avg={:.1}  median={:.1}  p90={:.1}\n\n",
            round_trips.len(), buy_q.len(), sell_q.len(),
            mean(&rt_pnl), median(&mut rt_sorted),
            percentile(&rt_sorted, 10.0), percentile(&rt_sorted, 90.0),
            mean(&rt_cycles), median(&mut cy_s), percentile(&cy_s, 90.0),
        ));
    }

    // Metric 9 stats
    verdict.push_str("═══ 9. Position inventory over time ═══\n");
    if fill_pnls.is_empty() {
        verdict.push_str("  (no fill data)\n\n");
    } else {
        verdict.push_str(&format!(
            "Max long:  {max_long:+.4} units\nMax short: {max_short:+.4} units\n\
             Avg |pos|: {avg_abs_pos:.4} units  (0 = perfectly neutral)\n\
             Final pos: {:+.4} units\n",
            running_pos,
        ));
        if let Some(mid) = final_bnc_mid {
            verdict.push_str(&format!("Mark-to-mkt: {mtm:+.4} USDT  (@ Binance mid {mid:.2})\n"));
        }
        verdict.push('\n');
    }

    // Metric 10 stats
    verdict.push_str("═══ 10. Pre-fill Binance move (placement → fill) ═══\n");
    if pre_fill_adverse_bps.is_empty() {
        verdict.push_str("  (need decision_ref_price in New row and ref_price in Filled row)\n\n");
    } else {
        let mut adv_s  = pre_fill_adverse_bps.clone();
        let mut buy_s  = pre_fill_bps_buy.clone();
        let mut sell_s = pre_fill_bps_sell.clone();
        let adv_pos_pct = pre_fill_adverse_bps.iter().filter(|&&v| v > 0.0).count() as f64
                          / pre_fill_adverse_bps.len() as f64 * 100.0;
        verdict.push_str(&format!(
            "Side-adjusted (positive = adverse, n={}):\n\
             median={:.1} bps  mean={:.1} bps  p10={:.1}  p90={:.1}\n\
             {adv_pos_pct:.1}% of fills preceded by adverse move\n",
            pre_fill_adverse_bps.len(),
            median(&mut adv_s), mean(&pre_fill_adverse_bps),
            percentile(&adv_s, 10.0), percentile(&adv_s, 90.0),
        ));
        if !pre_fill_bps_buy.is_empty() {
            verdict.push_str(&format!(
                "Raw move before buy fill  (n={}): median={:.1} bps  mean={:.1} bps\n",
                pre_fill_bps_buy.len(), median(&mut buy_s), mean(&pre_fill_bps_buy),
            ));
        }
        if !pre_fill_bps_sell.is_empty() {
            verdict.push_str(&format!(
                "Raw move before sell fill (n={}): median={:.1} bps  mean={:.1} bps\n",
                pre_fill_bps_sell.len(), median(&mut sell_s), mean(&pre_fill_bps_sell),
            ));
        }
        verdict.push('\n');
    }

    // Metric 11 stats — MFE / MAE during hold
    verdict.push_str("═══ 11. MFE / MAE during hold (bps, signed in our favor) ═══\n");
    if mfe_bps_list.is_empty() {
        verdict.push_str("  (no price-log data within round-trip windows)\n\n");
    } else {
        let mut mfe_s = mfe_bps_list.clone();
        let mut mae_s = mae_bps_list.clone();
        verdict.push_str(&format!(
            "MFE (max favorable, n={}): median={:.1}  mean={:.1}  p10={:.1}  p90={:.1}  max={:.1}\n\
             MAE (max adverse,   n={}): median={:.1}  mean={:.1}  p10={:.1}  p90={:.1}  min={:.1}\n",
            mfe_bps_list.len(),
            median(&mut mfe_s), mean(&mfe_bps_list),
            percentile(&mfe_s, 10.0), percentile(&mfe_s, 90.0),
            mfe_s.last().copied().unwrap_or(0.0),
            mae_bps_list.len(),
            median(&mut mae_s), mean(&mae_bps_list),
            percentile(&mae_s, 10.0), percentile(&mae_s, 90.0),
            mae_s.first().copied().unwrap_or(0.0),
        ));
        let above_take = mfe_bps_list.iter()
            .filter(|&&m| m >= PROBE_TAKE_BPS * 10_000.0).count();
        verdict.push_str(&format!(
            "MFE ≥ {:.0} bps probe take target: {}/{} ({:.0}%)\n\n",
            PROBE_TAKE_BPS * 10_000.0, above_take, mfe_bps_list.len(),
            above_take as f64 / mfe_bps_list.len() as f64 * 100.0,
        ));
    }

    // Metric 12 stats — when does MFE happen during the hold?
    verdict.push_str("═══ 12. Time-to-MFE (seconds into hold) ═══\n");
    if time_to_mfe_secs.is_empty() {
        verdict.push_str("  (no MFE samples)\n\n");
    } else {
        let mut t_s = time_to_mfe_secs.clone();
        verdict.push_str(&format!(
            "n={}  median={:.1}s  mean={:.1}s  p10={:.1}s  p90={:.1}s\n",
            time_to_mfe_secs.len(),
            median(&mut t_s), mean(&time_to_mfe_secs),
            percentile(&t_s, 10.0), percentile(&t_s, 90.0),
        ));
        // Highlight: if MFE consistently lands BEFORE taker_min_hold_ms,
        // the min-hold floor is gating us out of the optimal exit window.
        verdict.push_str(
            "  ▸ If median ≪ taker_min_hold_ms, the min-hold floor is\n\
            \x20   blocking exit at the favorable moment.\n\n"
        );
    }

    // Metric 13 stats — would the probe take/stop have triggered?
    verdict.push_str("═══ 13. Probe take/stop hit rates during hold ═══\n");
    if hold_samples == 0 {
        verdict.push_str("  (no hold samples covered by price log)\n\n");
    } else {
        verdict.push_str(&format!(
            "Probe take ({:.0} bps) hit within hold:        {}/{} ({:.0}%)\n\
             Probe stop ({:.0} bps) hit BEFORE take:        {}/{} ({:.0}%)\n\
             Hold samples (rt × price-log coverage):       {}\n\n",
            PROBE_TAKE_BPS * 10_000.0, take_would_hit, hold_samples,
            take_would_hit as f64 / hold_samples as f64 * 100.0,
            PROBE_STOP_BPS * 10_000.0, stop_would_hit_first, hold_samples,
            stop_would_hit_first as f64 / hold_samples as f64 * 100.0,
            hold_samples,
        ));
    }

    // Metric 14 stats — pre-entry mid drift validation
    verdict.push_str(&format!(
        "═══ 14. Pre-entry Binance drift (window = {PRE_ENTRY_WINDOW_S}s before entry) ═══\n"
    ));
    if pre_entry_drift_bps.is_empty() {
        verdict.push_str("  (no pre-entry price-log coverage)\n\n");
    } else {
        let mut d_s = pre_entry_drift_bps.clone();
        let positive_pct = pre_entry_drift_bps.iter().filter(|&&v| v > 0.0).count() as f64
                           / pre_entry_drift_bps.len() as f64 * 100.0;
        verdict.push_str(&format!(
            "n={}  median={:.1} bps  mean={:.1} bps  p10={:.1}  p90={:.1}\n\
             {:.0}% of entries had favorable pre-entry drift (positive = with the trade)\n",
            pre_entry_drift_bps.len(),
            median(&mut d_s), mean(&pre_entry_drift_bps),
            percentile(&d_s, 10.0), percentile(&d_s, 90.0),
            positive_pct,
        ));
        verdict.push_str(
            "  ▸ Real informed flow should show pre-entry drift in our\n\
            \x20   direction (median > 0).  Random / spike-only gate fires\n\
            \x20   should center on 0.\n\n"
        );
    }

    // Diagnosis
    let fr_diff = (fill_rate_buy - fill_rate_sell).abs();
    if fr_diff > 0.15 {
        fill_rate_score += 1;
        let dominant = if fill_rate_buy > fill_rate_sell { "buy" } else { "sell" };
        notes.push(format!(
            "Fill rate asymmetry {:.0}pp: {dominant} side fills far more → \
             market moving against the {dominant} (being picked off on that side) \
             OR the other side has too wide a spread.",
            fr_diff * 100.0
        ));
    }
    if fill_rate_buy < 0.05 && fill_rate_sell < 0.05 {
        fill_rate_score += 2;
        notes.push("Both sides fill rate <5% → spread too wide for current market; \
                    reduce kappa or tighten adverse_widen_ticks.".to_string());
    }

    if has_tox {
        let mt1  = mean(&tox_1s);
        let mt30 = mean(&tox_30s);
        let tp1  = toxic_pct(&tox_1s);
        if mt1 > 0.02 {
            adverse_sel_score += 2;
            notes.push(format!(
                "Mean +1s adverse move {mt1:.3}$ (toxic {tp1:.0}%) → \
                 fills are happening just before Binance moves against you. \
                 Classic adverse selection from MEXC order-flow toxicity."
            ));
        } else if mt1 > 0.005 {
            adverse_sel_score += 1;
            notes.push(format!("Mild +1s adverse drift {mt1:.3}$ → moderate adverse selection."));
        } else if mt1 < -0.01 {
            notes.push("Negative mean toxicity: fills are followed by favourable moves \
                        (you're quoting correctly). Adverse selection is NOT the issue.".to_string());
        }
        if mt30 > mt1 * 1.5 && mt30 > 0.03 {
            adverse_sel_score += 1;
            notes.push(format!(
                "+30s mean {mt30:.3}$ > +1s {mt1:.3}$ → adverse move persists, \
                 not a transient bounce. Strongly suggests informed flow."
            ));
        }
    }

    if has_spread {
        let pos_pct = spread_captured.iter().filter(|&&v| v > 0.0).count() as f64
                      / spread_captured.len() as f64 * 100.0;
        let m = mean(spread_captured);
        if pos_pct < 40.0 || m < 0.0 {
            adverse_sel_score += 2;
            notes.push(format!(
                "Only {pos_pct:.0}% of fills capture positive spread (mean={m:.3}$). \
                 Negative spread-captured = we are being filled at prices WORSE than \
                 our reservation. Definitive adverse selection signal."
            ));
        } else if pos_pct < 70.0 {
            adverse_sel_score += 1;
            notes.push(format!(
                "{pos_pct:.0}% positive spread captures — some adverse selection, \
                 but not dominant."
            ));
        } else {
            notes.push(format!("{pos_pct:.0}% positive spread captures — spread capture is healthy."));
        }
    }

    if total_classified > 10 {
        let prot_pct = protective_cancels as f64 / total_classified as f64;
        if prot_pct > 0.6 {
            adverse_sel_score += 1;
            notes.push(format!(
                "{:.0}% of cancels are protective (Binance moved against us before cancel). \
                 High protective cancel rate confirms the market moves against our quotes.",
                prot_pct * 100.0
            ));
        } else if prot_pct < 0.3 {
            notes.push(format!(
                "Only {:.0}% protective cancels → most cancels are proactive repricings, \
                 not defensive. Cancellation logic is working well.",
                prot_pct * 100.0
            ));
        }
    }

    verdict.push_str("═══ DIAGNOSIS ═══\n\n");
    for (i, note) in notes.iter().enumerate() {
        verdict.push_str(&format!("[{}] {}\n\n", i + 1, note));
    }
    if notes.is_empty() {
        verdict.push_str(
            "Not enough data yet. Run the strategy for longer to collect fills.\n\
             Need: mm_order rows with status=filled AND mm_price_log rows.\n"
        );
    } else {
        let v = match (adverse_sel_score, fill_rate_score) {
            (a, f) if a >= 3 && f >= 1 => "BOTH adverse selection AND fill rate problem.",
            (a, _) if a >= 3           => "PRIMARY: adverse selection. \
                                           Fix: widen jump_threshold, increase adverse_pause_ms, \
                                           or reduce kappa slightly.",
            (_, f) if f >= 2           => "PRIMARY: fill rate (spread too wide). \
                                           Fix: kappa is already at 10 — verify bid/ask \
                                           are reaching the exchange correctly.",
            (a, f) if a >= 1 && f >= 1 => "MILD adverse selection + MILD fill rate gap. \
                                           Monitor a larger sample before tuning.",
            (a, _) if a >= 1           => "MILD adverse selection. May be acceptable at \
                                           current spread; monitor P&L over more fills.",
            _                          => "No strong signal yet. Collect more fills.",
        };
        verdict.push_str(&format!("▶ VERDICT: {v}\n"));
    }

    // ── Generate SVG charts ───────────────────────────────────────────────
    let hour_labels: Vec<String>  = (0..24usize).map(|h| format!("{h:02}")).collect();
    let hour_label_refs: Vec<&str> = hour_labels.iter().map(|s| s.as_str()).collect();

    let svg_fill_rate = bar_chart_svg(
        "Fill Rate by Side",
        &["Buy fill %", "Buy cancel %", "Sell fill %", "Sell cancel %"],
        &[fill_rate_buy * 100.0,
          (1.0 - fill_rate_buy) * 100.0,
          fill_rate_sell * 100.0,
          (1.0 - fill_rate_sell) * 100.0],
        "Percent",
    );
    let svg_tox_1s   = histogram_svg("Post-fill Binance Move +1s  (positive = adverse)",
        "Price move ($)", "", &tox_1s,  30, RED);
    let svg_tox_5s   = histogram_svg("Post-fill Binance Move +5s  (positive = adverse)",
        "Price move ($)", "", &tox_5s,  30, RGBColor(200, 80, 0));
    let svg_tox_30s  = histogram_svg("Post-fill Binance Move +30s  (positive = adverse)",
        "Price move ($)", "", &tox_30s, 30, RGBColor(180, 60, 0));
    let svg_tiq_f    = histogram_svg("Time-in-queue → Filled",
        "Seconds", "", &tiq_filled,   30, GREEN);
    let svg_tiq_c    = histogram_svg("Time-in-queue → Canceled",
        "Seconds", "", &tiq_canceled, 30, BLUE);
    let svg_cancel_moves = histogram_svg(
        "Binance Mid Δ from Placement to Cancel (buy: negative = protective)",
        "Binance mid change ($)", "", &cancel_moves, 30, CYAN);
    let svg_fill_vs_bnc = if !fill_times_bnc.is_empty() {
        let xs: Vec<f64> = fill_times_bnc.iter().map(|&(fp, _)| fp).collect();
        let ys: Vec<f64> = fill_times_bnc.iter().map(|&(fp, mid)| fp - mid).collect();
        scatter_svg(
            "Fill Price vs Binance Mid at Fill  (buy: neg = below mid = good)",
            "Fill price ($)", "fill_price − bnc_mid ($)", &xs, &ys)
    } else { String::new() };
    let svg_spread_captured = histogram_svg(
        "Spread vs Reservation at Placement  (positive = good)",
        "Spread ($)", "", &spread_vs_reservation, 30, RGBColor(0, 150, 80));
    let svg_spread_fill_bnc = histogram_svg(
        "Fill Price vs Binance Mid at Fill Time  (positive = sell above mid = good)",
        "Spread ($)", "", &spread_vs_fill_bnc, 30, RGBColor(0, 100, 180));
    let svg_pnl_breakdown = signed_bar_chart_svg(
        "Avg Net P&L per Fill: Toxic vs Non-toxic  (positive = profitable)",
        &["Toxic avg", "Non-toxic avg", "Overall avg"],
        &[avg(tox_pnl, tox_n), avg(cln_pnl, cln_n), avg(tox_pnl + cln_pnl, tox_n + cln_n)],
        "USDT / fill",
    );
    let svg_fill_rate_hour = bar_chart_svg(
        "Fill Rate by Hour of Day (UTC, %)", &hour_label_refs, &hourly_fill_rate, "Fill rate (%)");
    let svg_order_count_hour = bar_chart_svg(
        "Order Count by Hour of Day (UTC)", &hour_label_refs, &hourly_order_count, "Orders");
    let svg_rt_pnl   = histogram_svg(
        "Round-trip Net P&L per Pair  (positive = profitable cycle)",
        "USDT", "", &rt_pnl,    25, RGBColor(80, 0, 160));
    let svg_rt_cycle = histogram_svg(
        "Round-trip Cycle Time",
        "Seconds", "", &rt_cycles, 25, RGBColor(120, 0, 200));
    let svg_rt_cycle_vs_pnl = {
        let pnl_v: Vec<f64> = round_trips.iter().map(|r| r.pnl_net()).collect();
        scatter_svg(
            "Cycle Time vs Round-trip P&L  (cluster top-left = fast profitable)",
            "Cycle time (s)", "Net P&L (USDT)", &rt_cycles, &pnl_v)
    };
    let svg_position = line_chart_svg(
        "Inventory Position Over Time  (positive = net long)", "Units", &position_series);
    let svg_pre_fill = histogram_svg(
        "Pre-fill Binance Move (placement → fill, positive = adverse)",
        "bps", "", &pre_fill_adverse_bps, 30, RGBColor(160, 0, 120));
    let svg_mfe = histogram_svg(
        "MFE during hold (bps in our favor)",
        "bps", "", &mfe_bps_list, 30, RGBColor(0, 180, 100));
    let svg_mae = histogram_svg(
        "MAE during hold (bps against us)",
        "bps", "", &mae_bps_list, 30, RGBColor(200, 60, 60));
    let svg_time_to_mfe = histogram_svg(
        "Time-to-MFE within hold (seconds)",
        "Seconds", "", &time_to_mfe_secs, 30, RGBColor(40, 140, 200));
    let svg_pre_entry_drift = histogram_svg(
        "Pre-entry Binance drift (bps; positive = with the trade)",
        "bps", "", &pre_entry_drift_bps, 30, RGBColor(180, 120, 0));

    // ── Assemble HTML ─────────────────────────────────────────────────────
    let chart_entries: &[(&str, &str)] = &[
        ("1. Fill Rate by Side",                       &svg_fill_rate),
        ("2a. Post-fill Toxicity +1s",                 &svg_tox_1s),
        ("2b. Post-fill Toxicity +5s",                 &svg_tox_5s),
        ("2c. Post-fill Toxicity +30s",                &svg_tox_30s),
        ("3a. Time-in-queue → Filled",                 &svg_tiq_f),
        ("3b. Time-in-queue → Canceled",               &svg_tiq_c),
        ("4. Cancel Classification",                   &svg_cancel_moves),
        ("5a. Fill Price vs Binance Mid at Fill",       &svg_fill_vs_bnc),
        ("5b. Spread vs Reservation at Placement",     &svg_spread_captured),
        ("5c. Fill Price vs Binance Mid at Fill Time",  &svg_spread_fill_bnc),
        ("6. P&L Breakdown: Toxic vs Non-toxic",       &svg_pnl_breakdown),
        ("7a. Fill Rate by Hour of Day (UTC)",          &svg_fill_rate_hour),
        ("7b. Order Count by Hour of Day (UTC)",        &svg_order_count_hour),
        ("8a. Round-trip Net P&L",                     &svg_rt_pnl),
        ("8b. Round-trip Cycle Time",                  &svg_rt_cycle),
        ("8c. Cycle Time vs P&L Scatter",              &svg_rt_cycle_vs_pnl),
        ("9. Inventory Position Over Time",            &svg_position),
        ("10. Pre-fill Binance Move (bps)",            &svg_pre_fill),
        ("11a. MFE during hold (bps)",                  &svg_mfe),
        ("11b. MAE during hold (bps)",                  &svg_mae),
        ("12. Time-to-MFE (s)",                         &svg_time_to_mfe),
        ("14. Pre-entry Binance Drift (bps)",           &svg_pre_entry_drift),
    ];

    let timestamp = chrono::Utc::now().format("%Y-%m-%d %H:%M UTC");
    let mut html = format!(
        "<!DOCTYPE html>\n<html>\n<head>\n\
           <meta charset='utf-8'>\n\
           <title>CVM Diagnostic Report — strategy #{strategy_id}</title>\n\
           <style>\n\
             body {{ font-family: sans-serif; background:#111; color:#eee; margin:0; padding:16px }}\n\
             h1 {{ margin-bottom:4px }} p.sub {{ color:#aaa; margin-top:0; margin-bottom:24px }}\n\
             .grid {{ display:grid; grid-template-columns:repeat(auto-fill,minmax(740px,1fr)); gap:24px }}\n\
             .card {{ background:#1e1e1e; border-radius:8px; padding:16px }}\n\
             .card h3 {{ margin:0 0 8px; font-size:14px; color:#9cdcfe }}\n\
             .card svg {{ width:100%; height:auto; display:block }}\n\
             .verdict {{ background:#1e1e1e; border-radius:8px; padding:20px; margin-top:24px }}\n\
             .verdict h2 {{ color:#9cdcfe; margin-top:0 }}\n\
             .verdict pre {{ white-space:pre-wrap; font-size:13px; color:#d4d4d4 }}\n\
           </style>\n\
         </head>\n<body>\n\
           <h1>CVM Diagnostic Report</h1>\n\
           <p class='sub'>strategy_id={strategy_id} &nbsp;&middot;&nbsp; {strategy_name} &nbsp;&middot;&nbsp; generated {timestamp}</p>\n\
           <div class='grid'>\n"
    );

    for (label, svg_content) in chart_entries {
        if !svg_content.is_empty() {
            html.push_str(&format!(
                "  <div class='card'><h3>{label}</h3>{svg_content}</div>\n"
            ));
        }
    }

    html.push_str(&format!(
        "  </div>\n\
           <div class='verdict'><h2>Diagnosis</h2><pre>{verdict}</pre></div>\n\
         </body>\n</html>\n"
    ));

    Ok(html)
}

// ── Private data structures ───────────────────────────────────────────────

struct OrderRow {
    client_order_id:       String,
    side:                  String,
    status:                String,
    price:                 f64,
    size:                  f64,
    filled_size:           f64,
    fee:                   f64,
    decision_market_price: Option<f64>,
    decision_ref_price:    Option<f64>,
    decision_reservation:  Option<f64>,
    creation_time:         Option<NaiveDateTime>,
    trade_time:            Option<NaiveDateTime>,
    created:               NaiveDateTime,
}

#[derive(Default)]
#[allow(dead_code)] // diagnostic record; not every field is read back
struct OrderLife {
    client_order_id:      String,
    side:                 String,
    order_price:          f64,
    decision_ref_price:   Option<f64>,
    decision_reservation: Option<f64>,
    creation_time:        Option<NaiveDateTime>,
    new_at:               Option<NaiveDateTime>,
    trade_time:           Option<NaiveDateTime>,
    filled_at:            Option<NaiveDateTime>,
    canceled_at:          Option<NaiveDateTime>,
    max_filled_size:      f64,
    order_size:           f64,
    total_fee:            f64,
    fill_bnc_mid:         Option<f64>,
    fill_quote_mid:       Option<f64>,
    cancel_bnc_mid:       Option<f64>,
}

struct FillPnl {
    side:       String,
    fill_price: f64,
    bnc_mid:    f64,
    size:       f64,
    fee:        f64,
    tox_1s:     Option<f64>,
    tox_5s:     Option<f64>,
    tox_30s:    Option<f64>,
    fill_ts:    NaiveDateTime,
}

impl FillPnl {
    fn pnl_gross(&self) -> f64 {
        if self.side == "sell" {
            (self.fill_price - self.bnc_mid) * self.size
        } else {
            (self.bnc_mid - self.fill_price) * self.size
        }
    }
    fn pnl_net(&self) -> f64 { self.pnl_gross() - self.fee }
    fn is_toxic(&self) -> bool { self.tox_1s.map_or(false, |t| t > 0.005) }
}

struct RoundTrip {
    first_ts:   NaiveDateTime,
    second_ts:  NaiveDateTime,
    buy_price:  f64,
    sell_price: f64,
    size:       f64,
    buy_fee:    f64,
    sell_fee:   f64,
    /// Side of the *entry* fill (the one at `first_ts`).  For a long
    /// round-trip ("buy" entry) the take target is at
    /// `buy_price × (1 + take_bps)`; for a short ("sell" entry) it's
    /// at `sell_price × (1 - take_bps)`.
    entry_side: String,
}

impl RoundTrip {
    fn pnl_gross(&self) -> f64 { (self.sell_price - self.buy_price) * self.size }
    fn pnl_net(&self)   -> f64 { self.pnl_gross() - self.buy_fee - self.sell_fee }
    fn cycle_secs(&self) -> f64 {
        (self.second_ts - self.first_ts).num_milliseconds() as f64 / 1000.0
    }
    fn entry_price(&self) -> f64 {
        if self.entry_side == "buy" { self.buy_price } else { self.sell_price }
    }
}

#[allow(dead_code)] // diagnostic record; not every field is read back
struct PricePoint {
    ts:        NaiveDateTime,
    bnc_mid:   Option<f64>,
    quote_mid: Option<f64>,
}

// ── DB helpers ────────────────────────────────────────────────────────────

fn get_f64(row: &sea_orm::QueryResult, col: &str) -> Option<f64> {
    row.try_get::<Option<rust_decimal::Decimal>>("", col)
        .ok()
        .flatten()
        .and_then(|d| rust_decimal::prelude::ToPrimitive::to_f64(&d))
}

fn get_f64_req(row: &sea_orm::QueryResult, col: &str) -> f64 {
    row.try_get::<rust_decimal::Decimal>("", col)
        .ok()
        .and_then(|d| rust_decimal::prelude::ToPrimitive::to_f64(&d))
        .unwrap_or(0.0)
}

fn get_ts(row: &sea_orm::QueryResult, col: &str) -> Option<NaiveDateTime> {
    row.try_get("", col).ok()
}

fn get_str(row: &sea_orm::QueryResult, col: &str) -> String {
    row.try_get("", col).unwrap_or_default()
}

// ── Stat helpers ──────────────────────────────────────────────────────────

fn mean(v: &[f64]) -> f64 {
    if v.is_empty() { return 0.0; }
    v.iter().sum::<f64>() / v.len() as f64
}

fn median(v: &mut Vec<f64>) -> f64 {
    if v.is_empty() { return 0.0; }
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let n = v.len();
    if n % 2 == 0 { (v[n/2-1] + v[n/2]) / 2.0 } else { v[n/2] }
}

fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() { return 0.0; }
    let idx = ((p / 100.0) * (sorted.len() - 1) as f64) as usize;
    sorted[idx.min(sorted.len()-1)]
}

fn bnc_at(log: &[PricePoint], ts: NaiveDateTime) -> Option<f64> {
    if log.is_empty() { return None; }
    let idx = log.partition_point(|p| p.ts <= ts);
    let best = match (idx.checked_sub(1), log.get(idx)) {
        (Some(a), Some(b)) => {
            let da = (log[a].ts - ts).num_seconds().unsigned_abs();
            let db = (b.ts    - ts).num_seconds().unsigned_abs();
            if da <= db { a } else { idx }
        }
        (Some(a), None) => a,
        (None, _)       => 0,
    };
    log.get(best).and_then(|p| p.bnc_mid)
}

fn offset_ts(ts: NaiveDateTime, secs: i64) -> NaiveDateTime {
    ts + chrono::Duration::seconds(secs)
}

// ── SVG chart helpers ─────────────────────────────────────────────────────

fn histogram_svg(
    title: &str, xlabel: &str, unit: &str,
    data: &[f64], n_bins: usize, color: RGBColor,
) -> String {
    if data.is_empty() { return String::new(); }
    let mut sorted = data.to_vec();
    sorted.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let q1  = percentile(&sorted, 25.0);
    let q3  = percentile(&sorted, 75.0);
    let iqr = q3 - q1;
    let lo  = (q1 - 3.0 * iqr).max(*sorted.first().unwrap());
    let hi  = (q3 + 3.0 * iqr).min(*sorted.last().unwrap());
    let clipped: Vec<f64> = sorted.iter().copied().filter(|&v| v >= lo && v <= hi).collect();
    if clipped.is_empty() { return String::new(); }

    let bin_w = ((hi - lo) / n_bins as f64).max(1e-9);
    let mut counts = vec![0u32; n_bins];
    for &v in &clipped {
        let i = ((v - lo) / bin_w) as usize;
        counts[i.min(n_bins - 1)] += 1;
    }
    let max_c = *counts.iter().max().unwrap() as f64;

    let mut svg = String::new();
    let mut draw = || -> Result<()> {
        let root = SVGBackend::with_string(&mut svg, (760, 440)).into_drawing_area();
        root.fill(&WHITE)?;
        let mut chart = ChartBuilder::on(&root)
            .caption(title, ("sans-serif", 22))
            .margin(15)
            .x_label_area_size(40)
            .y_label_area_size(50)
            .build_cartesian_2d(lo..hi, 0f64..max_c * 1.15)?;
        chart.configure_mesh()
            .x_desc(format!("{} {}", xlabel, unit))
            .y_desc("Count")
            .draw()?;
        chart.draw_series(
            (0..n_bins).map(|i| {
                let x0 = lo + i as f64 * bin_w;
                let x1 = x0 + bin_w;
                Rectangle::new([(x0, 0f64), (x1, counts[i] as f64)],
                               color.mix(0.6).filled())
            })
        )?;
        root.present()?;
        Ok(())
    };
    draw().ok();
    svg
}

fn bar_chart_svg(
    title: &str, labels: &[&str], values: &[f64], ylabel: &str,
) -> String {
    let max_v = values.iter().cloned().fold(0f64, f64::max) * 1.2;
    let mut svg = String::new();
    let mut draw = || -> Result<()> {
        let root = SVGBackend::with_string(&mut svg, (560, 400)).into_drawing_area();
        root.fill(&WHITE)?;
        let mut chart = ChartBuilder::on(&root)
            .caption(title, ("sans-serif", 22))
            .margin(20)
            .x_label_area_size(40)
            .y_label_area_size(60)
            .build_cartesian_2d(0i32..labels.len() as i32, 0f64..max_v.max(1.0))?;
        chart.configure_mesh()
            .y_desc(ylabel)
            .x_labels(labels.len())
            .x_label_formatter(&|x| labels.get(*x as usize).copied().unwrap_or("").to_string())
            .draw()?;
        for (i, &v) in values.iter().enumerate() {
            chart.draw_series(std::iter::once(
                Rectangle::new(
                    [(i as i32, 0f64), (i as i32 + 1, v)],
                    Palette99::pick(i).mix(0.7).filled(),
                )
            ))?;
        }
        root.present()?;
        Ok(())
    };
    draw().ok();
    svg
}

fn signed_bar_chart_svg(
    title: &str, labels: &[&str], values: &[f64], ylabel: &str,
) -> String {
    let min_v = values.iter().cloned().fold(0f64, f64::min).min(0.0);
    let max_v = values.iter().cloned().fold(0f64, f64::max).max(0.0);
    let pad   = (max_v - min_v).max(1e-6) * 0.15;

    let mut svg = String::new();
    let mut draw = || -> Result<()> {
        let root = SVGBackend::with_string(&mut svg, (560, 420)).into_drawing_area();
        root.fill(&WHITE)?;
        let mut chart = ChartBuilder::on(&root)
            .caption(title, ("sans-serif", 20))
            .margin(20)
            .x_label_area_size(40)
            .y_label_area_size(70)
            .build_cartesian_2d(0i32..labels.len() as i32, (min_v - pad)..(max_v + pad))?;
        chart.configure_mesh()
            .y_desc(ylabel)
            .x_labels(labels.len())
            .x_label_formatter(&|x| labels.get(*x as usize).copied().unwrap_or("").to_string())
            .draw()?;
        chart.draw_series(LineSeries::new(
            [(0i32, 0.0), (labels.len() as i32, 0.0)],
            BLACK.mix(0.3).stroke_width(1),
        ))?;
        for (i, &v) in values.iter().enumerate() {
            let color = if v >= 0.0 { RGBColor(0,160,80).mix(0.75) } else { RED.mix(0.65) };
            chart.draw_series(std::iter::once(
                Rectangle::new([(i as i32, 0f64), (i as i32 + 1, v)], color.filled()),
            ))?;
        }
        root.present()?;
        Ok(())
    };
    draw().ok();
    svg
}

fn line_chart_svg(
    title: &str, ylabel: &str, data: &[(NaiveDateTime, f64)],
) -> String {
    if data.is_empty() { return String::new(); }
    let t0  = data[0].0;
    let pts: Vec<(f64, f64)> = data.iter()
        .map(|(ts, v)| ((*ts - t0).num_seconds() as f64, *v))
        .collect();
    let xmin = pts.first().map(|p| p.0).unwrap_or(0.0);
    let xmax = pts.last().map(|p| p.0).unwrap_or(1.0).max(xmin + 1.0);
    let ymin = pts.iter().map(|p| p.1).fold(f64::INFINITY,     f64::min);
    let ymax = pts.iter().map(|p| p.1).fold(f64::NEG_INFINITY, f64::max);
    let ypad = (ymax - ymin).max(0.001) * 0.12;

    let mut svg = String::new();
    let draw = || -> Result<()> {
        let root = SVGBackend::with_string(&mut svg, (900, 380)).into_drawing_area();
        root.fill(&WHITE)?;
        let mut chart = ChartBuilder::on(&root)
            .caption(title, ("sans-serif", 20))
            .margin(15)
            .x_label_area_size(40)
            .y_label_area_size(65)
            .build_cartesian_2d(xmin..xmax, (ymin - ypad)..(ymax + ypad))?;
        chart.configure_mesh()
            .x_desc("Seconds from first fill")
            .y_desc(ylabel)
            .draw()?;
        chart.draw_series(LineSeries::new(
            [(xmin, 0.0), (xmax, 0.0)], BLACK.mix(0.25).stroke_width(1),
        ))?;
        chart.draw_series(LineSeries::new(pts, BLUE.mix(0.85).stroke_width(2)))?;
        root.present()?;
        Ok(())
    };
    draw().ok();
    svg
}

fn scatter_svg(
    title: &str, xlabel: &str, ylabel: &str, xs: &[f64], ys: &[f64],
) -> String {
    if xs.is_empty() { return String::new(); }
    let xmin = xs.iter().cloned().fold(f64::INFINITY,     f64::min);
    let xmax = xs.iter().cloned().fold(f64::NEG_INFINITY, f64::max);
    let ymin = ys.iter().cloned().fold(f64::INFINITY,     f64::min);
    let ymax = ys.iter().cloned().fold(f64::NEG_INFINITY, f64::max);
    let xpad = (xmax - xmin).max(0.01) * 0.05;
    let ypad = (ymax - ymin).max(0.01) * 0.05;

    let mut svg = String::new();
    let mut draw = || -> Result<()> {
        let root = SVGBackend::with_string(&mut svg, (760, 440)).into_drawing_area();
        root.fill(&WHITE)?;
        let mut chart = ChartBuilder::on(&root)
            .caption(title, ("sans-serif", 22))
            .margin(15)
            .x_label_area_size(40)
            .y_label_area_size(60)
            .build_cartesian_2d((xmin-xpad)..(xmax+xpad), (ymin-ypad)..(ymax+ypad))?;
        chart.configure_mesh().x_desc(xlabel).y_desc(ylabel).draw()?;
        chart.draw_series(xs.iter().zip(ys.iter()).map(|(&x, &y)| {
            Circle::new((x, y), 3, BLUE.mix(0.5).filled())
        }))?;
        chart.draw_series(LineSeries::new(
            [(xmin-xpad, 0.0), (xmax+xpad, 0.0)], &RED
        ))?;
        root.present()?;
        Ok(())
    };
    draw().ok();
    svg
}
