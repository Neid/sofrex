pub mod avellaneda_stoikov;
pub mod step;
pub mod simple;



use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use rust_decimal::Decimal;
use num::ToPrimitive;
use rust_decimal_macros::dec;
use simple::StrategyData;

use crate::indicators::BookOrderIntensity;
use crate::model::BestBook;
use crate::model::LimitOrderBook;
use crate::model::OrderId;
use crate::model::StrategyMarket;
use crate::model::StrategyOrder;
use crate::model::StrategySide;
use crate::model::StrategyTrade;
use crate::model::{Bid, Ask};


/// A single fill event buffered for the dashboard trade feed.
#[derive(Debug, Clone)]
pub struct RecentFill {
    pub ts_ms:  i64,
    pub price:  f64,
    pub qty:    f64,
    pub is_buy: bool,
}

/// Snapshot of strategy metrics for dashboard display.
///
/// All strategies produce this via [`StrategyCalc::collect_metrics`].
/// Fields specific to the CJ cross-venue model (gamma, kappa, σ², etc.)
/// default to zero/false for other strategies.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TradingMetrics {
    // P&L
    pub realized_pnl: f64,
    pub pnl_per_min: f64,
    pub fees_paid: f64,
    pub adverse_loss: f64,
    pub hedge_cost: f64,
    pub spread_income: f64,
    pub sharpe: f64,
    // Toxicity / adverse selection
    pub toxicity_1m: f64,
    pub toxicity_5m: f64,
    pub toxic_fill_pct: f64,
    pub adverse_move_100ms: f64,
    pub adverse_move_500ms: f64,
    // Execution
    pub fill_rate: f64,
    pub cancel_rate: f64,
    pub fill_imbalance: f64,
    // Inventory
    pub position: f64,
    // CJ cross-venue model params (zero for other strategies)
    pub gamma: f64,
    pub kappa: f64,
    pub sigma2: f64,
    pub reservation_price: f64,
    pub half_spread_bps: f64,
    pub ofi_signal: f64,
    pub adverse_widen_active: bool,
    pub fill_count: usize,
    // Meta
    pub updated_at: DateTime<Utc>,
    // Recent fills for dashboard trade feed (drained on each collect)
    #[serde(skip)]
    pub recent_fills: Vec<RecentFill>,
}

#[derive(Debug, Clone, Copy)]
pub enum StrategyAction {
    /// Place limit Bid and/or Ask order. Simple engine requires limit orders on both sides
    Make(Bid, Ask),
    /// Negative volume means market order sell, positive volume means market order buy
    Take(Decimal),
    None,
}

#[derive(Debug, Clone, Copy)]
pub struct ProfitLossTracker {

    pub buy_volume: Decimal,
    pub sell_volume: Decimal,
    pub buy_value: Decimal,
    pub sell_value: Decimal,

    pub total_fee: Decimal,
}

impl Default for ProfitLossTracker {
    fn default() -> Self {
        Self::new()
    }
}

impl ProfitLossTracker {
    pub fn new() -> Self {
        ProfitLossTracker {
            buy_volume: Decimal::ZERO,
            sell_volume: Decimal::ZERO,
            buy_value: Decimal::ZERO,
            sell_value: Decimal::ZERO,
            total_fee: Decimal::ZERO,
        }
    }
    pub fn profit_loss(&self, best_book: &BestBook) -> Decimal {
        let mut value = self.sell_value - self.buy_value;

        // calculate current inventory value when bringing back to the starting point
        let diff_volume = self.buy_volume - self.sell_volume;
        if diff_volume.is_sign_positive() {
            value += diff_volume * best_book.bid_price();
        } else {
            value += diff_volume * best_book.ask_price();
        }
        value
    }

    pub fn add_order_update(&mut self, order: &dyn StrategyOrder) {
        let filled = order.last_filled_size();
        if filled > dec!(0) {
            self.total_fee += order.fee();

            let price = order.price();
            let amount = price * filled;
            match order.side() {
                StrategySide::Buy => {
                    self.buy_volume += filled;
                    self.buy_value += amount;
                }
                StrategySide::Sell => {
                    self.sell_volume += filled;
                    self.sell_value += amount;
                }
            }
        }
    }
}

pub trait StrategyCalc: Send {

    fn new(market_info: StrategyMarket, sdata: StrategyData, best_book: &BestBook) -> Self where Self: Sized;
    fn strategy_name(&self) -> &str;
    fn sdata(&self) -> &StrategyData;
    fn sdata_mut(&mut self) -> &mut StrategyData;
    fn reset_bracket_to_none(&mut self) {
        self.sdata_mut().bracket_mut().reset_to_none()
    }

    /// Minimum price move required to cancel-replace resting Pair quotes.
    /// Default is one tick (price_increment).  Strategies with high-frequency
    /// BBO feeds should override this to avoid constant cancel-replace churn.
    fn pair_reprice_threshold(&self) -> Decimal {
        self.market_info().price_increment
    }

    fn interval_tick_secs(&self) -> u64;
    fn book_order_intensity(&self) -> &BookOrderIntensity;
    fn market_info(&self) -> &StrategyMarket;

    fn best_book(&self) -> &BestBook;

    fn calculate_action(&mut self) -> StrategyAction;
    fn update_best_book(&mut self, update_bbo: &BestBook) -> StrategyAction;
    fn update_order_book(&mut self, limit_order_book: &LimitOrderBook) -> StrategyAction;
    /// Returns current profit and loss
    fn update_order_info_data(&mut self, order: &dyn StrategyOrder) -> StrategyAction;
    fn update_fill_data(&mut self, fill: &dyn StrategyTrade) -> StrategyAction;

    fn profit_loss(&self) -> &ProfitLossTracker;
    fn current_pnl(&self) -> Decimal {
        self.profit_loss().profit_loss(self.best_book())
    }
    fn current_position(&self) -> Decimal;

    fn find_past_order_id(&self, order_id: i64) -> Option<&OrderId>;

    fn last_action(&self) -> Option<StrategyAction>;

    /// For logging purposes
    fn debug_calculation_details(&self) -> String;

    /// Collect strategy metrics for dashboard display.
    ///
    /// Takes `&mut self` so implementations can drain a fill buffer into
    /// `TradingMetrics::recent_fills` without cloning.
    fn collect_metrics(&mut self) -> TradingMetrics {
        let pl = self.profit_loss();
        let total_vol = pl.buy_volume + pl.sell_volume;
        let fill_imbalance = if total_vol.is_zero() {
            0.5
        } else {
            pl.buy_volume.to_f64().unwrap_or(0.0) / total_vol.to_f64().unwrap_or(1.0)
        };
        TradingMetrics {
            realized_pnl:  self.current_pnl().to_f64().unwrap_or(0.0),
            fees_paid:     pl.total_fee.to_f64().unwrap_or(0.0),
            fill_imbalance,
            position:      self.current_position().to_f64().unwrap_or(0.0),
            updated_at:    Utc::now(),
            ..TradingMetrics::default()
        }
    }

}

/// Returns bid and ask quantity based on current position vs max quantity
pub fn dynamic_order_size_calc(q_max: f64, current_position: f64, min_size: f64) -> (f64, f64) {
    // constants from doc/gr5.pdf page 4
    let shape_param_def = -0.005_f64;
    let q_max_def = 100.0_f64;

    let ratio = q_max_def / q_max;
    let shape_param = shape_param_def * ratio;

    let decimal_places = (-min_size.log10()).ceil() as i32;
    let rounder = 10_f64.powi(decimal_places);

    if current_position > 0.0 {
        let q_ask = q_max.max(current_position * 0.9);
        let raw = q_max * (shape_param * current_position).exp();
        let q_bid = if raw < min_size { min_size } else { (raw * rounder).round() / rounder };
        (q_bid, q_ask)
    } else {
        let q_bid = q_max.max(-current_position * 0.9);
        let raw = q_max * (-shape_param * current_position).exp();
        let q_ask = if raw < min_size { min_size } else { (raw * rounder).round() / rounder };
        (q_bid, q_ask)
    }
}


#[cfg(test)]
mod tests {
    use super::*;

    fn approx_eq(a: f64, b: f64) -> bool { (a - b).abs() < 1e-9 }

    #[test]
    fn test_dynamic_order_size() {
        let q_max = 100.0_f64;
        let min_size = 0.01_f64;

        let (q_bid, q_ask) = dynamic_order_size_calc(q_max, 0.0, min_size);
        assert!(approx_eq(q_bid, q_max));
        assert!(approx_eq(q_ask, q_max));

        let (q_bid, q_ask) = dynamic_order_size_calc(q_max, -200.0, min_size);
        assert!(approx_eq(q_bid, 180.0));
        assert!(approx_eq(q_ask, 36.79));
        let (q_bid, q_ask) = dynamic_order_size_calc(q_max, 200.0, min_size);
        assert!(approx_eq(q_bid, 36.79));
        assert!(approx_eq(q_ask, 180.0));

        let (q_bid, q_ask) = dynamic_order_size_calc(q_max, -50.0, min_size);
        assert!(approx_eq(q_bid, q_max));
        assert!(approx_eq(q_ask, 77.88));
        let (q_bid, q_ask) = dynamic_order_size_calc(q_max, 50.0, min_size);
        assert!(approx_eq(q_bid, 77.88));
        assert!(approx_eq(q_ask, q_max));

        let q_max = 0.1_f64;
        let (q_bid, q_ask) = dynamic_order_size_calc(q_max, -0.2, min_size);
        assert!(approx_eq(q_bid, 0.18));
        assert!(approx_eq(q_ask, 0.04));
        let (q_bid, q_ask) = dynamic_order_size_calc(q_max, 0.2, min_size);
        assert!(approx_eq(q_bid, 0.04));
        assert!(approx_eq(q_ask, 0.18));

        let (q_bid, q_ask) = dynamic_order_size_calc(q_max, -0.05, min_size);
        assert!(approx_eq(q_bid, q_max));
        assert!(approx_eq(q_ask, 0.08));
        let (q_bid, q_ask) = dynamic_order_size_calc(q_max, 0.05, min_size);
        assert!(approx_eq(q_bid, 0.08));
        assert!(approx_eq(q_ask, q_max));

        let q_max = 0.5_f64;
        let (q_bid, q_ask) = dynamic_order_size_calc(q_max, -0.2, min_size);
        assert!(approx_eq(q_bid, q_max));
        assert!(approx_eq(q_ask, 0.41));
        let (q_bid, q_ask) = dynamic_order_size_calc(q_max, 0.2, min_size);
        assert!(approx_eq(q_bid, 0.41));
        assert!(approx_eq(q_ask, q_max));

        let (q_bid, q_ask) = dynamic_order_size_calc(q_max, -0.05, min_size);
        assert!(approx_eq(q_bid, q_max));
        assert!(approx_eq(q_ask, 0.48));
        let (q_bid, q_ask) = dynamic_order_size_calc(q_max, 0.05, min_size);
        assert!(approx_eq(q_bid, 0.48));
        assert!(approx_eq(q_ask, q_max));
    }

}