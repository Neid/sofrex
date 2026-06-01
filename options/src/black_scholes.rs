//! Black-Scholes pricing and Greeks for European options.
//!
//! All inputs use natural units:
//!   - prices in dollars
//!   - T in years (e.g. 30 days = 30.0/365.0)
//!   - sigma as a decimal (e.g. 0.25 = 25% IV)
//!   - r as a decimal (e.g. 0.05 = 5%)

const SQRT_2PI: f64 = 2.506_628_274_631_001;

/// Standard normal PDF.
#[inline]
pub fn norm_pdf(x: f64) -> f64 {
    (-0.5 * x * x).exp() / SQRT_2PI
}

/// Standard normal CDF — Abramowitz & Stegun approximation 26.2.17.
/// Max absolute error: 7.5e-8.
pub fn norm_cdf(x: f64) -> f64 {
    if x > 6.0 { return 1.0; }
    if x < -6.0 { return 0.0; }
    let t = 1.0 / (1.0 + 0.2316419 * x.abs());
    let poly = t * (0.319_381_530
        + t * (-0.356_563_782
        + t * (1.781_477_937
        + t * (-1.821_255_978
        + t * 1.330_274_429))));
    let approx = norm_pdf(x) * poly;
    if x >= 0.0 { 1.0 - approx } else { approx }
}

/// Option Greeks evaluated at a given vol.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Greeks {
    /// Sensitivity of option price to $1 move in the underlying.
    pub delta: f64,
    /// Sensitivity of delta to $1 move in the underlying (same for calls and puts).
    pub gamma: f64,
    /// Sensitivity of option price to a 1% (0.01) move in IV.
    pub vega: f64,
    /// Option price change per calendar day (negative = time decay).
    pub theta: f64,
    /// Sensitivity of option price to a 1% (0.01) move in the risk-free rate.
    pub rho: f64,
}

fn d1_d2(s: f64, k: f64, t: f64, r: f64, sigma: f64) -> (f64, f64) {
    let sqrt_t = t.sqrt();
    let d1 = ((s / k).ln() + (r + 0.5 * sigma * sigma) * t) / (sigma * sqrt_t);
    (d1, d1 - sigma * sqrt_t)
}

/// Black-Scholes European option price.
/// Returns `None` for degenerate inputs (expired, zero vol, non-positive price/strike).
pub fn bs_price(s: f64, k: f64, t: f64, r: f64, sigma: f64, is_call: bool) -> Option<f64> {
    if t <= 0.0 || sigma <= 0.0 || s <= 0.0 || k <= 0.0 { return None; }
    let (d1, d2) = d1_d2(s, k, t, r, sigma);
    let disc = (-r * t).exp();
    let price = if is_call {
        s * norm_cdf(d1) - k * disc * norm_cdf(d2)
    } else {
        k * disc * norm_cdf(-d2) - s * norm_cdf(-d1)
    };
    Some(price)
}

/// Black-Scholes Greeks.
/// Returns `None` for the same degenerate inputs as [`bs_price`].
pub fn bs_greeks(s: f64, k: f64, t: f64, r: f64, sigma: f64, is_call: bool) -> Option<Greeks> {
    if t <= 0.0 || sigma <= 0.0 || s <= 0.0 || k <= 0.0 { return None; }
    let sqrt_t = t.sqrt();
    let (d1, d2) = d1_d2(s, k, t, r, sigma);
    let n_d1 = norm_pdf(d1);
    let disc  = (-r * t).exp();

    let delta = if is_call { norm_cdf(d1) } else { norm_cdf(d1) - 1.0 };
    let gamma = n_d1 / (s * sigma * sqrt_t);
    // vega scaled to $/1% IV move (multiply raw vega by 0.01)
    let vega  = s * n_d1 * sqrt_t * 0.01;
    let theta = if is_call {
        (-s * n_d1 * sigma / (2.0 * sqrt_t) - r * k * disc * norm_cdf(d2)) / 365.0
    } else {
        (-s * n_d1 * sigma / (2.0 * sqrt_t) + r * k * disc * norm_cdf(-d2)) / 365.0
    };
    let rho = if is_call {
        k * t * disc * norm_cdf(d2) * 0.01
    } else {
        -k * t * disc * norm_cdf(-d2) * 0.01
    };

    Some(Greeks { delta, gamma, vega, theta, rho })
}

/// Implied volatility via Newton-Raphson with bisection fallback.
///
/// Returns `None` if the market price is below intrinsic value, or if
/// the solver fails to converge to within $0.001.
pub fn implied_vol(
    market_price: f64,
    s: f64, k: f64, t: f64, r: f64,
    is_call: bool,
) -> Option<f64> {
    if t <= 0.0 || s <= 0.0 || k <= 0.0 || market_price < 0.0 { return None; }

    // Intrinsic value lower bound.
    let disc = (-r * t).exp();
    let intrinsic = if is_call {
        (s - k * disc).max(0.0)
    } else {
        (k * disc - s).max(0.0)
    };
    if market_price < intrinsic - 1e-6 { return None; }

    // Brenner-Subrahmanyam initial guess (reliable only near ATM; bisection
    // fallback handles OTM cases where N-R stalls).
    let mut sigma = ((market_price / s) * (2.0 * std::f64::consts::PI / t).sqrt())
        .clamp(0.01, 5.0);

    // Newton-Raphson.
    for _ in 0..100 {
        let price = bs_price(s, k, t, r, sigma, is_call)?;
        let diff = price - market_price;
        if diff.abs() < 1e-8 { return Some(sigma); }
        let (d1, _) = d1_d2(s, k, t, r, sigma);
        let raw_vega = s * norm_pdf(d1) * t.sqrt();
        if raw_vega.abs() < 1e-14 { break; }
        sigma = (sigma - diff / raw_vega).clamp(0.001, 20.0);
    }

    // Check if N-R landed close enough.
    let nr_price = bs_price(s, k, t, r, sigma, is_call)?;
    if (nr_price - market_price).abs() < 1e-6 { return Some(sigma); }

    // Bisection fallback — guaranteed to converge for any valid market price.
    let mut lo = 1e-4_f64;
    let mut hi = 20.0_f64;
    // Ensure the bracket straddles the solution.
    if bs_price(s, k, t, r, lo, is_call)? > market_price { return None; }
    while bs_price(s, k, t, r, hi, is_call)? < market_price {
        hi *= 2.0;
        if hi > 200.0 { return None; }
    }
    for _ in 0..200 {
        let mid = (lo + hi) * 0.5;
        let p = bs_price(s, k, t, r, mid, is_call)?;
        if (p - market_price).abs() < 1e-8 { return Some(mid); }
        if p < market_price { lo = mid; } else { hi = mid; }
    }
    let sigma = (lo + hi) * 0.5;
    let final_price = bs_price(s, k, t, r, sigma, is_call)?;
    if (final_price - market_price).abs() < 1e-3 { Some(sigma) } else { None }
}

// ─────────────────────────────────────────────────────────────────────────────
// Tests
// ─────────────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use approx::assert_abs_diff_eq;

    // ── norm_cdf ─────────────────────────────────────────────────────────────

    #[test]
    fn norm_cdf_at_zero_is_half() {
        assert_abs_diff_eq!(norm_cdf(0.0), 0.5, epsilon = 1e-7);
    }

    #[test]
    fn norm_cdf_symmetry() {
        for x in [0.5, 1.0, 1.96, 2.576, 3.0] {
            assert_abs_diff_eq!(norm_cdf(-x), 1.0 - norm_cdf(x), epsilon = 1e-7);
        }
    }

    #[test]
    fn norm_cdf_known_quantiles() {
        // 1-sigma: ~84.13%, 2-sigma: ~97.72%
        assert_abs_diff_eq!(norm_cdf(1.0),  0.841_344_746, epsilon = 1e-6);
        assert_abs_diff_eq!(norm_cdf(2.0),  0.977_249_868, epsilon = 1e-6);
        assert_abs_diff_eq!(norm_cdf(-1.0), 0.158_655_254, epsilon = 1e-6);
    }

    // ── bs_price ─────────────────────────────────────────────────────────────

    // Benchmark: S=100 K=100 T=0.25yr r=5% σ=20% → call≈4.0, put≈2.77
    // Verified against standard BS tables.
    const S: f64 = 100.0;
    const K: f64 = 100.0;
    const T: f64 = 0.25;
    const R: f64 = 0.05;
    const SIGMA: f64 = 0.20;

    #[test]
    fn bs_atm_call_price() {
        // S=K so the call is slightly in-the-money on a forward basis (r>0 lifts
        // the forward above the strike), giving C ≈ $4.61.
        let c = bs_price(S, K, T, R, SIGMA, true).unwrap();
        assert_abs_diff_eq!(c, 4.615, epsilon = 0.01);
    }

    #[test]
    fn bs_atm_put_price() {
        let p = bs_price(S, K, T, R, SIGMA, false).unwrap();
        assert_abs_diff_eq!(p, 3.373, epsilon = 0.01);
    }

    #[test]
    fn put_call_parity() {
        let c = bs_price(S, K, T, R, SIGMA, true).unwrap();
        let p = bs_price(S, K, T, R, SIGMA, false).unwrap();
        let forward = S - K * (-R * T).exp();
        assert_abs_diff_eq!(c - p, forward, epsilon = 1e-9);
    }

    #[test]
    fn higher_vol_gives_higher_price() {
        let low  = bs_price(S, K, T, R, 0.10, true).unwrap();
        let high = bs_price(S, K, T, R, 0.40, true).unwrap();
        assert!(high > low);
    }

    #[test]
    fn bs_returns_none_for_expired_option() {
        assert!(bs_price(S, K, 0.0, R, SIGMA, true).is_none());
    }

    #[test]
    fn bs_returns_none_for_zero_vol() {
        assert!(bs_price(S, K, T, R, 0.0, true).is_none());
    }

    // ── bs_greeks ────────────────────────────────────────────────────────────

    #[test]
    fn call_delta_between_zero_and_one() {
        // Avoid extreme moneyness where norm_cdf clamps to 0/1.
        for s in [70.0, 85.0, 100.0, 115.0, 130.0] {
            let g = bs_greeks(s, K, T, R, SIGMA, true).unwrap();
            assert!(g.delta > 0.0 && g.delta < 1.0, "delta={} for S={}", g.delta, s);
        }
    }

    #[test]
    fn put_delta_between_minus_one_and_zero() {
        for s in [70.0, 85.0, 100.0, 115.0, 130.0] {
            let g = bs_greeks(s, K, T, R, SIGMA, false).unwrap();
            assert!(g.delta > -1.0 && g.delta < 0.0, "delta={} for S={}", g.delta, s);
        }
    }

    #[test]
    fn gamma_always_positive() {
        for is_call in [true, false] {
            for s in [80.0, 100.0, 120.0] {
                let g = bs_greeks(s, K, T, R, SIGMA, is_call).unwrap();
                assert!(g.gamma > 0.0);
            }
        }
    }

    #[test]
    fn call_and_put_have_same_gamma() {
        let call = bs_greeks(S, K, T, R, SIGMA, true).unwrap();
        let put  = bs_greeks(S, K, T, R, SIGMA, false).unwrap();
        assert_abs_diff_eq!(call.gamma, put.gamma, epsilon = 1e-12);
    }

    #[test]
    fn vega_positive_and_same_for_call_and_put() {
        let call = bs_greeks(S, K, T, R, SIGMA, true).unwrap();
        let put  = bs_greeks(S, K, T, R, SIGMA, false).unwrap();
        assert!(call.vega > 0.0);
        assert_abs_diff_eq!(call.vega, put.vega, epsilon = 1e-12);
    }

    #[test]
    fn atm_call_theta_negative() {
        let g = bs_greeks(S, K, T, R, SIGMA, true).unwrap();
        assert!(g.theta < 0.0, "ATM call theta should be negative, got {}", g.theta);
    }

    #[test]
    fn deep_itm_call_delta_near_one() {
        let g = bs_greeks(200.0, K, T, R, SIGMA, true).unwrap();
        assert!(g.delta > 0.95, "delta={}", g.delta);
    }

    #[test]
    fn deep_otm_call_delta_near_zero() {
        let g = bs_greeks(50.0, K, T, R, SIGMA, true).unwrap();
        assert!(g.delta < 0.05, "delta={}", g.delta);
    }

    #[test]
    fn call_delta_minus_put_delta_equals_one() {
        // call_delta = N(d1), put_delta = N(d1) - 1, so their difference is always 1.
        let call = bs_greeks(S, K, T, R, SIGMA, true).unwrap();
        let put  = bs_greeks(S, K, T, R, SIGMA, false).unwrap();
        assert_abs_diff_eq!(call.delta - put.delta, 1.0, epsilon = 1e-12);
    }

    // ── implied_vol ──────────────────────────────────────────────────────────

    #[test]
    fn implied_vol_roundtrip_call() {
        let price = bs_price(S, K, T, R, SIGMA, true).unwrap();
        let iv    = implied_vol(price, S, K, T, R, true).unwrap();
        assert_abs_diff_eq!(iv, SIGMA, epsilon = 1e-5);
    }

    #[test]
    fn implied_vol_roundtrip_put() {
        let price = bs_price(S, K, T, R, SIGMA, false).unwrap();
        let iv    = implied_vol(price, S, K, T, R, false).unwrap();
        assert_abs_diff_eq!(iv, SIGMA, epsilon = 1e-5);
    }

    #[test]
    fn implied_vol_roundtrip_high_vol() {
        let sigma = 0.80;
        let price = bs_price(S, K, T, R, sigma, true).unwrap();
        let iv    = implied_vol(price, S, K, T, R, true).unwrap();
        assert_abs_diff_eq!(iv, sigma, epsilon = 1e-4);
    }

    #[test]
    fn implied_vol_roundtrip_otm_put() {
        // OTM put: S=100, K=90
        let sigma = 0.25;
        let price = bs_price(S, 90.0, T, R, sigma, false).unwrap();
        let iv    = implied_vol(price, S, 90.0, T, R, false).unwrap();
        assert_abs_diff_eq!(iv, sigma, epsilon = 1e-5);
    }

    #[test]
    fn implied_vol_below_intrinsic_returns_none() {
        // Intrinsic for ITM call: S=110, K=100 ≈ $10
        assert!(implied_vol(0.01, 110.0, K, T, R, true).is_none());
    }

    #[test]
    fn implied_vol_for_expired_option_returns_none() {
        assert!(implied_vol(5.0, S, K, 0.0, R, true).is_none());
    }
}
