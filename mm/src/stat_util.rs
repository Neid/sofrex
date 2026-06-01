// - simple Kalman filter for dynamic linear regression (perp = alpha + beta*spot)

// Kalman-filter math below uses standard upper-case notation (P, Q, R, K, S, ...).
#![allow(non_snake_case)]

use std::collections::VecDeque;


// Basic trading signal for Kalman filter: open when residual exceeds entry_z * sigma, close when it crosses exit_z * sigma
#[derive(Debug, Clone)]
pub struct KalmanConfig {
    pub entry_z: f64,
    pub exit_z: f64,
    pub lookback: usize,
}

pub const KALMAN_CONFIG: KalmanConfig  = KalmanConfig {
    entry_z: 2.0,
    exit_z: 0.5,
    lookback: 200
};

impl Default for KalmanLR {
    fn default() -> Self {
        KalmanLR::new(KALMAN_CONFIG)
    }
}

// Kalman filter state for linear regression: perp = alpha + beta * spot + noise
#[derive(Debug)]
pub struct KalmanLR {
    // State vector x = [alpha, beta]^T
    x: nalgebra::DVector<f64>, // 2x1
    // Covariance of the state
    P: nalgebra::DMatrix<f64>, // 2x2
    // Process noise covariance Q (how fast alpha/beta can change)
    Q: nalgebra::DMatrix<f64>,
    // Observation noise variance R
    R: f64,

    pub config: KalmanConfig,
    residuals: VecDeque<f64>,
}

impl KalmanLR {
    pub fn new(config: KalmanConfig) -> Self {

        // Initialize Kalman filter with some priors
        // We expect perp ≈ spot, so alpha0=0, beta0=1
        // Small process noise means parameters change slowly.
        let alpha0 = 0.0;
        let beta0 = 1.0;
        let P0 = 1.0;
        let q_alpha = 1e-5;
        let q_beta = 1e-5;
        let r = 1e-2;

        let x = nalgebra::DVector::from_vec(vec![alpha0, beta0]);
        let mut P = nalgebra::DMatrix::zeros(2, 2);
        P[(0, 0)] = P0;
        P[(1, 1)] = P0;
        let mut Q = nalgebra::DMatrix::zeros(2, 2);
        Q[(0, 0)] = q_alpha;
        Q[(1, 1)] = q_beta;
        KalmanLR { x, P, Q, R: r, config, residuals: VecDeque::new()}
    }

    // Observation: y = H * x + noise, where H = [1, spot]
    // For each new perp price y and spot value s, update the state.
    pub fn update(&mut self, price_a: f64, price_b: f64) -> (f64, f64) {
        use nalgebra::{DMatrix, DVector};
        // Predict step (random walk on parameters)
        // x_pred = x
        // P_pred = P + Q
        let x_pred = self.x.clone();
        let P_pred = &self.P + &self.Q;

        // Observation model
        let h = DVector::from_vec(vec![1.0, price_a]); // 2x1
        let y = price_b;

        // Innovation covariance: S = H * P_pred * H^T + R
        let S = (h.transpose() * &P_pred * &h)[(0, 0)] + self.R;

        // Kalman gain: K = P_pred * H^T * S^{-1}
        let K = &P_pred * h.clone() * (1.0 / S);

        // Update state: x = x_pred + K * (y - H * x_pred)
        let residual = y - (h.transpose() * &x_pred)[(0, 0)];
        self.x = x_pred + &K * residual;

        // Update covariance: P = (I - K H^T) P_pred
        let I = DMatrix::identity(2, 2);
        self.P = (I - &K * h.transpose()) * P_pred;

        // update Kalman with current pair
        let predicted = self.predict_price_b(price_a);
        let residual = price_b - predicted;
        // maintain rolling residuals
        self.residuals.push_back(residual);
        if self.residuals.len() > self.config.lookback {
            self.residuals.pop_front();
        }

        // Return (alpha, beta) and the residual (spread)
        let alpha = self.x[0];
        let beta = self.x[1];
        (alpha, beta)
    }

    pub fn alpha(&self) -> f64 {
        self.x[0]
    }
    pub fn beta(&self) -> f64 {
        self.x[1]
    }

    fn predict_price_b(&self, price_a: f64) -> f64 {
        self.x[0] + self.x[1] * price_a
    }

    pub fn calc_zscore(&self) -> f64 {
        // compute mean and std
        let (mean, std) = if self.residuals.len() >= 10 {
            let mean = self.residuals.iter().sum::<f64>() / (self.residuals.len() as f64);
            let var = self.residuals.iter().map(|r| (r-mean).powi(2)).sum::<f64>() / (self.residuals.len() as f64);
            (mean, var.sqrt().max(1e-8))
        } else { (0.0, 1.0) };

        let residual = self.residuals.back().copied().unwrap_or_default();
        let z = (residual - mean) / std;
        z
    }
}



pub const EWMA_ALPHA: f64 = 0.05;
// Exponential Weighted Correlation
#[derive(Debug, Default)]
pub struct EWMACorrelation {
    price_x: f64,
    price_y: f64,
    mean_x: f64,
    mean_y: f64,
    cov_xy: f64,
    var_x: f64,
    var_y: f64,
    ewma_corr: f64
}

impl EWMACorrelation {
    pub fn new(price_x: f64, price_y: f64) -> Self {
        Self {
            price_x,
            price_y,
            ..Default::default()
        }
    }

    pub fn ewma_corr(&self) -> f64 {
        self.ewma_corr
    }

    /// EWMA correlation on returns (spot returns vs perp returns)
    pub fn update_and_calc_ewma_corr(&mut self, price_x: f64, price_y: f64) -> f64 {

        let ret_x = (price_x / self.price_x) - 1.0;
        let ret_y = (price_y / self.price_y) - 1.0;
        self.price_x = price_x;
        self.price_y = price_y;

        // EWMA update
        self.mean_x = (1.0 - EWMA_ALPHA) * self.mean_x + EWMA_ALPHA * ret_x;
        self.mean_y = (1.0 - EWMA_ALPHA) * self.mean_y + EWMA_ALPHA * ret_y;
        let dx = ret_x - self.mean_x;
        let dy = ret_y - self.mean_y;
        self.cov_xy = (1.0 - EWMA_ALPHA) * self.cov_xy + EWMA_ALPHA * dx * dy;
        self.var_x = (1.0 - EWMA_ALPHA) * self.var_x + EWMA_ALPHA * dx * dx;
        self.var_y = (1.0 - EWMA_ALPHA) * self.var_y + EWMA_ALPHA * dy * dy;

        if self.var_x > 0.0 && self.var_y > 0.0 {
            self.ewma_corr = self.cov_xy / (self.var_x.sqrt() * self.var_y.sqrt());
            // clamp
            if self.ewma_corr.is_nan() || self.ewma_corr.is_infinite() {
                self.ewma_corr = 0.0;
            }
        } else {
            self.ewma_corr = 0.0;
        }

        self.ewma_corr
    }
}