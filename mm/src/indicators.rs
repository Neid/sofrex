use num::FromPrimitive;
use num::ToPrimitive;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::collections::VecDeque;
use std::ops::Add;
//use num::traits::Zero;
use num::Zero;
use peroxide::fuga::*;
use peroxide::hstack;
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::default::Default;


#[derive(Debug, Clone)]
pub struct RingBuffer<T> {
    buffer_size: usize,
    buffer: Vec<T>,
    index: usize,
    last_idx: usize,
}

impl<T> RingBuffer<T>
where
    T: Default + Clone + PartialEq + Zero,
{
    pub fn new(buffer_size: usize) -> RingBuffer<T> {
        assert!(buffer_size > 0, "RingBuffer must be > 0");

        RingBuffer {
            buffer_size,
            buffer: vec![T::default(); buffer_size],
            index: 0,
            last_idx: 0,
        }
    }

    pub fn add_value(&mut self, value: T) {
        self.buffer[self.index] = value;
        self.last_idx = self.index;
        self.index = (self.index + 1) % self.buffer_size;
    }

    #[allow(dead_code)]
    pub fn get_value(&self, index: usize) -> T {
        let idx = index % self.buffer_size;
        self.buffer[idx].clone()
    }

    pub fn get_last_value(&self) -> T {
        self.buffer[self.last_idx].clone()
    }

    pub fn find_value(&self, value: T) -> Option<&T> {
        self.buffer.iter().find(|& v| *v == value)
    }

    //#[allow(dead_code)]
    // pub fn find_value_mut(&mut self, value: T) -> Option<&mut T> {
    //     self.buffer.iter_mut().find(|&mut v| *v == value)
    // }

    pub fn len(&self) -> f64 {
        self.nonzero_elements().len() as f64
    }

    pub fn size(&self) -> usize {
        self.buffer_size
    }

    pub fn nonzero_elements(&self) -> Vec<T> {
        self.buffer
            .iter()
            .filter(|e| !e.is_zero())
            .cloned()
            .collect()
    }

    pub fn is_full(&self) -> bool {
        self.nonzero_elements().len() == self.buffer.len()
    }
}

pub trait RingStdDev {
    fn get_ring_buffer(&self) -> &RingBuffer<f64>;
    fn get_ring_buffer_mut(&mut self) -> &mut RingBuffer<f64>;

    fn add_sample(&mut self, sample: Decimal) {
        self.get_ring_buffer_mut()
            .add_value(sample.to_f64().unwrap());
    }

    fn add_sample_if_diff_from_last(&mut self, sample: Decimal) {
        let last = Decimal::from_f64(self.get_last_value()).unwrap_or_default();
        if last != sample {
            self.add_sample(sample);
        }
    }

    fn mean(&self) -> f64 {
        let nonzero = self.get_ring_buffer().nonzero_elements();
        let count: f64 = nonzero.len() as f64;
        let sum: f64 = nonzero.iter().sum();
        sum / count
    }

    // returns standard deviation
    fn variance(&self) -> f64 {
        let mean = self.mean();

        let ring_buffer = self.get_ring_buffer();

        let nonzero = ring_buffer.nonzero_elements();
        let variance: f64 = nonzero
            .iter()
            .map(|x| {
                let diff = *x - mean;
                diff * diff
            })
            .sum::<f64>()
            / ring_buffer.len();

        variance
    }

    fn std_dev(&self) -> f64 {
        self.variance().sqrt()
    }

    fn get_last_value(&self) -> f64 {
        self.get_ring_buffer().get_last_value()
    }
}

#[derive(Debug, Clone)]
pub struct InstantVolatility {
    ring_buffer: RingBuffer<f64>,
}

impl Default for InstantVolatility {
    fn default() -> Self {
        Self::new()
    }
}

impl InstantVolatility {
    pub fn new() -> Self {
        InstantVolatility {
            ring_buffer: RingBuffer::new(100),
        }
    }

    pub fn get_diff(&self) -> Vec<f64> {
        // out[i] = a[i+1] - a[i]
        // only for samples != 0

        let filtered: Vec<f64> = self.ring_buffer.nonzero_elements();
        filtered.windows(2).map(|w| w[1] - w[0]).collect()
    }

    // From hummingbot.org
    // The variance should be calculated between ticks and not with a mean of the whole buffer
    // Otherwise if the asset is trending, changing the length of the buffer would result in a greater
    // volatility as more ticks would be further away from the mean which is a nonsense result.
    // If volatility of the underlying doesn't change in fact, changing the length of the buffer shouldn't change the result.

    /*
        np_sampling_buffer = self._sampling_buffer.get_as_numpy_array()
        vol = np.sqrt(np.sum(np.square(np.diff(np_sampling_buffer))) / np_sampling_buffer.size)
        return vol
    */

    pub fn add_mid_price(&mut self, mid_price: Decimal) {
        self.ring_buffer.add_value(mid_price.to_f64().unwrap());
    }

    // returns standard deviation
    pub fn get_volatility(&self) -> f64 {
        let diff = self.get_diff();
        if diff.is_empty() {
            return 0.0;
        }
        let variance: f64 = diff.iter().map(|x| x * x).sum::<f64>() / diff.len() as f64;
        variance.sqrt()
    }

    #[allow(dead_code)]
    pub fn get_last_value(&self) -> f64 {
        self.ring_buffer.get_last_value()
    }
}

#[derive(Debug, Clone)]
pub struct SpreadVolatility {
    ring_buffer: RingBuffer<f64>,
}

impl RingStdDev for SpreadVolatility {
    fn get_ring_buffer(&self) -> &RingBuffer<f64> {
        &self.ring_buffer
    }

    fn get_ring_buffer_mut(&mut self) -> &mut RingBuffer<f64> {
        &mut self.ring_buffer
    }
}

impl Default for SpreadVolatility {
    fn default() -> Self {
        Self::new()
    }
}

impl SpreadVolatility {
    pub fn new() -> Self {
        SpreadVolatility {
            ring_buffer: RingBuffer::new(20),
        }
    }
    pub fn add_spread(&mut self, spread: Decimal) {
        self.add_sample_if_diff_from_last(spread);
    }

    #[allow(dead_code)]
    pub fn get_volatility(&self) -> f64 {
        self.variance()
    }
}

#[derive(Debug, Clone)]
pub struct MidPriceVolatility {
    ring_buffer: RingBuffer<f64>,
}

impl RingStdDev for MidPriceVolatility {
    fn get_ring_buffer(&self) -> &RingBuffer<f64> {
        &self.ring_buffer
    }

    fn get_ring_buffer_mut(&mut self) -> &mut RingBuffer<f64> {
        &mut self.ring_buffer
    }
}

impl Default for MidPriceVolatility {
    fn default() -> Self {
        Self::new()
    }
}

impl MidPriceVolatility {
    pub fn new() -> Self {
        MidPriceVolatility {
            ring_buffer: RingBuffer::new(100),
        }
    }
    pub fn add_mid_price(&mut self, mid_price: Decimal) {
        self.add_sample_if_diff_from_last(mid_price);
    }

    #[allow(dead_code)]
    pub fn get_volatility(&self) -> f64 {
        self.variance()
    }

    /// Returns the mean squared tick-to-tick price change: E[(Δprice)²].
    ///
    /// This is σ² in the Cartea-Jaimungal sense — variance of price *changes*,
    /// not variance of price *levels*.  Using level variance inflates σ² in
    /// trending markets because prices drift away from the historical mean.
    pub fn get_change_variance(&self) -> f64 {
        let prices = self.ring_buffer.nonzero_elements();
        if prices.len() < 2 { return 0.0; }
        let n = prices.len() - 1;
        prices.windows(2)
            .map(|w| (w[1] - w[0]).powi(2))
            .sum::<f64>()
            / n as f64
    }
}

#[derive(Debug, Clone, Copy)]
#[derive(Default)]
pub struct PriceLevel {
    price: Decimal,
    quantity: Decimal,
}
impl PriceLevel {
    fn new(price: Decimal, quantity: Decimal) -> PriceLevel {
        PriceLevel { price, quantity }
    }
    #[allow(dead_code)]
    fn new_pair(pair: (&Decimal, &Decimal)) -> PriceLevel {
        PriceLevel {
            price: *pair.0,
            quantity: *pair.1,
        }
    }
}
impl Add for PriceLevel {
    type Output = Self;
    fn add(self, price_level: PriceLevel) -> Self {
        PriceLevel {
            price: self.price, // + price_level.price,
            quantity: self.quantity + price_level.quantity,
        }
    }
}

impl Zero for PriceLevel {
    fn zero() -> Self {
        Self::default()
    }
    fn is_zero(&self) -> bool {
        self.price.is_zero() && self.quantity.is_zero()
    }
}
impl PartialEq for PriceLevel {
    fn eq(&self, other: &PriceLevel) -> bool {
        self.price == other.price // && self.quantity == other.quantity
    }
}
impl Ord for PriceLevel {
    fn cmp(&self, other: &Self) -> Ordering {
        self.price.cmp(&other.price)
    }
}
impl PartialOrd for PriceLevel {
    fn partial_cmp(&self, other: &PriceLevel) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Eq for PriceLevel {}

#[derive(Debug, Clone)]
pub struct BookOrderIntensity {
    // This is more like limit book order changing intensity (because we assume trades but trades do not happen so often as
    // price changes in order book). Used in alpha, kappa calculations
    trades: RingBuffer<PriceLevel>,
    //trades2: RingBuffer<BTreeMap<Decimal, Decimal>>,
    bids: BTreeMap<Decimal, Decimal>,
    asks: BTreeMap<Decimal, Decimal>,
}

impl Default for BookOrderIntensity {
    fn default() -> Self {
        Self::new()
    }
}

impl BookOrderIntensity {
    pub fn new() -> Self {
        BookOrderIntensity {
            trades: RingBuffer::new(200),
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
        }
    }

    pub fn is_ready(&self) -> bool {
        self.trades.is_full()
    }

    pub fn add_orderbook(
        &mut self,
        new_bids: &BTreeMap<Decimal, Decimal>,
        new_asks: &BTreeMap<Decimal, Decimal>,
    ) {
        // highest to lowest bids, lowest to highest asks
        let bid = new_bids.iter().next_back().unwrap();
        let ask = new_asks.iter().next().unwrap();
        //let price = (bid.0 + ask.0) / dec!(2);

        if self.bids.is_empty() || self.asks.is_empty() {
            self.bids = new_bids.clone();
            self.asks = new_asks.clone();
            return;
        }

        let prev_bid = self.bids.iter().next_back().unwrap();
        let prev_ask = self.asks.iter().next().unwrap();
        let prev_price = (prev_bid.0 + prev_ask.0) / dec!(2);
        //log::info!("prev_bid: {} prev_ask: {}, prev_price: {}", prev_bid.0, prev_ask.0, prev_price);

        // humming bot assumes gone as filled orders but this is just a change in top bids (change due to fill or cancelled/modified order)
        //Higher bids were filled
        let gone_bids = self.bids.iter().rev().filter_map(|b| {
            let price_diff = (b.0 - prev_price).abs();
            if bid.0 > b.0 {
                // price went up so ask orders filled
                None
            } else if b.0 == bid.0 {
                if bid.1 < b.1 {
                    // partial fill
                    let quantity = b.1 - bid.1;
                    //log::info!("BID partial_fil price_diff: {} quantity: {}", price_diff, quantity);
                    Some(PriceLevel::new(price_diff, quantity))
                } else {
                    None
                }
            } else {
                //log::info!("BID new fill price_diff: {} quantity: {}", price_diff, *b.1);
                Some(PriceLevel::new(price_diff, *b.1))
            }
        });

        let gone_asks = self.asks.iter().filter_map(|a| {
            let price_diff = (a.0 - prev_price).abs();
            if ask.0 < a.0 {
                // price went down so bid orders filled
                None
            } else if a.0 == ask.0 {
                if ask.1 < a.1 {
                    // partial fill
                    let quantity = a.1 - ask.1;
                    Some(PriceLevel::new(price_diff, quantity))
                } else {
                    None
                }
            } else {
                Some(PriceLevel::new(price_diff, *a.1))
            }
        });

        let chained: Vec<PriceLevel> = gone_bids.chain(gone_asks).collect();
        chained.iter().for_each(|&price_level| {
            self.trades.add_value(price_level);

            /*
            if let Some(found) = self.trades.find_value(price_level) {
                found.quantity += price_level.quantity;
            }
            else {
                self.trades.add_value(price_level);
            }
            */
        });

        self.bids = new_bids.clone();
        self.asks = new_asks.clone();
    }


    pub fn get_intensity(&self) -> Option<Vec<f64>> {
        let mut trades_consolidated: BTreeMap<Decimal, Decimal> = BTreeMap::new();
        let trades = self.trades.nonzero_elements();
        let max_trades_size = self.trades.size();

        trades.iter().for_each(|t| {
            // too much samples rescale
            let mut rounded = t.price;
            rounded.rescale(3);
            //log::info!("rescale {:?} -> {:?}", t.price, rounded);

            match trades_consolidated.get_mut(&rounded) {
                Some(found) => *found += t.quantity,
                None => {
                    trades_consolidated.insert(rounded, t.quantity);
                }
            }
        });

        //let price_level: Vec<f64> = trades_consolidated.keys().rev().map(|t| t.to_f64().unwrap()).collect();
        //let quantity: Vec<f64> = trades_consolidated.values().rev().map(|t| t.to_f64().unwrap()).collect();
        let mut price_level: Vec<f64> = Vec::new();
        let mut quantity: Vec<f64> = Vec::new();

        trades_consolidated.iter().for_each(|(price, qty)| {
            //println!("{},{}", price, qty);
            price_level.push(price.to_f64().unwrap());
            quantity.push(qty.to_f64().unwrap());
        });

        if trades.len().is_multiple_of(10) && trades.len() < max_trades_size {
            //log::debug!("number of intensity trades: {} trades consolidated: {}", trades.len(), trades_consolidated.len());
        }
        if trades_consolidated.len() < 4 {
            return None;
        }

        let data = hstack!(price_level, quantity);
        let n_init = vec![1f64, 1f64];

        // Optimizer setting
        let mut opt = Optimizer::new(data, quad);
        let p = opt
            .set_init_param(n_init)
            .set_max_iter(50)
            .set_method(LevenbergMarquardt)
            .set_lambda_init(1e-3)
            .set_lambda_max(1e+3)
            .optimize();
        //p.print(); // Optimized parameter
                   //opt.get_error().print();
        Some(p)
    }

}

fn quad(x: &Vec<f64>, n: Vec<AD>) -> Option<Vec<AD>> {
    // a*np.exp(-b*t)
    Some(
        x.iter()
            .map(|&t| AD1(t, 0f64))
            //.map(|t| n[0] * (-n[1] * t).exp())
            .map(|t| t.pow(n[0]))
            .collect(),
    )
    /*
    Some(
        x.clone().into_iter()
            .map(|t| AD1(t, 0f64))
            .map(|t| t.pow(n[0]))
            .collect()
    )
    */
}
/*
    From hummingbot.io

    from decimal import Decimal
from math import floor, ceil
import numpy as np
import pandas as pd
from scipy.optimize import curve_fit
from scipy.optimize import OptimizeWarning
from typing import (
    Tuple,
)
import warnings


cdef class TradingIntensityIndicator():

    def __init__(self, sampling_length: int = 30):
        self._alpha = 0
        self._kappa = 0
        self._trades = []
        self._bids_df = None
        self._asks_df = None
        self._sampling_length = sampling_length
        self._samples_length = 0

        warnings.simplefilter("ignore", OptimizeWarning)

    def _simulate_execution(self, bids_df, asks_df):
        self.c_simulate_execution(bids_df, asks_df)

    cdef c_simulate_execution(self, new_bids_df, new_asks_df):
        cdef:
            object _bids_df = self._bids_df
            object _asks_df = self._asks_df
            object bids_df = new_bids_df
            object asks_df = new_asks_df
            int _sampling_length = self._sampling_length
            object bid
            object ask
            object price
            object bid_prev
            object ask_prev
            object price_prev
            list trades

        # Estimate market orders that happened
        # Assume every movement in the BBO is caused by a market order and its size is the volume differential

        bid = bids_df["price"].iloc[0]
        ask = asks_df["price"].iloc[0]
        price = (bid + ask) / 2

        bid_prev = _bids_df["price"].iloc[0]
        ask_prev = _asks_df["price"].iloc[0]
        price_prev = (bid_prev + ask_prev) / 2

        trades = []

        # Higher bids were filled - someone matched them - a determined seller
        # Equal bids - if amount lower - partially filled
        for index, row in _bids_df[_bids_df['price'] >= bid].iterrows():
            if row['price'] == bid:
                if bids_df["amount"].iloc[0] < row['amount']:
                    amount = row['amount'] - bids_df["amount"].iloc[0]
                    price_level = abs(row['price'] - price_prev)
                    trades += [{'price_level': price_level, 'amount': amount}]
            else:
                amount = row['amount']
                price_level = abs(row['price'] - price_prev)
                trades += [{'price_level': price_level, 'amount': amount}]

        # Lower asks were filled - someone matched them - a determined buyer
        # Equal asks - if amount lower - partially filled
        for index, row in _asks_df[_asks_df['price'] <= ask].iterrows():
            if row['price'] == ask:
                if asks_df["amount"].iloc[0] < row['amount']:
                    amount = row['amount'] - asks_df["amount"].iloc[0]
                    price_level = abs(row['price'] - price_prev)
                    trades += [{'price_level': price_level, 'amount': amount}]
            else:
                amount = row['amount']
                price_level = abs(row['price'] - price_prev)
                trades += [{'price_level': price_level, 'amount': amount}]

        # Add trades
        self._trades += [trades]
        if len(self._trades) > _sampling_length:
            self._trades = self._trades[1:]

    def _estimate_intensity(self):
        self.c_estimate_intensity()

    cdef c_estimate_intensity(self):
        cdef:
            dict trades_consolidated
            list lambdas
            list price_levels

        # Calculate lambdas / trading intensities
        lambdas = []

        trades_consolidated = {}
        price_levels = []
        for tick in self._trades:
            for trade in tick:
                if trade['price_level'] not in trades_consolidated.keys():
                    trades_consolidated[trade['price_level']] = 0
                    price_levels += [trade['price_level']]

                trades_consolidated[trade['price_level']] += trade['amount']

        price_levels = sorted(price_levels, reverse=True)

        for price_level in price_levels:
            if len(lambdas) == 0:
                lambdas += [trades_consolidated[price_level]]
            else:
                lambdas += [trades_consolidated[price_level]]

        # Adjust to be able to calculate log
        lambdas_adj = [10**-10 if x==0 else x for x in lambdas]

        # Fit the probability density function; reuse previously calculated parameters as initial values
        try:
            params = curve_fit(lambda t, a, b: a*np.exp(-b*t),
                               price_levels,
                               lambdas_adj,
                               p0=(self._alpha, self._kappa),
                               method='dogbox',
                               bounds=([0, 0], [np.inf, np.inf]))

            self._kappa = Decimal(str(params[0][1]))
            self._alpha = Decimal(str(params[0][0]))
        except (RuntimeError, ValueError) as e:
            pass

    def add_sample(self, value: Tuple[pd.DataFrame, pd.DataFrame]):
        bids_df = value[0]
        asks_df = value[1]

        if bids_df.empty or asks_df.empty:
            return

        # Skip snapshots where no trades occured
        if self._bids_df is not None and self._bids_df.equals(bids_df):
            return

        if self._asks_df is not None and self._asks_df.equals(asks_df):
            return

        if self._bids_df is not None and self._asks_df is not None:
            # Retrieve previous order book, evaluate execution
            self.c_simulate_execution(bids_df, asks_df)

            if self.is_sampling_buffer_full:
                # Estimate alpha and kappa
                self.c_estimate_intensity()

        # Store the orderbook
        self._bids_df = bids_df
        self._asks_df = asks_df

    @property
    def current_value(self) -> Tuple[float, float]:
        return self._alpha, self._kappa

    @property
    def is_sampling_buffer_full(self) -> bool:
        return len(self._trades) == self._sampling_length

    @property
    def is_sampling_buffer_changed(self) -> bool:
        is_changed = self._samples_length != len(self._trades)
        self._samples_length = len(self._trades)
        return is_changed

    @property
    def sampling_length(self) -> int:
        return self._sampling_length

    */


// ── ToxicityGate ──────────────────────────────────────────────────────────────

/// Which signals fired in the last [`ToxicityGate::signals`] call.
#[derive(Debug, Clone, Copy, Default)]
pub struct ToxicSignals {
    /// Short-window trade rate > `intensity_mult` × long-window rate.
    pub intensity_spike: bool,
    /// Imbalance flipped hard recently — gate latched for `flip_latch_ms`.
    pub imbalance_flip:  bool,
    /// ≥ `sided_threshold` fraction of the last `sided_n` trades are one-directional.
    pub one_sided_tape:  bool,
}

impl ToxicSignals {
    pub fn is_toxic(self) -> bool {
        self.intensity_spike || self.imbalance_flip || self.one_sided_tape
    }
}

/// Three-signal toxicity gate for protecting quote posting against adverse flow.
///
/// Signals (any one fires the gate):
///   1. **Intensity spike** — trade rate in `short_ms` > `intensity_mult` × rate in `long_ms`.
///   2. **Imbalance flip** — buy/sell volume imbalance reverses by ≥ `flip_threshold`; latches
///      for `flip_latch_ms`.
///   3. **One-sided tape** — ≥ `sided_threshold` fraction of the last `sided_n` trades share
///      the same aggressor direction.
pub struct ToxicityGate {
    trades_short:   VecDeque<u64>,
    trades_long:    VecDeque<u64>,
    pub short_ms:   u64,
    pub long_ms:    u64,
    pub intensity_mult: f64,

    imb_buf:        VecDeque<(u64, bool, f64)>,
    pub imb_window_ms: u64,
    imb_buy:        f64,
    imb_sell:       f64,
    prev_imbalance: f64,
    pub flip_threshold:  f64,
    pub flip_latch_ms:   u64,
    flip_until_ms:  u64,
    pub imb_min_trades: usize,

    sided_buf:      VecDeque<bool>,
    pub sided_n:    usize,
    pub sided_threshold: f64,
}

impl Default for ToxicityGate {
    fn default() -> Self { Self::new() }
}

impl ToxicityGate {
    pub fn new() -> Self {
        Self {
            trades_short:   VecDeque::new(),
            trades_long:    VecDeque::new(),
            short_ms:       500,
            long_ms:        5_000,
            intensity_mult: 3.0,

            imb_buf:        VecDeque::new(),
            imb_window_ms:  1_000,
            imb_buy:        0.0,
            imb_sell:       0.0,
            prev_imbalance: 0.0,
            flip_threshold:  0.6,
            flip_latch_ms:   2_000,
            flip_until_ms:   0,
            imb_min_trades:  10,

            sided_buf:       VecDeque::new(),
            sided_n:         20,
            sided_threshold: 0.8,
        }
    }

    pub fn update(&mut self, is_buy: bool, vol: f64, ts_ms: u64) {
        self.trades_short.push_back(ts_ms);
        self.trades_long.push_back(ts_ms);
        while self.trades_short.front().map_or(false, |&t| ts_ms.saturating_sub(t) > self.short_ms) {
            self.trades_short.pop_front();
        }
        while self.trades_long.front().map_or(false, |&t| ts_ms.saturating_sub(t) > self.long_ms) {
            self.trades_long.pop_front();
        }

        self.imb_buf.push_back((ts_ms, is_buy, vol));
        if is_buy { self.imb_buy += vol; } else { self.imb_sell += vol; }
        while let Some(&(old_ts, old_buy, old_vol)) = self.imb_buf.front() {
            if ts_ms.saturating_sub(old_ts) > self.imb_window_ms {
                self.imb_buf.pop_front();
                if old_buy { self.imb_buy -= old_vol; } else { self.imb_sell -= old_vol; }
            } else { break; }
        }
        let total = self.imb_buy + self.imb_sell;
        let new_imb = if total > 1e-9 { (self.imb_buy - self.imb_sell) / total } else { 0.0 };
        if self.imb_buf.len() >= self.imb_min_trades
            && (new_imb - self.prev_imbalance).abs() >= self.flip_threshold
        {
            self.flip_until_ms = ts_ms + self.flip_latch_ms;
        }
        self.prev_imbalance = new_imb;

        if self.sided_buf.len() == self.sided_n { self.sided_buf.pop_front(); }
        self.sided_buf.push_back(is_buy);
    }

    pub fn signals(&self, ts_ms: u64) -> ToxicSignals {
        ToxicSignals {
            intensity_spike: self.intensity_spike(),
            imbalance_flip:  self.flip_until_ms > 0 && ts_ms < self.flip_until_ms,
            one_sided_tape:  self.one_sided_tape(),
        }
    }

    pub fn is_toxic(&self, ts_ms: u64) -> bool { self.signals(ts_ms).is_toxic() }

    pub fn intensity_ratio(&self) -> f64 {
        let long_rate = self.trades_long.len() as f64 / (self.long_ms as f64 / 1_000.0);
        if long_rate < 1e-9 { return 0.0; }
        self.trades_short.len() as f64 / (self.short_ms as f64 / 1_000.0) / long_rate
    }

    pub fn imbalance(&self) -> f64 { self.prev_imbalance }

    pub fn buy_fraction(&self) -> f64 {
        let n = self.sided_buf.len();
        if n == 0 { return 0.5; }
        self.sided_buf.iter().filter(|&&b| b).count() as f64 / n as f64
    }

    fn intensity_spike(&self) -> bool {
        if self.trades_long.len() < 5 { return false; }
        let short_rate = self.trades_short.len() as f64 / (self.short_ms as f64 / 1_000.0);
        let long_rate  = self.trades_long.len()  as f64 / (self.long_ms  as f64 / 1_000.0);
        long_rate > 0.0 && short_rate > self.intensity_mult * long_rate
    }

    fn one_sided_tape(&self) -> bool {
        let n = self.sided_buf.len();
        if n < self.sided_n / 2 { return false; }
        let frac = self.buy_fraction();
        frac > self.sided_threshold || frac < (1.0 - self.sided_threshold)
    }
}

#[cfg(test)]
mod tests {
    use num::FromPrimitive;

    use super::*;

    #[test]
    #[should_panic]
    fn test_ring_buffer_grater_0() {
        let _: RingBuffer<usize> = RingBuffer::new(0);
    }

    #[test]
    fn test_ring_buffer() {
        let mut rbuff = RingBuffer::new(3);
        assert_eq!(rbuff.get_last_value(), 0.0);

        rbuff.add_value(10.0);
        rbuff.add_value(20.0);
        rbuff.add_value(30.0);

        assert_eq!(rbuff.buffer.len(), 3);
        assert_eq!(rbuff.get_value(0), 10.0);
        assert_eq!(rbuff.get_value(1), 20.0);
        assert_eq!(rbuff.get_last_value(), 30.0);

        rbuff.add_value(40.0);
        assert_eq!(rbuff.buffer.len(), 3);
        assert_eq!(rbuff.get_value(0), 40.0);
        assert_eq!(rbuff.get_value(3), 40.0);
        assert_eq!(rbuff.get_last_value(), 40.0);

        for i in 1..12 {
            rbuff.add_value(i as f64);
        }
        assert_eq!(rbuff.buffer.len(), 3);

        println!("ring buffer {:?}", rbuff);

        assert_eq!(rbuff.get_value(30), 9.0);
        assert_eq!(rbuff.get_value(31), 10.0);
        assert_eq!(rbuff.get_value(32), 11.0);
        assert_eq!(rbuff.get_last_value(), 11.0);
    }

    #[test]
    fn test_instant_volatility() {
        let mut diff_test = InstantVolatility::new();
        diff_test.add_mid_price(dec!(1));
        diff_test.add_mid_price(dec!(2));
        diff_test.add_mid_price(dec!(3));

        let diff = diff_test.get_diff();
        assert_eq!(diff, [1.0, 1.0]);

        let mut diff_test2 = InstantVolatility::new();
        for i in 1..11 {
            diff_test2.add_mid_price(Decimal::from_u32(i).unwrap());
        }

        let diff2 = diff_test2.get_diff();
        assert_eq!(diff2, vec![1.0; 9]);

        let mut iv = InstantVolatility::new();
        let prices = [12.4, 12.6, 12.3456, 12.11, 11.99, 11.76, 12.80];
        for price in prices {
            let p = Decimal::from_f64(price).unwrap();
            iv.add_mid_price(p);
        }
        println!("instant_volatility {:?}", iv);
        println!("instant_volatility {:?}", iv.get_diff());
        let len_windows: f64 = (prices.len() - 1) as f64;
        assert_eq!(iv.get_diff().len() as f64, len_windows);

        let diff: f64 = prices
            .windows(2)
            .map(|w| w[1] - w[0])
            .map(|x| x * x)
            .sum::<f64>()
            / len_windows;
        let sd = diff.sqrt();
        let volatility = iv.get_volatility();
        println!("volatility: {:?} standard deviation: {:?}", volatility, sd);

        assert_eq!(volatility, sd);
    }

    #[test]
    fn test_spread_volatility() {
        let mut sv = SpreadVolatility::new();
        let samples = [
            0.0025, 0.01, 0.0125, 0.1, 0.05, 0.05, 0.03, 0.0075, 0.0175, 0.0175,
        ];
        for spread in samples {
            sv.add_spread(Decimal::from_f64(spread).unwrap());
        }

        assert_eq!(sv.ring_buffer.len(), 8.0);
        assert_eq!(sv.std_dev(), 0.030439489154714804);

        let volatility = sv.get_volatility();
        assert_eq!(volatility, sv.variance());
        assert_eq!(volatility, 0.0009265625000000001);
    }

    #[test]
    fn test_book_order_intensity() {

    }

    // ── ToxicityGate ─────────────────────────────────────────────────────────

    #[test]
    fn intensity_spike_fires_on_burst() {
        let mut g = ToxicityGate::new();
        for i in 0..5u64 { g.update(true, 1.0, i * 1_000); }
        for i in 0..10u64 { g.update(true, 1.0, 5_000 + i * 50); }
        let ts = 5_450u64;
        assert!(g.signals(ts).intensity_spike, "ratio={:.2}x", g.intensity_ratio());
        assert!(g.is_toxic(ts));
    }

    #[test]
    fn intensity_spike_absent_during_steady_baseline() {
        let mut g = ToxicityGate::new();
        for i in 0..5u64 { g.update(true, 1.0, i * 1_000); }
        assert!(!g.signals(4_000).intensity_spike);
    }

    #[test]
    fn imbalance_flip_latches_and_expires() {
        let mut g = ToxicityGate::new();
        for i in 0..10u64 { g.update(true, 1.0, i * 90); }
        g.update(false, 100.0, 950);
        assert!(g.signals(1_450).imbalance_flip, "imb={:.2}", g.imbalance());
        assert!(!g.signals(3_000).imbalance_flip, "latch should expire");
    }

    #[test]
    fn one_sided_tape_fires_at_80pct_buys() {
        let mut g = ToxicityGate::new();
        for i in 0..18u64 { g.update(true,  1.0, i * 100); }
        for i in 0..2u64  { g.update(false, 1.0, (18 + i) * 100); }
        assert!(g.signals(2_000).one_sided_tape, "buy_frac={:.2}", g.buy_fraction());
    }

    #[test]
    fn gate_clear_on_normal_mixed_traffic() {
        let mut g = ToxicityGate::new();
        for i in 0..20u64 { g.update(i % 2 == 0, 1.0, i * 300); }
        let sig = g.signals(6_000);
        assert!(!sig.is_toxic(), "{sig:?}");
    }
}
