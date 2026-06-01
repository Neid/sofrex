use std::collections::BTreeMap;
use std::env;

use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use num::FromPrimitive;
use num::ToPrimitive;
use tracing::{debug, info, warn};

//use ftx::rest::{Market, WalletBalance, OrderInfo, OrderStatus, Side};
//use ftx::ws::Fill;

use crate::indicators::{
    InstantVolatility, MidPriceVolatility, RingStdDev, SpreadVolatility,
    BookOrderIntensity, RingBuffer
};
use crate::model::Ask;
use crate::model::Bid;
use crate::model::LimitOrderBook;
use crate::model::OrderId;
use crate::model::StrategyTrade;
use crate::model::{BestBook, CummulativePriceLevels};
use crate::model::{StrategyMarket, StrategyOrder, StrategyOrderStatus, StrategySide};

use super::simple::StrategyData;
use super::ProfitLossTracker;
use super::StrategyAction;
use super::StrategyCalc;

/// Avellaneda and stoikov strategy calculations
pub struct AvellanedaStoikov {
    pub market_info: StrategyMarket,
    pub sdata: StrategyData,

    // base_total: Decimal,
    // quote_total: Decimal,
    //const_start: Decimal,

    //reservation_price: Decimal,
    //optimal_bid: Decimal,
    //optimal_ask: Decimal,
    profit_loss: ProfitLossTracker,
    best_book_order: BestBook,
    
    //pub q_max: Decimal,
    pub current_position: Decimal,
    pub mid_price: Decimal,

    pub asset_volatility: InstantVolatility,
    pub spread_volatility: SpreadVolatility,
    pub mid_price_volatility: MidPriceVolatility,
    pub trading_intensity: BookOrderIntensity,
    pub price_levels: CummulativePriceLevels,

    pub past_order_ids: RingBuffer<OrderId>,

    // for debugging
    reservation_price: Decimal,
    optimal_bid: Decimal,
    optimal_ask: Decimal,
    dynamic_bid_quantity: Decimal,
    dynamic_ask_quantity: Decimal,
}

impl AvellanedaStoikov {

    pub fn update_indicators(&mut self) {
        if self.best_book_order.is_ask_set() && self.best_book_order.is_bid_set() {
            let mid_price = self.best_book_order.mid_price().round_dp(self.market_info.price_increment.scale());
            let spread = self.best_book_order.spread();

            self.asset_volatility.add_mid_price(mid_price);
            self.spread_volatility.add_spread(spread);
            self.mid_price_volatility.add_mid_price(mid_price);
        }
    }

    //avellaneda and stoikov market making strategy - hummingbot.org
    pub fn calculate_reservation_price_and_optimal_spread(&self) -> Option<(Decimal, Decimal, Decimal)> {
        // Risk factor (->0: high risk (reservation price closer to mid price), ->1: low risk)
        // The closer the risk_factor is to zero, the more symmetrical will be orders will be created,
        // and the Reservation price will be pretty much equal to the market mid price.
        //let gamma = dec!(0.12);
        //let kappa = dec!(2.0); // same as in doc/gr5.pdf

        // Trading Intensity requires Level II BO data which is expensive, so use only when there is something in
        let ti_kappa = if self.trading_intensity.is_ready() {
            self.trading_intensity.get_intensity()
        }
        else {
            None
        };


        //let curve_fit = best_book.price_level_curve_fit();
        //log::info!("curve_fit: {:?}", curve_fit);

        let gamma = 0.12;
        let kappa: f64;
        //let kappa = dec!(2); // same as in doc/gr5.pdf
        //let kappa = Decimal::from_f64(curve_fit[1] / 10f64.powi(7)).unwrap();
        if let Some(k) = ti_kappa {
            kappa = k[1];
        } else {
            kappa = 2.0;
        }
        log::debug!("gamma: {:?} kappa: {:?}", gamma, kappa);
        //if kappa < 0.0 {
        //    log::info!("SKIP NEGATIVE KAPPA");
        //    return None;
        //}

        // Volatility has to be in absolute values (prices) because in calculation of reservation price it's not multiplied by the current price, therefore
        // it can't be a percentage. The result of the multiplication has to be an absolute price value because it's being subtracted from the current price
        let asset_volatility = self.asset_volatility.get_volatility(); // standard deviation
        //let asset_volatility_dec = Decimal::from_f64(asset_volatility)?;
        //let mid_price_variance = Decimal::from_f64(asset_volatility.powi(2)).unwrap();
        let mid_price_variance = self.mid_price_volatility.variance();
        log::debug!("asset_volatility: {:.4} mid_price_variance: {:.4}", asset_volatility, mid_price_variance);

        if self.current_position > dec!(1) {
            log::warn!("current position {:.4} bigger than 1", self.current_position);
        }
    
        //let spread_volatility = Decimal::from_f64(spread_volatility.get_volatility()).unwrap_or_default();
        let spread_volatility = Decimal::from_f64(self.spread_volatility.std_dev())?;
        log::debug!(
            "current_pos: {:.6} asset_vol: {:.4} mid_price_variance: {:.4} spread_vol: {:.4}",
            self.current_position,
            asset_volatility,
            mid_price_variance,
            spread_volatility
        );

        let (base_total, quote_total) = {
            let sdata = self.sdata();
            (sdata.base_balance(), sdata.quote_balance())
        };
        let mid_price = self.best_book_order.mid_price().to_f64()?;
        let base_wallet_qty_f64 = base_total.to_f64()?;

        let bese_value = base_wallet_qty_f64 * mid_price;
        let inventory_value = bese_value + quote_total.to_f64()?;
        let inventory_value_base = inventory_value / mid_price;

        //const INVENTORY_TARGET_BASE_PCT: f64 = 0.5; //  50% - 50% base - quote
        //let target_inventory_value = inventory_value * INVENTORY_TARGET_BASE_PCT;
        //let target_inventory_amount = target_inventory_value / mid_price;

        // The amount of stocks owned - q - has to be in relative units, not absolute, because changing the portfolio size shouldn't change the reservation price
        // The reservation price should concern itself only with the strategy performance, i.e. amount of stocks relative to the target
        //let startegy_q: f64 = (base_wallet_qty_f64 - target_inventory_amount) / inventory_value_base;
        let startegy_q: f64 = self.current_position.to_f64()? / inventory_value_base;

        let time_left_fraction = 1.0;
        let reservation_price: f64 = mid_price - (startegy_q * gamma * mid_price_variance * time_left_fraction);

        let mut optimal_spread: f64 = gamma * mid_price_variance * time_left_fraction;

        // doc/gr5.pdf version does not do 2/gamma
        // original document has additional 2* and /gamma but doct/gr5.pdf does not
        let _tmp: f64 = 2.0 * (1.0 + gamma / kappa).ln() / gamma;
        optimal_spread += _tmp;
        let optimal_spread_half = optimal_spread / 2.0;

        let optimal_ask: Decimal = Decimal::from_f64(reservation_price + optimal_spread_half)?;
        let optimal_bid: Decimal = Decimal::from_f64(reservation_price - optimal_spread_half)?;

        let scale = self.market_info.price_increment.scale();
        let reservation_price_dec = Decimal::from_f64(reservation_price)?;

        let reservation_price = reservation_price_dec.round_dp(scale);
        let optimal_bid = optimal_bid.round_dp(scale);
        let optimal_ask = optimal_ask.round_dp(scale);
        Some((
            reservation_price,
            optimal_bid,
            optimal_ask,
        ))

        //self._reservation_price = price - (q * self._gamma * mid_price_variance * time_left_fraction)

        /*

        # Volatility has to be in absolute values (prices) because in calculation of reservation price it's not multiplied by the current price, therefore
            # it can't be a percentage. The result of the multiplication has to be an absolute price value because it's being subtracted from the current price
            vol = self.get_volatility()
            mid_price_variance = vol ** 2

        if self._execution_state.time_left is not None and self._execution_state.closing_time is not None:
                    # Avellaneda-Stoikov for a fixed timespan
                    time_left_fraction = Decimal(str(self._execution_state.time_left / self._execution_state.closing_time))
                else:
                    # Avellaneda-Stoikov for an infinite timespan
                    # The equations in the paper for this contain a few mistakes
                    # - the units don't align with the rest of the paper
                    # - volatility cancells itself out completely
                    # - the risk factor gets partially cancelled
                    # The proposed solution is to use the same equation as for the constrained timespan but with
                    # a fixed time left
                    time_left_fraction = 1

                self._reservation_price = price - (q * self._gamma * mid_price_variance * time_left_fraction)

                self._optimal_spread = self._gamma * mid_price_variance * time_left_fraction
                self._optimal_spread += 2 * Decimal(1 + self._gamma / self._kappa).ln() / self._gamma

                min_spread = price / 100 * Decimal(str(self._min_spread))

                max_limit_bid = price - min_spread / 2
                min_limit_ask = price + min_spread / 2

                self._optimal_ask = max(self._reservation_price + self._optimal_spread / 2, min_limit_ask)
                self._optimal_bid = min(self._reservation_price - self._optimal_spread / 2, max_limit_bid)

        */
    }

    /* Taken from doc/gr5.pdf */
    pub fn dynamic_order_size(&self) -> (Decimal, Decimal) {
        let (bid, ask) = crate::strategy::dynamic_order_size_calc(
            self.sdata().q_max().to_f64().unwrap_or_default(),
            self.current_position.to_f64().unwrap_or_default(),
            self.market_info.min_provide_size.to_f64().unwrap_or_default(),
        );
        (Decimal::from_f64(bid).unwrap_or_default(), Decimal::from_f64(ask).unwrap_or_default())
    }
}

impl StrategyCalc for AvellanedaStoikov {

    fn new(market_info: StrategyMarket, sdata: StrategyData, _best_book: &BestBook) -> Self {
        //q_max: Decimal, base_total: Decimal, quote_total: Decimal,

        //let const_start =  base_wallet.total;
        let market_name = market_info.name_clone();
        let exchange = market_info.exchange;
        AvellanedaStoikov {
            market_info,
            sdata,
            //base_total,
            //quote_total,
            //const_start, // the amount we started with (for inventory value log print)

            //reservation_price: dec!(0),
            //optimal_bid: dec!(0),
            //optimal_ask: dec!(0),
            profit_loss: ProfitLossTracker::new(),

            best_book_order: BestBook::new_spot(exchange, &market_name),
            //q_max,
            current_position: dec!(0),
            mid_price: dec!(0),

            asset_volatility: InstantVolatility::new(),
            spread_volatility: SpreadVolatility::new(),
            mid_price_volatility: MidPriceVolatility::new(),
            trading_intensity: BookOrderIntensity::new(),
            price_levels: CummulativePriceLevels::new(),

            past_order_ids: RingBuffer::new(1000),

            // for debugging
            reservation_price: dec!(0),
            optimal_bid: dec!(0),
            optimal_ask: dec!(0),
            dynamic_bid_quantity: dec!(0),
            dynamic_ask_quantity: dec!(0),
        }

    }

    fn sdata(&self) -> &StrategyData {
        &self.sdata
    }
    fn sdata_mut(&mut self) -> &mut StrategyData {
        &mut self.sdata
    }

    fn strategy_name(&self) -> &str {
        "AvellanedaStoikov"
    }

    fn interval_tick_secs(&self) -> u64 {
        let secs = env::var("INTERVAL_TICK").unwrap_or("5".to_string());
        secs.parse().unwrap_or(5)
    }

    fn book_order_intensity(&self) -> &BookOrderIntensity {
        &self.trading_intensity
    }

    fn market_info(&self) -> &StrategyMarket {
        &self.market_info
    }

    // fn update_wallet_balance(&mut self, base_total: Decimal, quote_total: Decimal) {
    //     self.base_total = base_total;
    //     self.quote_total = quote_total;
    // }

    // fn base_wallet_qty(&self) -> Decimal {
    //     self.base_total
    // }

    // fn quote_wallet_qty(&self) -> Decimal {
    //     self.quote_total
    // }

    /*
    pub fn inventory_value_print_log(&self) {
        let mid_price = self.best_book_order.mid_price();

        let inventory_value = self.base_wallet.total * mid_price + self.quote_wallet.total;
        let diff = self.base_wallet.total - self.const_start;
        let quote_start = self.quote_wallet.total + diff * mid_price;
        let quote_start_bid = self.quote_wallet.total + diff * self.best_book_order.bid_price;
        log::info!(
            "INVENTORY VALUE: {} start base {:?} quote start {:?} quote start bid {:?}",
            inventory_value,
            self.base_wallet.total + diff,
            quote_start,
            quote_start_bid
        );
    }
    */

    fn best_book(&self) -> &BestBook {
        &self.best_book_order
    }

    fn update_best_book(&mut self, update_bbo: &BestBook) -> StrategyAction {
        //log::info!("best book order: {best_book_order:?}");
        self.best_book_order.update(update_bbo);

        self.update_indicators();

        StrategyAction::None
    }


    fn update_order_book(&mut self, limit_order_book: &LimitOrderBook) -> StrategyAction {
        let bids: BTreeMap<Decimal, Decimal> = limit_order_book.bids.into();
        let asks: BTreeMap<Decimal, Decimal> = limit_order_book.asks.into();

        self.trading_intensity.add_orderbook(&bids, &asks);
        self.price_levels.update(&bids, &asks);

        let best_bid = bids.iter().next().unwrap();
        let best_ask = asks.iter().next().unwrap();

        self.best_book_order.update_data((best_bid, best_ask), limit_order_book.server_time);
        self.update_indicators();

        StrategyAction::None
    }

    fn update_order_info_data(&mut self, order: &dyn StrategyOrder) -> StrategyAction {

        if self.market_info.name_clone() != order.market_name() {
            log::error!("Strategy calc got fill from market {}, but it collects data from {}", order.market_name(), self.market_info.name_clone());
            return StrategyAction::None;
        }

        if order.status() == StrategyOrderStatus::New {
            self.past_order_ids.add_value(order.order_id());
        }
        else if order.is_instant_fill() || order.is_partial_fill_cancelled() { // instant fill
            if self.past_order_ids.find_value(order.order_id()).is_none() {
                self.past_order_ids.add_value(order.order_id());
            }
        }

        self.profit_loss.add_order_update(order);

        let filled = order.last_filled_size();
        if filled > dec!(0) {
            match order.side() {
                StrategySide::Buy => {
                    self.current_position += filled;
                }
                StrategySide::Sell => {
                    self.current_position -= filled;
                }
            }
        }
        StrategyAction::None
    }
    fn profit_loss(&self) -> &ProfitLossTracker {
        &self.profit_loss
    }

    fn update_fill_data(&mut self, _fill: &dyn StrategyTrade) -> StrategyAction {
        StrategyAction::None
    }


    fn find_past_order_id(&self, order_id: i64) -> Option<&OrderId> {
        self.past_order_ids.find_value(OrderId::from_i64(order_id))
    }
    
    fn calculate_action(&mut self) -> StrategyAction {
        let res_price_opt_spread = self.calculate_reservation_price_and_optimal_spread();
        if res_price_opt_spread.is_none() {
            warn!("reservation price and optimal spread not there");
            return StrategyAction::None;
        }
        let (reservation_price, optimal_bid, optimal_ask) = res_price_opt_spread.unwrap();
        self.reservation_price = reservation_price;
        self.optimal_bid = optimal_bid;
        self.optimal_ask = optimal_ask;

        let (bid_price, ask_price) ;
        let (market_bid_price, market_ask_price) = (self.best_book().bid_price(), self.best_book().ask_price());
        let (mut bid_quantity, mut ask_quantity) = self.dynamic_order_size();
        debug!("dynamic_order_size BID_QTY: {:?} ASK_QTY: {:?}", bid_quantity, ask_quantity);
        self.dynamic_bid_quantity = bid_quantity;
        self.dynamic_ask_quantity = ask_quantity;

        let mid_price = self.best_book().mid_price();

        let _optimal_spread = optimal_ask - optimal_bid;
        info!("Tick BID: {:?}({:?}) ASK: {:?}({}) MID: {:?} RES_P: {:?} OBID: {:?} OASK: {:?}",
                market_bid_price, bid_quantity, market_ask_price, ask_quantity, mid_price,
                reservation_price, optimal_bid, optimal_ask);
        //info!("BBO spread {:?} OPTIMAL spread {:?}", book_spread, optimal_spread);

        // we do post only orders so it will be cancelled if our price is better then current bid
        // somehow it usually happens when kappa goes below zero and those trades later seems to be loosing
        // some kind of jump in trading intensity
        // so skip that round
        //let min_price_inc = dec!(0.0025);
        let min_price_inc = self.market_info().price_increment;
        if optimal_bid >= market_ask_price {
            info!("optimal bid is too good {} vs market ask price {}, would match immediately", optimal_bid, market_ask_price);
            //bid_price = market_ask_price - min_price_inc;
            //bid_price = bid_price - min_price_inc;
            if market_bid_price + min_price_inc == market_ask_price {  // very tight spread, quite possible
                bid_price = market_bid_price;
            }
            else {
                bid_price = market_bid_price + min_price_inc;   // keep spread as wide as possible
            }
        }
        else {
            bid_price = optimal_bid;
        }
        if optimal_ask < market_bid_price {
            info!("optimal ask is too good {} vs market bid price {}, would match immediately", optimal_ask, market_bid_price);
            //ask_price = market_bid_price + min_price_inc;
            //ask_price = ask_price + min_price_inc;
            if market_ask_price - min_price_inc == market_bid_price {  // very tight spread, quite possible
                ask_price = market_ask_price;
            }
            else {
                ask_price = market_ask_price - min_price_inc;   // keep spread as wide as possible
            }
        }
        else {
            ask_price = optimal_ask;
        }

        let (base_balance, quote_balance) = {
            let sdata = self.sdata();
            (sdata.base_balance(), sdata.quote_balance())
        };

        if bid_price * bid_quantity > quote_balance {
            let new = quote_balance / bid_price * dec!(0.99);
            warn!("Not enough quote balance to make bid order, reduce bid quantity to 99% of quote balance {:?}->{:?}", bid_quantity, new);
            bid_quantity = new;
        }

        if ask_price * ask_quantity > base_balance {
            let new = base_balance / ask_price * dec!(0.99);
            warn!("Not enough base balance to make ask order, reduce ask quantity to 99% of base balance {:?}->{:?}", ask_quantity, new);
            ask_quantity = new;
        }

        let bid = Bid {
            price: bid_price,
            size: bid_quantity,
        };
        let ask = Ask {
            price: ask_price,
            size: ask_quantity,
        };
        StrategyAction::Make(bid, ask)
    }

    fn last_action(&self) -> Option<StrategyAction> {
        todo!("missing last action for AvellanedaStoikov");
    }
    
    fn debug_calculation_details(&self) -> String {
        format!("reservation_price: {:?} optimal_bid: {:?} optimal_ask: {:?} dynamic_bid_quantity: {:?} dynamic_ask_quantity: {:?}",
            self.reservation_price, self.optimal_bid, self.optimal_ask, self.dynamic_bid_quantity, self.dynamic_ask_quantity)
    }

    fn current_position(&self) -> Decimal {
        self.current_position
    }
    
}

#[cfg(test)]
mod tests {
    //use super::*;

    #[test]
    fn test_avellaneda_stoikov() {
        ()
    }

}

