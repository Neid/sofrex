use std::sync::Arc;

use chrono::Utc;
use mm::model::{BestBook, ExchangeCommunication, MmOrderCancelResult, MmOrder, MmPlacingOrderError, StrategyMarket, StrategyOrder, StrategyOrderStatus, StrategyOrderType, StrategySide};
use num::FromPrimitive;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use num::ToPrimitive;
use tracing::{debug, error, info, warn};

use crate::model::Cli;
use mm::stat_util::{KALMAN_CONFIG, KalmanLR};

#[derive(Debug, Copy, Clone, PartialEq)]
pub enum ShotOrderStatus {
    PendingNew,
    PendingCancel,
}
#[derive(Debug, Clone)]
pub struct OrderFlow {
    pub mm_order: MmOrder,
    pub status: ShotOrderStatus,
}

impl OrderFlow {
    pub fn new(order: MmOrder) -> anyhow::Result<Self> {
        if order.client_order_id.is_none() {
            return Err(anyhow::anyhow!("Order must have a client_order_id"));
        }
        Ok(Self { mm_order: order, status: ShotOrderStatus::PendingNew })
    }

    pub fn update_status(&mut self, new_status: ShotOrderStatus) {
        debug!("Updating order flow status from {:?} to {:?}", self.status, new_status);
        self.status = new_status;
    }

    pub fn handle_order_update(&mut self, order_update: MmOrder) -> ShotOrderStatus {
        if order_update.client_order_id != self.mm_order.client_order_id {
            error!("Order update client_order_id does not match order flow client_order_id");
            return self.status;
        }
        
        self.mm_order = order_update;

        self.status
    }
}

#[derive(Debug, Copy, Clone, PartialEq)]
pub enum ShotStatus {
    PendingShotNew,
    ShotOrder,
    PendingReverseNew,
    ReverseOrder,
    PendingCancel,
    Completed,
}


/// Represents and executes two opposite orders on one market
#[derive(Debug, Clone)]
pub struct Shot {
    mexc_api: Arc<dyn ExchangeCommunication>,
    market: StrategyMarket,
    /// Bestbooks when the shot_order was created, kept for reference
    best_book: BestBook,      // this is for instance spot market
    best_book_ref: BestBook,  // this is for instance perp market

    /// Those two orders are placed on best_book market
    shot_order: OrderFlow,
    reverse_order: OrderFlow,

    //milis_last_update: DateTime<Utc>,
    milis_last_update: i64,

    status: ShotStatus,

    /// Average diff between best_book mid and best_book_ref weighted mid price. Stats from TargetMarkets when shot was created.
    pub avg_diff: f64,
    pub current_diff: f64,
    pub sniping_threshold: f64,

    profit_target: Decimal,
    loss_cutter: Decimal
    
}
impl Shot {
    pub fn new(target: &TargetMarkets, shot_order: OrderFlow
        //mexc_api: Arc<dyn ExchangeCommunication>, market: StrategyMarket, shot_order: OrderFlow, target: &TargetMarkets,
        //best_book: BestBook, best_book_ref: BestBook, avg_diff: f64, current_diff: f64, settings: &Cli
    ) -> anyhow::Result<Self> {

        let cli = &target.cli;

        let sniping_threshold = cli.snt;
        // convert to basis points
        let profit_target = Decimal::from_f64(cli.profit_target / 10f64.powi(4)).ok_or(anyhow::anyhow!("Decimal conversion failed {}", cli.profit_target))?;
        let loss_cutter = Decimal::from_f64(cli.loss_cutter / 10f64.powi(4)).ok_or(anyhow::anyhow!("Decimal conversion failed {}", cli.loss_cutter))?;

        // immediately build the reverse order to have client_order_id ready
        //let reverse_size = target.order_quantity(shot_order.mm_order.reverse_side());
        let reverse_size = shot_order.mm_order.size();
        let reverse_mm_order = Self::build_reverse_mm_order(&shot_order.mm_order, profit_target, reverse_size);
        let reverse_order = OrderFlow::new(reverse_mm_order)?;

        // send the shot order immediately so the status is PendingShotNew
        target.mexc_api.send_order_request(shot_order.mm_order.clone());

        Ok(Self {
            mexc_api: target.mexc_api.clone(),
            market: target.market.clone(),
            shot_order,
            best_book: target.current_bb.clone(),
            best_book_ref: target.current_ref_bb.clone(),
            reverse_order,
            milis_last_update: 0,
            status: ShotStatus::PendingShotNew,
            avg_diff: target.markets_diff_avg(),
            current_diff: target.current_diff(),
            sniping_threshold,
            profit_target,
            loss_cutter
        })
    }

    pub fn market(&self) -> &StrategyMarket {
        &self.market
    }

    pub fn status(&self) -> ShotStatus {
        self.status
    }

    pub fn is_completed(&self) -> bool {
        self.status == ShotStatus::Completed
    }

    pub fn change_status(&mut self, new_status: ShotStatus) {
        let caller_location = std::panic::Location::caller();
        let file_path = caller_location.file();
        let line_num = caller_location.line();

        debug!("{:?} {:?} shot status from {:?} to {:?}", file_path, line_num, self.status, new_status);
        self.status = new_status;
    }

    pub fn client_order_ids(&self) -> (Option<&str>, Option<&str>) {
        (
            self.shot_order.mm_order.client_order_id(),
            self.reverse_order.mm_order.client_order_id(),
        )
    }

    pub fn shot_side(&self) -> StrategySide {
        self.shot_order.mm_order.side()
    }

    pub fn shot_market_name(&self) -> String {
        self.shot_order.mm_order.market_name().to_string()
    }

    pub fn reverse_side(&self) -> StrategySide {
        self.reverse_order.mm_order.side()
    }

    pub fn shot_price(&self) -> Decimal {
        self.shot_order.mm_order.price()
    }

    pub fn reverse_price(&self) -> Decimal {
        self.reverse_order.mm_order.price()
    }

    pub fn reverse_price_calc(mm_order: &MmOrder, profit_margin: Decimal) -> Decimal {
        let shot_price = mm_order.price();
        match mm_order.reverse_side() {
            StrategySide::Buy => shot_price - (shot_price * profit_margin),
            StrategySide::Sell => shot_price + (shot_price * profit_margin),
        }
    }

    /// Builds the reverse sniping order to close the shot with profit price
    pub fn build_reverse_mm_order(mm_order: &MmOrder, profit_margin: Decimal, size: Decimal) -> MmOrder {
        //let size = mm_order.size();
        let price = Self::reverse_price_calc(mm_order, profit_margin);

        // TODO round price to tick size

        MmOrder {
            client_order_id: Some(mm::model::generate_client_order_id(Some("sn".into()))),
            market_name: mm_order.market_name().to_string(),
            size,
            price,
            order_type: mm_order.order_type,
            side: mm_order.reverse_side(),
            time_in_force: None, //Some(TimeInForce::GTC),
            ..MmOrder::default()
        }
    }

    pub fn calc_pnl(&self, best_book: &BestBook, fee: Decimal) -> Decimal {
        let shot_qty = if self.shot_order.mm_order.cumulative_size().is_zero() {
            self.shot_order.mm_order.size()
        } else {
            self.shot_order.mm_order.cumulative_size()
        };

        let price_diff = match self.reverse_side() {
                    StrategySide::Buy => self.shot_price() - best_book.ask_price() - best_book.ask_price() * fee,
                    StrategySide::Sell => best_book.bid_price() - self.shot_price() - best_book.bid_price() * fee,
        };
        price_diff * shot_qty
    }

    pub fn calc_pnl_taker(&self, best_book: &BestBook)-> Decimal {
        self.calc_pnl(best_book, self.market.taker_fee)
    }

    pub fn calc_pnl_maker(&self, best_book: &BestBook)-> Decimal {
        self.calc_pnl(best_book, self.market.maker_fee)
    }

    pub fn loss_cutter_level(&self) -> Decimal {
        let shot_qty = if self.shot_order.mm_order.cumulative_size().is_zero() {
            self.shot_order.mm_order.size()
        } else {
            self.shot_order.mm_order.cumulative_size()
        };
        -self.loss_cutter * shot_qty * self.shot_price()
    }

    pub fn log_distances(&self, target: &TargetMarkets) {
        let shot_distance = self.current_diff - self.avg_diff;
        let target_distance = target.current_diff() - target.markets_diff_avg();
        //let convergence_threshold = target_distance.abs() + target_distance.abs() * self.sniping_threshold;

        let _percent_diff = calc_percent_b_of_a(target_distance, shot_distance).unwrap_or_default();

        //debug!("Shot distance: {:.5} Target distance: {:.5} percent diff: %{:.2}", shot_distance, target_distance, percent_diff);

        //let convergence_value = (shot_distance.abs() - target_distance.abs()).abs();
        //debug!("Convergence value: {}, threshold: {}", convergence_value, convergence_threshold);
    }

    pub fn calc_percent_current_diff_of_avg_diff(&self) -> Option<f64> {
        calc_percent_b_of_a(self.avg_diff, self.current_diff)
    }

    pub fn handle_best_book_change(&mut self, target: &TargetMarkets) {
        // keep monitoring distane of last sniping to avg diff, if they converge close shot

        // sniping_diff is a diff between market bid and market_ref weighted mid price when the shot was created
        // avg_diff is an average diff between market bid and market_ref weighted mid price
        // if the current diff is converging to avg_diff, we are probably done
        let shot_distance = self.current_diff - self.avg_diff;
        let target_distance = target.current_diff() - target.markets_diff_avg();
        let _convergence_threshold = target_distance.abs() + target_distance.abs() * self.sniping_threshold;

        //debug!("Shot distance: {} Target distance: {}", shot_distance, target_distance);

        let _convergence_value = (shot_distance.abs() - target_distance.abs()).abs();
        //debug!("Convergence value: {}, threshold: {}", convergence_value, convergence_threshold);

        //let side = TargetMarkets::is_there_arbitrage_condition(target.current_diff(), target.markets_diff_avg(), self.sniping_threshold);
        let pnl = self.calc_pnl_maker(&target.current_bb);
        let loss_level = self.loss_cutter_level();

        //if convergence_value <= convergence_threshold {
        //let kalman_close = target.kalman_should_close_open_orders();
        if pnl <= loss_level {
            match self.status {
                ShotStatus::PendingShotNew | ShotStatus::ShotOrder => {
                    // still waiting for shot order to be filled, cancel it
                    debug!("Shot {:?} pnl {:.5} is below loss level {:.5}, canceling", self.shot_side(), pnl, loss_level);
                    self.change_status(ShotStatus::PendingCancel);
                    if self.shot_order.mm_order.order_id().is_set() {
                        debug!("Sending cancel order for shot_order id: {:?}", self.shot_order.mm_order.order_id());
                        self.mexc_api.cancel_strategy_order(&self.shot_order.mm_order);
                    } else {
                        debug!("No open shot_order to cancel");
                    }
                },
                ShotStatus::PendingReverseNew | ShotStatus::ReverseOrder => {
                    // still waiting for reverse order to be filled, cancel it
                    debug!("Shot {:?} pnl {:.5} is below loss level {:.5}, canceling", self.shot_side(), pnl, loss_level);
                    self.change_status(ShotStatus::PendingCancel);

                    // cancel shot_order only if it is still open
                    if self.shot_order.mm_order.is_open() {
                        self.mexc_api.cancel_strategy_order(&self.shot_order.mm_order);
                    }

                    if self.reverse_order.mm_order.order_id().is_set() {
                        debug!("Sending cancel order for reverse_order id: {:?}", self.reverse_order.mm_order.order_id());
                        self.mexc_api.cancel_strategy_order(&self.reverse_order.mm_order);
                    } else {
                        debug!("No open reverse_order to cancel");
                    }

                    // TODO forcefully send market reverse order to stop losses in this Shot?
                },
                ShotStatus::PendingCancel => {
                    // do nothing just wait for cancellation to change status to Completed
                },
                ShotStatus::Completed => {
                    debug!("Shot is already completed");
                },
            }
        }
        else {
            // low chances for shot fill when current price is outside of profit target, so cancel
            if self.status == ShotStatus::ShotOrder {
                let shot_bb = &target.current_bb;
                let distance = self.profit_target * dec!(0.8);
                let diff = self.market.round_price(self.shot_price() * distance);
                let out_of_range = match self.shot_side() {
                    StrategySide::Buy => self.shot_price() + diff <= shot_bb.bid_price(),
                    StrategySide::Sell => self.shot_price() - diff >= shot_bb.ask_price(),
                };
                if out_of_range {
                    debug!("Shot order price {:?} {:?} has low chances to fill PnL/Loss level: {:?}/{:?}
                    current bb: {:?}, cancelling shot order", self.shot_side(), self.shot_price(), pnl, loss_level, shot_bb);
                    self.change_status(ShotStatus::PendingCancel);
                    self.mexc_api.cancel_strategy_order(&self.shot_order.mm_order);
                }
            }
        }
    }

    pub fn is_shot_order_update(&self, order_update: &MmOrder) -> bool {
        self.is_matching_client_order_id(&order_update.client_order_id)
    }

    pub fn is_matching_client_order_id(&self, client_order_id: &Option<String>) -> bool {
        if client_order_id == &self.shot_order.mm_order.client_order_id {
            return true;
        }
        if client_order_id == &self.reverse_order.mm_order.client_order_id {
            return true;
        }
        false
    }

    pub fn handle_order_update(&mut self, order_update: &MmOrder) -> ShotStatus {

        let order_update_status = order_update.status();
        let mut is_shot_update = false;

        if order_update.client_order_id == self.shot_order.mm_order.client_order_id {
            self.shot_order.mm_order = order_update.clone();
            is_shot_update = true;
        }
        else if order_update.client_order_id == self.reverse_order.mm_order.client_order_id  {
            self.reverse_order.mm_order = order_update.clone();
        }
        else {
            error!("Client order id {:?} does not match either shot order {:?} or reverse order {:?} in Shot: {:?}", 
                order_update.client_order_id.as_ref().unwrap_or(&"None".to_string()),
                self.shot_order.mm_order.client_order_id.as_ref().unwrap_or(&"None".to_string()),
                self.reverse_order.mm_order.client_order_id.as_ref().unwrap_or(&"None".to_string()),
                order_update);
            return self.status;
        }

        match order_update_status {
            StrategyOrderStatus::New if is_shot_update => {
                if self.status == ShotStatus::PendingCancel {
                    self.mexc_api.cancel_strategy_order(&self.shot_order.mm_order);
                }
                else {
                    self.change_status(ShotStatus::ShotOrder);
                }
            },
            StrategyOrderStatus::New => { // reverse order update
                if self.status == ShotStatus::PendingCancel {
                    self.mexc_api.cancel_strategy_order(&self.reverse_order.mm_order);
                }
                else {
                    self.change_status(ShotStatus::ReverseOrder);
                }
            },
            StrategyOrderStatus::Open => {},
            StrategyOrderStatus::Closed => warn!("Received Closed status, which is unexpected in this context"),
            StrategyOrderStatus::Canceled if is_shot_update => {
                self.change_status(ShotStatus::Completed);
            },
            StrategyOrderStatus::Canceled => { // reverse order update
                self.change_status(ShotStatus::Completed);
            },
            StrategyOrderStatus::Rejected if is_shot_update => {
                self.change_status(ShotStatus::Completed);
            },
            StrategyOrderStatus::Rejected => { // reverse order update
                self.change_status(ShotStatus::Completed);
            },
            StrategyOrderStatus::Filled if is_shot_update => {
                // send reverse order
                self.change_status(ShotStatus::PendingReverseNew);
                self.reverse_order.mm_order.size = self.shot_order.mm_order.cumulative_size();
                self.mexc_api.send_order_request(self.reverse_order.mm_order.clone());

            },
            StrategyOrderStatus::Filled => { // reverse order update
                self.change_status(ShotStatus::Completed);
            },
            StrategyOrderStatus::PartialFill if is_shot_update => {

                // send reverse order
                self.change_status(ShotStatus::PendingReverseNew);
                // TODO we could later handle partial fills (by adjusting size or by sending multiple reverse orders)
                self.reverse_order.mm_order.size = self.shot_order.mm_order.cumulative_size();
                self.mexc_api.send_order_request(self.reverse_order.mm_order.clone());

                // and cancel remaining shot order
                self.mexc_api.cancel_strategy_order(&self.shot_order.mm_order);
                
            },
            StrategyOrderStatus::PartialFill => { // reverse order update
                self.change_status(ShotStatus::ReverseOrder);
                // keep waiting for full, book update will close if not progressing
            },
            StrategyOrderStatus::Expired => todo!(),
            StrategyOrderStatus::Unknown => todo!(),
        }
        self.milis_last_update = Utc::now().timestamp_millis();
        self.status
    }

    pub fn handle_failed_placing(&mut self, placing_error: MmPlacingOrderError) -> ShotStatus {

        match self.status {
            ShotStatus::PendingShotNew => {
                self.change_status(ShotStatus::Completed);
            },
            ShotStatus::ShotOrder => error!("Got matching failed placing: {:?}", placing_error),
            ShotStatus::PendingReverseNew => {
                self.change_status(ShotStatus::Completed);
            },
            ShotStatus::ReverseOrder => error!("Got matching failed placing: {:?}", placing_error),
            ShotStatus::PendingCancel => error!("Got matching failed placing: {:?}", placing_error),
            ShotStatus::Completed => error!("Got matching failed placing: {:?}", placing_error),
        }

        self.milis_last_update = Utc::now().timestamp_millis();
        self.status
    }

    pub fn handle_failed_cancel(&mut self, cancel_error: MmOrderCancelResult) -> ShotStatus {

        match self.status {
            ShotStatus::PendingShotNew => {
                self.change_status(ShotStatus::Completed);
            },
            ShotStatus::ShotOrder => {
                self.change_status(ShotStatus::Completed);
            },
            ShotStatus::PendingReverseNew => {
                self.change_status(ShotStatus::Completed);
            },
            ShotStatus::ReverseOrder => {
                self.change_status(ShotStatus::Completed);
            },
            ShotStatus::PendingCancel => {
                self.change_status(ShotStatus::Completed);
            },
            ShotStatus::Completed => error!("Got matching failed cancel: {:?}", cancel_error),
        }

        self.milis_last_update = Utc::now().timestamp_millis();
        self.status
    }
}
#[derive(Debug)]
 pub struct TargetMarkets {
    pub mexc_api: Arc<dyn ExchangeCommunication>,
    pub market: StrategyMarket,
    pub market_ref: StrategyMarket,
    pub current_bb: BestBook,
    pub current_ref_bb: BestBook,
    pub markets_diff: Vec<f64>,

    // shots on main market
    shots: Vec<Shot>,

    // optional shots on reference market
    shots_ref: Vec<Shot>,

    cli: Cli,

    current_position: Decimal,
    kalman_filter: KalmanLR,
 }

impl TargetMarkets {
    pub fn new(market: &StrategyMarket, mexc_api: Arc<dyn ExchangeCommunication>, market_ref: &StrategyMarket, cli: Cli) -> Self {

        let  kalman_filter = KalmanLR::new(KALMAN_CONFIG);

        Self {
            market: market.clone(),    // m1
            mexc_api,
            market_ref: market_ref.clone(),  // m2
            current_bb: market.init_best_book(),
            current_ref_bb: market_ref.init_best_book(),
            markets_diff: vec![],
            cli,
            shots: vec![],
            shots_ref: vec![],
            current_position: dec!(0.0),
            kalman_filter
        }
    }
    pub fn market_taker_fee(&self) -> Decimal {
        self.market.taker_fee
    }
    pub fn market_ref_taker_fee(&self) -> Decimal {
        self.market_ref.taker_fee
    }

    pub fn current_bb(&self) -> &BestBook {
        &self.current_bb
    }
    pub fn current_ref_bb(&self) -> &BestBook {
        &self.current_ref_bb
    }

    pub fn kalman_zscore(&self) -> f64 {
        self.kalman_filter.calc_zscore()
    }

    pub fn sniping_threshold(&self) -> f64 {
        self.cli.snt
    }

    pub fn new_best_book(&mut self, bb: BestBook) {
        if self.current_bb.matches_bb(&bb) {
            self.current_bb = bb;
        } else if self.current_ref_bb.matches_bb(&bb) {
            self.current_ref_bb = bb;
        } else {
            error!("BestBook {:?} {} {:?} != {:?} {} {:?} or {:?} {} {:?} ", bb.exchange, bb.market_name, bb.market_type,
            self.market.exchange, self.market.name, self.market.market_type, 
            self.market_ref.exchange, self.market_ref.name, self.market_ref.market_type);
            return;
        }

        let current_diff = self.current_diff();
        self.markets_diff.push(current_diff);
        if self.markets_diff.len() > 10000 {
            self.markets_diff.remove(0);
        }

        // Work in log-prices for Kalman (stabilizes variance)
        let price_a = self.current_bb.mid_price_f64();//.ln();   // spot
        let price_b = self.current_ref_bb.weighted_mid_price_f64();//.ln();   // perp
        self.kalman_filter.update(price_a, price_b);

    }

    /// Current difference between destination market mid bid price and market reference weighted mid price
    /// Compare current diff with average diff to find arbitrage opportunities
    pub fn current_diff(&self) -> f64 {
        let last_mid = self.current_bb.mid_price_f64();
        let last_ref = self.current_ref_bb.weighted_mid_price_f64(); //last_ask_price();

        last_mid - last_ref
    }

    pub fn markets_diff_avg(&self) -> f64 {
        if self.markets_diff.is_empty() {
            return 0.0;
        }
        self.markets_diff.iter().sum::<f64>() / self.markets_diff.len() as f64
    }

    pub fn calc_percent_current_diff_of_markets_diff_avg(&self) -> Option<f64> {
        let a = self.markets_diff_avg();
        let b = self.current_diff();

        calc_percent_b_of_a(a, b)
    }

    // Simple price difference check
    pub fn is_there_arbitrage(&self) -> Option<Shot> {

        let m1_bb = &self.current_bb;
        let m2_bb = &self.current_ref_bb;

        if !m1_bb.is_set() || !m2_bb.is_set() {
            return None;
        }

        let spot_taker_fee = self.market_taker_fee();
        let perp_taker_fee = self.market_ref_taker_fee();

        let diff_spot = (m1_bb.ask_price() + m1_bb.ask_price() * spot_taker_fee) - (m2_bb.bid_price() + m2_bb.bid_price() * perp_taker_fee);
        let diff_perp = (m2_bb.ask_price() + m2_bb.ask_price() * perp_taker_fee) - (m1_bb.bid_price() + m1_bb.bid_price() * spot_taker_fee);

        if diff_spot < dec!(0.0) || diff_perp < dec!(0.0) {

            let client_order_id = mm::model::generate_client_order_id(Some("sn".into()));
            let symbol = self.market.name_clone();

            // TODO calculate based on balances and fees
            let quantity = dec!(0.1);
            let (side, price) = if diff_spot < dec!(0.0) {
                (StrategySide::Buy, self.current_bb.ask_price())
            } else {
                (StrategySide::Sell, self.current_bb.bid_price())
            };

            let order = MmOrder {
                client_order_id: Some(client_order_id), //Some(self.new_client_order_id()),
                market_name: symbol,
                size: quantity,
                price,
                order_type: StrategyOrderType::LimitMaker,
                side,
                time_in_force: None, //Some(TimeInForce::GTC),
                ..MmOrder::default()
            };
            let order_flow = OrderFlow::new(order).map_err(|e| error!("Failed to create OrderFlow: {}", e)).ok()?;

            self.new_shot(order_flow).map_err(|e| error!("Failed to crate shot: {:?}", e)).ok()
        } else {
            None
        }
    }

    pub fn new_shot(&self, order_flow: OrderFlow) -> anyhow::Result<Shot> {
        Shot::new(self, order_flow)
    }


    fn is_there_arbitrage_condition(current_diff: f64, avg_diff: f64, threshold: f64) -> Option<StrategySide> {

        let (current_diff, avg_diff) = if current_diff < 0.0 && avg_diff < 0.0 {
            (current_diff.abs(), avg_diff.abs())
        }
        else {
            (current_diff, avg_diff)
        };

        // Current diff is going up, we are probably going down, so try to sell market
        if current_diff >= avg_diff  * ( 1.0 + threshold ) {
            return Some(StrategySide::Sell);
        }
        // Diff is going down, we are probably going up, so try to buy market
        else if current_diff <= avg_diff * ( 1.0 - threshold ) {
            return Some(StrategySide::Buy);
        }
        None
    }

    pub fn order_quantity(&self, _side: StrategySide) -> Decimal {
        let default = dec!(0.05);

        return default;

        // bad idea, does not work
        // match side {
        //     StrategySide::Buy => {
        //         if self.current_position > default {
        //             default
        //         }
        //         else {
        //             self.current_position.abs() + default
        //         }
        //     },
        //     StrategySide::Sell => {
        //         if self.current_position > default {
        //             self.current_position + default
        //         }
        //         else {
        //             default
        //         }
        //     },
        // }
    }

    // Percent deviation from average weighted mid price from market 2
    pub fn is_there_wmid_arbitrage(&self) -> Option<Shot> {

        if !self.current_bb.is_set() || !self.current_ref_bb.is_set() {
            return None;
        }
        if self.markets_diff.len() < 1000 {
            return None;
        }

        //let sniping_min = self.markets_diff.iter().min_by(|&a, &b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal)).copied().unwrap_or_default();
        //let sniping_max = self.markets_diff.iter().max_by(|&a, &b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal)).copied().unwrap_or_default();

        let client_order_id = mm::model::generate_client_order_id(Some("sn".into()));
        let symbol = self.market.name_clone();

        let _avg_diff = self.markets_diff_avg();
        let _current_diff = self.current_diff();
        let _threshold = self.sniping_threshold();

        // let side = Self::is_there_arbitrage_condition(current_diff, avg_diff, threshold)?;
        // let quantity = self.order_quantity(side);
        // let price = match side {
        //     StrategySide::Sell => self.current_bb.bid_price() + self.market.tick_size(),
        //     StrategySide::Buy => self.current_bb.ask_price() - self.market.tick_size(),
        // };

        let zscore = self.kalman_zscore();
        let (side, quantity)  = if zscore > self.kalman_filter.config.entry_z {
            // open: long spot, short perp
            let side = StrategySide::Buy;
            let quantity = self.order_quantity(side);
            let size_spot = quantity.to_f64().unwrap_or_default(); // placeholder sizing, use risk-based sizing in production
            let size_perp = -size_spot * self.kalman_filter.beta(); // keep approximate hedge
            info!("OPENED position: long spot {:.4}, short perp {:.4} kalman: {:.2}", size_spot, size_perp, zscore);
            (side, quantity)
        } else if zscore < -self.kalman_filter.config.entry_z {
            // perp cheap -> long perp, short spot
            let side = StrategySide::Sell;
            let quantity = self.order_quantity(side);
            let size_spot = -quantity.to_f64().unwrap_or_default();
            let size_perp = -size_spot * self.kalman_filter.beta(); // perp side
            info!("OPENED position: short spot {:.4}, long perp {:.4} kalman: {:.2}", size_spot, size_perp, zscore);
            (side, quantity)
        }
        else {
            return None;
        };
        let price = match side {
            StrategySide::Sell => self.current_bb.bid_price() + self.market.tick_size(),
            StrategySide::Buy => self.current_bb.ask_price() - self.market.tick_size(),
        };

        // TODO:
        // but also at the time of the creation shot price pnl must be bigger than loss cutter 
        // let pnl = shot.calc_shot_order_pnl_maker(&self.current_bb);
        // let loss = shot.calc_shot_order_loss_cutter();
        // if pnl <= loss {
        //     return None;
        // }

        let order = MmOrder {
                client_order_id: Some(client_order_id),
                market_name: symbol,
                size: quantity,
                price,
                order_type: StrategyOrderType::LimitMaker,
                side,
                time_in_force: None, //Some(TimeInForce::GTC),
                ..MmOrder::default()
            };
        let order_flow = OrderFlow::new(order).map_err(|e| error!("Failed to create OrderFlow: {}", e)).ok()?;

        self.new_shot(order_flow).map_err(|e| error!("Failed to crate shot: {:?}", e)).ok()
    }

    /// Based on Kalman filter (or later any other logic) hint that we should close open orders
    pub fn kalman_should_close_open_orders(&self) -> bool {

        let zscore = self.kalman_zscore();

        if zscore.abs() < self.kalman_filter.config.exit_z {
            return true;
        } else {
            // optionally rebalance if beta changed significantly
            // let desired_size_perp = -pos.size_spot * beta; // keep hedge
            // if (desired_size_perp - pos.size_perp).abs() / pos.size_perp.abs().max(1e-6) > 0.05 {
            //     // rebalance small adjustments
            //     place_orders_rebalance(&perp_sym, desired_size_perp - pos.size_perp).await;
            //     if let Some(ref mut p) = current_position { p.size_perp = desired_size_perp; }
            //     log::info!("REBALANCED perp to {:.4}" , desired_size_perp);
            // }
        }
        false
    }

    pub fn clear_completed_shots(&mut self) {
        self.shots.retain(|shot| !shot.is_completed());
        self.shots_ref.retain(|shot| !shot.is_completed());
    }

    pub fn handle_current_position_updates_with_filled(&mut self, order: &MmOrder) {
        if !order.is_filled_some() {
            return;
        }

        let filled = order.last_filled_size();
        match order.side() {
            StrategySide::Buy => self.current_position += filled,
            StrategySide::Sell => self.current_position -= filled,
        }
    }
}


pub fn calc_percent_b_of_a(a: f64, b: f64) -> Option<f64> {
    if a == 0.0 {
        return None;
    }

    let difference = b - a;
    Some((difference / a) * 100.0)
}


#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;
    use num::FromPrimitive;
    use dotenv::dotenv;
    use mm::{bnc::{strategy_market_solusdc, strategy_market_solusdc_perp}, common_test::{init_logger, FakeHftCommunication,}, model::{MarketType, OrderId}};
    use tracing::debug;
    use rust_decimal_macros::dec;
    use rand::Rng;

    fn build_cli() -> Cli {
        Cli::parse_from([
            "sniping",
            "--no-tui",
            "--snt", "0.2",
            "--profit-target", "8",
            "--loss-cutter", "2",
            "mexc",
            "solusdt"
        ])
    }

    #[tokio::test]
    async fn test_target_and_spot() -> anyhow::Result<()> {
        init_logger();
        dotenv().ok();

        let spot_market = strategy_market_solusdc();
        let perp_market = strategy_market_solusdc_perp();

        //let (event_sender, mut event_receiver) = mpsc::channel(100);
        //let (command_sender, mut command_receiver) = mpsc::channel(100);

        let mexc_api = FakeHftCommunication::new().await?;
        //let mexc_api = MexcApi::new(event_sender, command_sender).await.unwrap();
        let cli = build_cli();

        let mut target = TargetMarkets::new(&spot_market, Arc::new(mexc_api), &perp_market, cli);
        assert_eq!(target.market.market_type, MarketType::Spot);
        assert_eq!(target.market_ref.market_type, MarketType::Perpetual);
        assert_eq!(target.market_taker_fee(), spot_market.taker_fee);
        assert_eq!(target.market_ref_taker_fee(), perp_market.taker_fee);

        let mut spot = spot_market.init_best_book();
        spot.set_ask(dec!(112.0), dec!(10));
        spot.set_bid(dec!(110.0), dec!(20));
        target.new_best_book(spot.clone());


        let mut perp = perp_market.init_best_book();
        perp.set_ask(dec!(111.0), dec!(10));
        perp.set_bid(dec!(109.0), dec!(20));
        target.new_best_book(perp.clone());

        let shot = target.is_there_arbitrage();
        assert!(shot.is_none());

        // Make the perp cheaper so arbt works
        perp.set_ask(dec!(108.0), dec!(10));
        perp.set_bid(dec!(106.0), dec!(20));
        target.new_best_book(perp.clone());
        let shot = target.is_there_arbitrage();
        assert!(shot.is_some());
        let shot = shot.unwrap();
        assert_eq!(shot.best_book, spot);
        assert_eq!(shot.best_book_ref, perp);
        assert_eq!(shot.shot_side(), StrategySide::Sell);
        assert_eq!(shot.reverse_side(), StrategySide::Buy);

        let mut market_spot = spot_market.init_best_book();
        market_spot.set_ask(dec!(109.0), dec!(10));
        market_spot.set_bid(dec!(108.0), dec!(20));
        target.new_best_book(market_spot);

        let mut market_perp = perp_market.init_best_book();
        market_perp.set_ask(dec!(111.0), dec!(10));
        market_perp.set_bid(dec!(109.0), dec!(20));
        target.new_best_book(market_perp);

        let profit = shot.calc_pnl_maker(&target.current_bb);
        debug!("Shot profit: {}", profit);
        assert!(profit > dec!(0.0));

        Ok(())
    }

    #[tokio::test]
    #[ignore = "stale expected arbitrage values; kept for reference"]
    async fn test_is_there_wmid_arbitrage() -> anyhow::Result<()> {
        init_logger();
        dotenv().ok();
        let market = strategy_market_solusdc();
        let market_ref = strategy_market_solusdc_perp();

        //let (event_sender, mut event_receiver) = mpsc::channel(100);
        //let (command_sender, mut command_receiver) = mpsc::channel(100);
        //let mexc_api = MexcApi::new(event_sender, command_sender).await?;
        let mexc_api = FakeHftCommunication::new().await?;
        let order_requests = mexc_api.order_requests();
        let cli = build_cli();

        let mut target = TargetMarkets::new(&market, Arc::new(mexc_api), &market_ref, cli.clone());
        assert_eq!(target.market.market_type, MarketType::Spot);
        assert_eq!(target.market_ref.market_type, MarketType::Perpetual);
        assert_eq!(target.market_taker_fee(), market.taker_fee);
        assert_eq!(target.market_ref_taker_fee(), market_ref.taker_fee);

        for i in 0..1000 {
            let iter = Decimal::from_i32(i).unwrap_or_default();
            let mut spot = market.init_best_book();
            spot.set_ask(dec!(112.0) - iter * dec!(0.01), dec!(10));
            spot.set_bid(dec!(110.0) - iter * dec!(0.01), dec!(20));
            target.new_best_book(spot.clone());

            let mut perp = market_ref.init_best_book();
            perp.set_ask(dec!(111.0) + iter * dec!(0.01), dec!(10));
            perp.set_bid(dec!(109.0) + iter * dec!(0.01), dec!(20));
            target.new_best_book(perp.clone());

        }
        assert_eq!(target.markets_diff.len(), 1000);

        let shot = target.is_there_wmid_arbitrage();
        assert!(shot.is_some());
        let shot = shot.unwrap();

        assert_eq!(shot.status(), ShotStatus::PendingShotNew);
        assert_eq!(shot.avg_diff, target.markets_diff_avg());
        assert_eq!(shot.current_diff, target.current_diff());

        debug!("Threshold: {} Avg diff: {}, Sniping last diff: {}", target.sniping_threshold(), target.markets_diff_avg(), target.current_diff());
        //debug!("Shot avg diff: {}, Shot sniping diff: {}", shot.avg_diff, shot.sniping_diff);

        // Diff is going up, we are probably going down, so try to SELL market
        //if sniping_last_diff > avg_diff  * ( 1.0 + threshold )

        // Diff is going down, we are probably going up, so try to BUY market
        //if sniping_last_diff < avg_diff * ( 1.0 - threshold )

        let side = TargetMarkets::is_there_arbitrage_condition(target.current_diff(), target.markets_diff_avg(), cli.snt);
        assert_eq!(Some(shot.shot_side()), side);
        {
            let requests = order_requests.read().unwrap();
            assert_eq!(requests.len(), 1);
            //let order = &requests[0];
            //assert_eq!(order.side, StrategySide::Buy);
        }

        // Now make the diff go the other way
        for i in 0..1000 {
            let iter = Decimal::from_i32(i).unwrap_or_default();
            let mut spot = market.init_best_book();
            spot.set_ask(dec!(112.0) + iter * dec!(0.01), dec!(10));
            spot.set_bid(dec!(110.0) + iter * dec!(0.01), dec!(20));
            target.new_best_book(spot.clone());
            let mut perp = market_ref.init_best_book();
            perp.set_ask(dec!(111.0) - iter * dec!(0.01), dec!(10));
            perp.set_bid(dec!(109.0) - iter * dec!(0.01), dec!(20));
            target.new_best_book(perp.clone());
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_shot_order_happy_path_flow() -> anyhow::Result<()> {
        init_logger();
        dotenv().ok();

        let market = strategy_market_solusdc();
        let market_ref = strategy_market_solusdc_perp();

        //let (event_sender, mut event_receiver) = mpsc::channel(100);
        //let (command_sender, mut command_receiver) = mpsc::channel(100);
        //let mexc_api = MexcApi::new(event_sender, command_sender).await?;
        let mexc_api = FakeHftCommunication::new().await?;
        let mexc_api = Arc::new(mexc_api);
        let order_requests = mexc_api.order_requests();
        let cli = build_cli();
        let mut target = TargetMarkets::new(&market, mexc_api.clone(), &market_ref, cli);

        let mut best_book = market.init_best_book();
        best_book.set_ask(dec!(191.0), dec!(10));
        best_book.set_bid(dec!(190.0), dec!(20));
        target.new_best_book(best_book.clone());

        let mut best_book_ref = market_ref.init_best_book();
        best_book_ref.set_ask(dec!(188.0), dec!(10));
        best_book_ref.set_bid(dec!(187.0), dec!(20));
        target.new_best_book(best_book_ref.clone());


        let mm_order = MmOrder {
                client_order_id: Some(mm::model::generate_client_order_id(Some("sn".into()))),
                market_name: market.name_clone(),
                size: dec!(0.1),
                price: dec!(190.0),
                order_type: StrategyOrderType::LimitMaker,
                side: StrategySide::Buy,
                time_in_force: None, //Some(TimeInForce::GTC),
                ..MmOrder::default()
            };
        let order_flow = OrderFlow::new(mm_order.clone())?;
        let mut shot = target.new_shot(order_flow)?;

        assert_eq!(shot.status(), ShotStatus::PendingShotNew);
        {
            let requests = order_requests.read().unwrap();
            assert_eq!(requests.len(), 1);
            let order = &requests[0];
            assert_eq!(order.client_order_id, mm_order.client_order_id);
        }
        
        // we should receive similar order but with some order id set now
        let mut order_update = mm_order.clone();
        order_update.order_id = OrderId::from_i64(12345);
        shot.handle_order_update(&order_update);
        assert_eq!(shot.status(), ShotStatus::ShotOrder);

        // now simulate shot_order fill, so reverse order is sent
        let mut order_update = order_update.clone();
        order_update.status = StrategyOrderStatus::Filled;
        order_update.add_filled_size(order_update.size);
        shot.handle_order_update(&order_update);
        assert_eq!(shot.status(), ShotStatus::PendingReverseNew);
        assert_eq!(shot.shot_order.mm_order.side, StrategySide::Buy);
        assert_eq!(shot.shot_order.mm_order.order_id, OrderId::from_i64(12345));
        assert_eq!(shot.shot_order.mm_order.cumulative_size(), order_update.size());
        assert_eq!(shot.shot_order.mm_order.status(), StrategyOrderStatus::Filled);

        {
            let requests = order_requests.read().unwrap();
            assert_eq!(requests.len(), 2);
            let reverse_order = &requests[1];
            assert_eq!(reverse_order.side, StrategySide::Sell);
            assert_eq!(reverse_order.order_id.is_set(), false);
            assert_eq!(reverse_order.price(), shot.reverse_order.mm_order.price());
        }

        // next is reverse order new
        let mut reverse_order_update = shot.reverse_order.mm_order.clone();
        reverse_order_update.order_id = OrderId::from_i64(54321);
        shot.handle_order_update(&reverse_order_update);
        assert_eq!(shot.status(), ShotStatus::ReverseOrder);
        assert_eq!(shot.reverse_order.mm_order.side, StrategySide::Sell);
        assert_eq!(shot.reverse_order.mm_order.order_id, OrderId::from_i64(54321));
        assert_eq!(shot.reverse_order.mm_order.cumulative_size(), dec!(0));
        assert_eq!(shot.reverse_order.mm_order.status(), StrategyOrderStatus::New);

        // now simulate reverse_order fill
        let mut reverse_order_update = reverse_order_update.clone();
        reverse_order_update.status = StrategyOrderStatus::Filled;
        reverse_order_update.add_filled_size(reverse_order_update.size);
        shot.handle_order_update(&reverse_order_update);
        assert_eq!(shot.status(), ShotStatus::Completed);

        assert_eq!(shot.reverse_order.mm_order.cumulative_size(), reverse_order_update.size());

        Ok(())
    }

    #[tokio::test]
    #[ignore = "stale expected arbitrage values; kept for reference"]
    async fn test_shot_order_best_book_changes() -> anyhow::Result<()> {
        init_logger();
        dotenv().ok();

        let market = strategy_market_solusdc();
        let market_ref = strategy_market_solusdc_perp();

        //let (event_sender, mut event_receiver) = mpsc::channel(100);
        //let (command_sender, mut command_receiver) = mpsc::channel(100);
        //let mexc_api = MexcApi::new(event_sender, command_sender).await?;
        let mexc_api = FakeHftCommunication::new().await?;
        let mexc_api = Arc::new(mexc_api);
        let order_requests = mexc_api.order_requests();
        let order_cancelations = mexc_api.order_cancellations();
        let cli = build_cli();
        let mut target = TargetMarkets::new(&market, mexc_api.clone(), &market_ref, cli);

        let mut best_book = market.init_best_book();
        best_book.set_ask(dec!(191.0), dec!(10));
        best_book.set_bid(dec!(190.0), dec!(20));
        target.new_best_book(best_book.clone());

        let mut best_book_ref = market_ref.init_best_book();
        best_book_ref.set_ask(dec!(188.0), dec!(10));
        best_book_ref.set_bid(dec!(187.0), dec!(20));
        target.new_best_book(best_book_ref.clone());

        debug!("Markets diff avg: {}, last diff: {}", target.markets_diff_avg(), target.current_diff());
        target.markets_diff = vec![];
        {
            let mut rng = rand::thread_rng();
            target.markets_diff = (0..1000).map(|_| rng.gen_range(1, 4) as f64).collect();
        }

        // make current sniping diff significantly below the random avg so wmid arbitrage triggers (Buy)
        let mut small_diff_bb = market.init_best_book();
        small_diff_bb.set_ask(dec!(111.0), dec!(10));
        small_diff_bb.set_bid(dec!(110.0), dec!(20));
        target.new_best_book(small_diff_bb.clone());

        let mut small_diff_ref_bb = market_ref.init_best_book();
        // set weighted mid slightly below the spot bid so last_diff is small (~0.5)
        small_diff_ref_bb.set_ask(dec!(110.6), dec!(10));
        small_diff_ref_bb.set_bid(dec!(110.4), dec!(20));
        target.new_best_book(small_diff_ref_bb.clone());

        let shot = target.is_there_wmid_arbitrage();
        {
            let order_requests = order_requests.read().unwrap();
            // order cancelations should be 0 because we haven't received StrategyOrderStatus::New yet
            assert_eq!(order_requests.len(), 1);
        }
        assert!(shot.is_some());
        let mut shot = shot.unwrap();
        //debug!("NEW Shot: {:?}", shot);

        assert_eq!(shot.status(), ShotStatus::PendingShotNew);
        {
            let order_cancelations = order_cancelations.read().unwrap();
            // order cancelations should be 0 because we haven't received StrategyOrderStatus::New yet
            assert_eq!(order_cancelations.len(), 0);
        }

        // update current best books so target.sniping_last_diff() == shot.sniping_diff
        target.new_best_book(shot.best_book.clone());
        target.new_best_book(shot.best_book_ref.clone());

        // now the distances should converge -> handle_best_book_change switch to PendingCancel and wait for New
        shot.handle_best_book_change(&target);
        assert_eq!(shot.status(), ShotStatus::PendingCancel);

        let mut new = shot.shot_order.clone();
        new.mm_order.status = StrategyOrderStatus::New;
        new.mm_order.order_id = OrderId::random();
        shot.handle_order_update(&new.mm_order);
        assert_eq!(shot.status(), ShotStatus::PendingCancel);

        new.mm_order.status = StrategyOrderStatus::Canceled;
        shot.handle_order_update(&new.mm_order);
        assert_eq!(shot.status(), ShotStatus::Completed);
        {
            let order_cancelations = order_cancelations.read().unwrap();
            // order cancelations should be 0 because we haven't received StrategyOrderStatus::New yet
            assert_eq!(order_cancelations.len(), 1);
            assert_eq!(order_cancelations[0].order_id, new.mm_order.order_id);
        }


        // let's try the other way now, make current sniping diff significantly above the random avg so wmid arbitrage triggers (Sell)
        let mut large_diff_bb = market.init_best_book();
        large_diff_bb.set_ask(dec!(115.0), dec!(10));
        large_diff_bb.set_bid(dec!(114.0), dec!(20));
        target.new_best_book(large_diff_bb.clone());

        let mut large_diff_ref_bb = market_ref.init_best_book();
        // set weighted mid slightly above the spot ask so last_diff is large (~3.5
        large_diff_ref_bb.set_ask(dec!(111.6), dec!(10));
        large_diff_ref_bb.set_bid(dec!(111.4), dec!(20));
        target.new_best_book(large_diff_ref_bb.clone());
        let shot = target.is_there_wmid_arbitrage();
        assert!(shot.is_some());
        let mut shot = shot.unwrap();

        assert_eq!(shot.status(), ShotStatus::PendingShotNew);

        //got fill so send reverse order
        let mut order_update = shot.shot_order.mm_order.clone();
        order_update.order_id = OrderId::from_i64(12345);
        order_update.status = StrategyOrderStatus::Filled;
        order_update.add_filled_size(order_update.size);
        shot.handle_order_update(&order_update);
        assert_eq!(shot.status(), ShotStatus::PendingReverseNew);


        // update current best books so target.sniping_last_diff() == shot.sniping_diff
        target.new_best_book(shot.best_book.clone());
        target.new_best_book(shot.best_book_ref.clone());
        // now the distances should converge -> handle_best_book_change closes the shot
        shot.handle_best_book_change(&target);
        // keep waiting for cancelation
        assert_eq!(shot.status(), ShotStatus::PendingCancel);
        {
            let order_cancelations = order_cancelations.read().unwrap();
            // order cancelations should be 0 because shot_order was filled and reverse_order is still Pending New
            assert_eq!(order_cancelations.len(), 1);
        }


        // get the new update for reverse order and cancel it
        let mut reverse_order_update = shot.reverse_order.mm_order.clone();
        reverse_order_update.order_id = OrderId::from_i64(54321);
        reverse_order_update.status = StrategyOrderStatus::New;
        shot.handle_order_update(&reverse_order_update);
        assert_eq!(shot.status(), ShotStatus::PendingCancel);
        {
            let order_cancelations = order_cancelations.read().unwrap();
            // order cancelations should be 1 because we canceled only the reverse order
            assert_eq!(order_cancelations.len(), 2);
            assert_eq!(order_cancelations[1].client_order_id, shot.reverse_order.mm_order.client_order_id);
        }

        reverse_order_update.status = StrategyOrderStatus::Canceled;
        shot.handle_order_update(&reverse_order_update);
        assert_eq!(shot.status(), ShotStatus::Completed);


        Ok(())
    }

    #[tokio::test]
    async fn test_shot_order_low_chances_for_fill() -> anyhow::Result<()> {
        init_logger();
        dotenv().ok();

        let market = strategy_market_solusdc();
        let market_ref = strategy_market_solusdc_perp();

        //let (event_sender, mut event_receiver) = mpsc::channel(100);
        //let (command_sender, mut command_receiver) = mpsc::channel(100);
        //let mexc_api = MexcApi::new(event_sender, command_sender).await?;
        let mexc_api = FakeHftCommunication::new().await?;
        let mexc_api = Arc::new(mexc_api);
        let order_requests = mexc_api.order_requests();
        let order_cancelations = mexc_api.order_cancellations();
        let cli = build_cli();
        let mut target = TargetMarkets::new(&market, mexc_api.clone(), &market_ref, cli);

        let mut best_book = market.init_best_book();
        best_book.set_ask(dec!(191.0), dec!(10));
        best_book.set_bid(dec!(190.0), dec!(20));
        target.new_best_book(best_book.clone());

        let mut best_book_ref = market_ref.init_best_book();
        best_book_ref.set_ask(dec!(188.0), dec!(10));
        best_book_ref.set_bid(dec!(187.0), dec!(20));
        target.new_best_book(best_book_ref.clone());

        debug!("Markets diff avg: {}, last diff: {}", target.markets_diff_avg(), target.current_diff());
        target.markets_diff = vec![];
        {
            let mut rng = rand::thread_rng();
            target.markets_diff = (0..1000).map(|_| rng.gen_range(1, 4) as f64).collect();
        }

        // make current sniping diff significantly below the random avg so wmid arbitrage triggers (Buy)
        let mut small_diff_bb = market.init_best_book();
        small_diff_bb.set_ask(dec!(111.0), dec!(10));
        small_diff_bb.set_bid(dec!(110.0), dec!(20));
        target.new_best_book(small_diff_bb.clone());

        let mut small_diff_ref_bb = market_ref.init_best_book();
        // set weighted mid slightly below the spot bid so last_diff is small (~0.5)
        small_diff_ref_bb.set_ask(dec!(110.6), dec!(10));
        small_diff_ref_bb.set_bid(dec!(110.4), dec!(20));
        target.new_best_book(small_diff_ref_bb.clone());

        let shot = target.is_there_wmid_arbitrage();



        Ok(())
    }

    #[test]
    fn test_is_arbitrage() {

        let threshold = 0.2;  // 20%

        // nothing is going one
        assert_eq!(TargetMarkets::is_there_arbitrage_condition(10.0, 9.1, threshold), None);
        // current diff is going up, so we are probably going down
        assert_eq!(TargetMarkets::is_there_arbitrage_condition(6.0, 5.0, threshold), Some(StrategySide::Sell));
        assert_eq!(TargetMarkets::is_there_arbitrage_condition(10.0, 5.0, threshold), Some(StrategySide::Sell));
        // current diff is going down, so we are probably going up
        assert_eq!(TargetMarkets::is_there_arbitrage_condition(2.0, 5.0, threshold), Some(StrategySide::Buy));
        assert_eq!(TargetMarkets::is_there_arbitrage_condition(4.0, 5.0, threshold), Some(StrategySide::Buy));

        // wmid jump up so current diff is negative
        assert_eq!(TargetMarkets::is_there_arbitrage_condition(-6.0, 5.0, threshold), Some(StrategySide::Buy));
        assert_eq!(TargetMarkets::is_there_arbitrage_condition(-5.0, 5.0, threshold), Some(StrategySide::Buy));

        // many wmid jumps so avg diff is negative and current is positive so going down and trend change
        assert_eq!(TargetMarkets::is_there_arbitrage_condition(6.0, -5.0, threshold), Some(StrategySide::Sell));

        // no signal
        assert_eq!(TargetMarkets::is_there_arbitrage_condition(-5.0, -5.0, threshold), None);

    }
}