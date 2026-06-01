// mm_pnl_module.rs
// A small Rust module that implements professional PnL accounting for a market maker.
// It computes and tracks the following components:
//  - Spread PnL (edge captured vs mid at fills)
//  - Inventory (Unrealized) PnL (spot marked to mid)
//  - Hedge PnL (realized/unrealized on hedge instruments like perps)
//  - Fees & Rebates PnL
//  - Funding / Carry PnL
//
// The module provides a simple PositionBook ledger and API functions to process fills,
// apply funding, mark-to-market, and extract a breakdown of PnL components.
// No external crates required.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Instrument {
    Spot,
    Perp,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Side {
    Buy,
    Sell,
}

#[derive(Debug, Clone)]
pub struct Fill {
    pub instr: Instrument,
    pub side: Side,
    pub qty: f64,             // positive quantity
    pub price: f64,           // fill price
    pub fee: f64,             // fee paid (positive means cash out)
    pub is_maker: bool,       // whether the fill was on the maker side (edge captured)
    pub mid_at_fill: f64,     // mid price at the moment of fill (for spread attribution)
}

#[derive(Debug)]
pub struct PositionBook {
    // Spot
    pub spot_qty: f64,
    pub spot_avg_cost: f64,

    // Perp (or hedge instrument)
    pub perp_qty: f64,
    pub perp_avg_cost: f64,

    // Cash ledger (includes realized pnl transfers)
    pub cash: f64,

    // Accumulated attribution counters
    pub spread_pnl: f64,
    pub realized_pnl: f64, // realized from closing positions (spot+perp realized)
    pub unrealized_pnl: f64, // computed at mark-to-market
    pub fee_pnl: f64, // net fees (negative if paid)
    pub funding_pnl: f64, // funding / carry costs (negative if paid)
    pub hedge_realized_pnl: f64,
}

impl PositionBook {
    pub fn new(initial_cash: f64) -> Self {
        Self {
            spot_qty: 0.0,
            spot_avg_cost: 0.0,
            perp_qty: 0.0,
            perp_avg_cost: 0.0,
            cash: initial_cash,
            spread_pnl: 0.0,
            realized_pnl: 0.0,
            unrealized_pnl: 0.0,
            fee_pnl: 0.0,
            funding_pnl: 0.0,
            hedge_realized_pnl: 0.0,
        }
    }

    /// Process a trade fill. This updates positions, cash, and spread attribution.
    /// Rules:
    /// - If instr == Spot: update spot avg-cost and realize PnL when reducing/exiting spot position.
    /// - If instr == Perp: update perp avg-cost and realize PnL when reducing/exiting perp position.
    /// - If is_maker==true and instr==Spot: attribute spread PnL as (fill_price - mid) for sells
    ///   and (mid - fill_price) for buys, times qty. This measures edge relative to mid.
    pub fn process_fill(&mut self, fill: Fill) {
        // record fee cashflow
        self.cash -= fill.fee;
        self.fee_pnl -= fill.fee; // fees are a cost

        // compute spread capture if maker and instrument is spot
        if fill.is_maker && fill.instr == Instrument::Spot {
            let mid = fill.mid_at_fill;
            let spread_edge = match fill.side {
                Side::Buy => (mid - fill.price) * fill.qty,  // buyer got better than mid
                Side::Sell => (fill.price - mid) * fill.qty, // seller got better than mid
            };
            self.spread_pnl += spread_edge;
            // spread capture is not immediately realized_cash until trades are closed; many books
            // treat spread captured as realized when both legs are executed (but here we accumulate it)
            // For simplicity, add spread_edge to cash now as part of realized edge.
            self.cash += spread_edge;
        }

        match fill.instr {
            Instrument::Spot => self.apply_spot_fill(fill),
            Instrument::Perp => self.apply_perp_fill(fill),
        }
    }

    fn apply_spot_fill(&mut self, fill: Fill) {
        // For spot avg-cost accounting we maintain average cost for the current signed position.
        // Buying increases qty (more long), selling decreases qty.
        let signed_qty = match fill.side {
            Side::Buy => fill.qty,
            Side::Sell => -fill.qty,
        };

        // cash flow from spot trade: pay when buy, receive when sell
        let cash_flow = match fill.side {
            Side::Buy => -fill.price * fill.qty,
            Side::Sell => fill.price * fill.qty,
        };
        self.cash += cash_flow;

        // now update avg cost and realized pnl when reducing/closing
        let prev_qty = self.spot_qty;
        let new_qty = prev_qty + signed_qty;

        // if we are reducing an existing position (same sign reduction), realize pnl
        if prev_qty != 0.0 && (prev_qty.signum() != new_qty.signum()) {
            // we crossed zero (flipped side). Realize pnl for the portion that closed.
            // closed_qty = amount that closed the previous position = prev_qty (signed magnitude)
            let _closed_qty = prev_qty;
            // realized on closed_qty: (exit_price - avg_cost) * closed_qty_sign
            // careful with signs: if prev_qty>0 (long) and we sold, realized = (price - avg_cost)*closed_amount
            let closed_amount = if prev_qty > 0.0 { prev_qty.min(fill.qty) } else { (-prev_qty).min(fill.qty) };
            let realized = (fill.price - self.spot_avg_cost) * closed_amount * prev_qty.signum();
            self.realized_pnl += realized;
            self.cash += realized; // realize into cash
        } else if prev_qty != 0.0 && new_qty.abs() < prev_qty.abs() {
            // partial reduce same-side: realize proportional
            let reduce_qty = prev_qty.abs() - new_qty.abs();
            let realized = (fill.price - self.spot_avg_cost) * reduce_qty * prev_qty.signum();
            self.realized_pnl += realized;
            self.cash += realized;
        }

        // update average cost if position increased or flipped
        if prev_qty == 0.0 {
            // starting a new position
            self.spot_avg_cost = fill.price;
        } else if prev_qty.signum() == new_qty.signum() {
            // increasing same-sided position: weighted avg
            if new_qty != 0.0 {
                self.spot_avg_cost = (self.spot_avg_cost * prev_qty.abs() + fill.price * fill.qty) / new_qty.abs();
            }
        } else if new_qty == 0.0 {
            // flatted
            self.spot_avg_cost = 0.0;
        } else if prev_qty.signum() != new_qty.signum() {
            // flipped side: set avg to fill.price for residual size
            self.spot_avg_cost = fill.price;
        }

        self.spot_qty = new_qty;
    }

    fn apply_perp_fill(&mut self, fill: Fill) {
        // Similar avg cost accounting for perp/hedge instrument
        let signed_qty = match fill.side {
            Side::Buy => fill.qty,
            Side::Sell => -fill.qty,
        };

        // cashflow treatment for perpetual depends on exchange: we treat fees separately and
        // represent realized PnL when position reduces. We'll record cash flow of notional here
        // for bookkeeping clarity (this is a simplification for easy offline accounting).
        let cash_flow = match fill.side {
            Side::Buy => -fill.price * fill.qty,
            Side::Sell => fill.price * fill.qty,
        };
        self.cash += cash_flow;

        let prev_qty = self.perp_qty;
        let new_qty = prev_qty + signed_qty;

        // realize pnl on reductions
        if prev_qty != 0.0 && (prev_qty.signum() != new_qty.signum()) {
            let closed_amount = if prev_qty > 0.0 { prev_qty.min(fill.qty) } else { (-prev_qty).min(fill.qty) };
            let realized = (fill.price - self.perp_avg_cost) * closed_amount * prev_qty.signum();
            self.hedge_realized_pnl += realized;
            self.realized_pnl += realized;
            self.cash += realized;
        } else if prev_qty != 0.0 && new_qty.abs() < prev_qty.abs() {
            let reduce_qty = prev_qty.abs() - new_qty.abs();
            let realized = (fill.price - self.perp_avg_cost) * reduce_qty * prev_qty.signum();
            self.hedge_realized_pnl += realized;
            self.realized_pnl += realized;
            self.cash += realized;
        }

        // update avg cost
        if prev_qty == 0.0 {
            self.perp_avg_cost = fill.price;
        } else if prev_qty.signum() == new_qty.signum() {
            if new_qty != 0.0 {
                self.perp_avg_cost = (self.perp_avg_cost * prev_qty.abs() + fill.price * fill.qty) / new_qty.abs();
            }
        } else if new_qty == 0.0 {
            self.perp_avg_cost = 0.0;
        } else if prev_qty.signum() != new_qty.signum() {
            self.perp_avg_cost = fill.price;
        }

        self.perp_qty = new_qty;
    }

    /// Apply funding charge (positive means we credit cash, negative means we pay)
    /// funding_rate is expressed as fraction per unit notional over the period (e.g., 0.0001 = 1bp)
    pub fn apply_funding(&mut self, funding_rate: f64, mark_price: f64) {
        let notional = self.perp_qty.abs() * mark_price;
        let funding = notional * funding_rate; // funding cost magnitude
        // Direction depends on perp sign & funding sign in real exchanges; here we treat funding as cost
        self.cash -= funding;
        self.funding_pnl -= funding;
    }

    /// Mark to market both instruments and compute unrealized PnL.
    /// mid_spot and mid_perp are the current fair mid prices.
    pub fn mark_to_market(&mut self, mid_spot: f64, mid_perp: f64) {
        let spot_unreal = self.spot_qty * (mid_spot - self.spot_avg_cost);
        let perp_unreal = self.perp_qty * (mid_perp - self.perp_avg_cost);
        self.unrealized_pnl = spot_unreal + perp_unreal;
    }

    /// Get total equity and a breakdown of all components
    pub fn summary(&self, mid_spot: f64, mid_perp: f64, initial_equity: f64) -> Summary {
        let unreal_spot = self.spot_qty * (mid_spot - self.spot_avg_cost);
        let unreal_perp = self.perp_qty * (mid_perp - self.perp_avg_cost);
        let unreal = unreal_spot + unreal_perp;
        let equity = self.cash + unreal; // realized pnl already flowed into cash
        let total_pnl = equity - initial_equity;
        Summary {
            equity,
            total_pnl,
            spread_pnl: self.spread_pnl,
            realized_pnl: self.realized_pnl,
            unrealized_pnl: unreal,
            fee_pnl: self.fee_pnl,
            funding_pnl: self.funding_pnl,
            hedge_realized_pnl: self.hedge_realized_pnl,
            spot_qty: self.spot_qty,
            perp_qty: self.perp_qty,
            spot_avg_cost: self.spot_avg_cost,
            perp_avg_cost: self.perp_avg_cost,
        }
    }
}

#[derive(Debug)]
pub struct Summary {
    pub equity: f64,
    pub total_pnl: f64,
    pub spread_pnl: f64,
    pub realized_pnl: f64,
    pub unrealized_pnl: f64,
    pub fee_pnl: f64,
    pub funding_pnl: f64,
    pub hedge_realized_pnl: f64,
    pub spot_qty: f64,
    pub perp_qty: f64,
    pub spot_avg_cost: f64,
    pub perp_avg_cost: f64,
}

// Example usage in a small main. Put this in a separate binary or test.
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn demonstration() {
        let mut book = PositionBook::new(0.0);
        let initial_equity = 0.0;

        // 1) Maker buys spot at 99.5 when mid=100.0 (taker hit your bid -> you bought)
        let f1 = Fill { instr: Instrument::Spot, side: Side::Buy, qty: 1.0, price: 99.5, fee: 0.04975, is_maker: true, mid_at_fill: 100.0 };
        book.process_fill(f1);

        // Hedge immediately: sell perp 1.0 at 100.0 (taker)
        let f2 = Fill { instr: Instrument::Perp, side: Side::Sell, qty: 1.0, price: 100.0, fee: 0.03, is_maker: false, mid_at_fill: 100.0 };
        book.process_fill(f2);

        // Mark MTM (both at 100.0)
        book.mark_to_market(100.0, 100.0);
        let s1 = book.summary(100.0, 100.0, initial_equity);
        println!("After open: {:?}", s1);

        // Later, we sell spot at 100.5 (maker) -> capture spread
        let f3 = Fill { instr: Instrument::Spot, side: Side::Sell, qty: 1.0, price: 100.5, fee: 0.05025, is_maker: true, mid_at_fill: 100.25 };
        book.process_fill(f3);

        // Close perp by buying at 100.2 (taker)
        let f4 = Fill { instr: Instrument::Perp, side: Side::Buy, qty: 1.0, price: 100.2, fee: 0.03006, is_maker: false, mid_at_fill: 100.2 };
        book.process_fill(f4);

        // funding cost paid while held
        book.apply_funding(0.000002, 100.0); // tiny value for test

        // final MTM
        book.mark_to_market(100.5, 100.2);
        let s2 = book.summary(100.5, 100.2, initial_equity);
        println!("Final: {:?}", s2);

        // Basic assertions (not strict numbers, just sanity checks)
        assert!(s2.spread_pnl > 0.0);
        assert!(s2.equity.is_finite());
    }
}

