use chrono::{DateTime, Utc};
use domain::state::CycleMachine;
use domain::types::Side;

#[derive(Debug, Clone)]
pub struct SimPosition {
    pub side: Side,
    pub quantity_open: f64,
    pub average_entry: f64,
    pub stop_price: f64,
    pub realized_pnl: f64,
    pub cycle_risk_usd: f64,
    pub entry_equity: f64,
    pub exited_70: bool,
    pub exited_20: bool,
    pub trail_stop: Option<f64>,
    pub peak_or_trough: f64,
}

impl SimPosition {
    pub fn new(side: Side, qty: f64, price: f64, stop_price: f64, fee: f64, equity: f64) -> Self {
        let cycle_risk_usd = (price - stop_price).abs() * qty;
        Self {
            side,
            quantity_open: qty,
            average_entry: price,
            stop_price,
            realized_pnl: -fee,
            cycle_risk_usd: cycle_risk_usd.max(1e-6),
            entry_equity: equity,
            exited_70: false,
            exited_20: false,
            trail_stop: None,
            peak_or_trough: price,
        }
    }

    pub fn add_fill(&mut self, qty: f64, price: f64, fee: f64) {
        let total_cost = (self.average_entry * self.quantity_open) + (price * qty);
        self.quantity_open += qty;
        self.average_entry = total_cost / self.quantity_open.max(1e-9);
        self.realized_pnl -= fee;
        self.cycle_risk_usd += (price - self.stop_price).abs() * qty;
    }

    pub fn unrealized_pnl(&self, mark: f64) -> f64 {
        match self.side {
            Side::Long => (mark - self.average_entry) * self.quantity_open,
            Side::Short => (self.average_entry - mark) * self.quantity_open,
        }
    }

    pub fn close_qty(&mut self, qty: f64, exit_price: f64, fee_rate: f64) -> f64 {
        let close_qty = qty.min(self.quantity_open);
        let gross = match self.side {
            Side::Long => (exit_price - self.average_entry) * close_qty,
            Side::Short => (self.average_entry - exit_price) * close_qty,
        };
        let fee = close_qty * exit_price * fee_rate;
        self.realized_pnl += gross - fee;
        self.quantity_open -= close_qty;
        close_qty
    }

    pub fn apply_funding(&mut self, funding_rate: f64, mark_price: f64) -> f64 {
        if self.quantity_open <= 0.0 || !funding_rate.is_finite() {
            return 0.0;
        }
        let notional = self.quantity_open * mark_price.max(0.0);
        let cash = match self.side {
            Side::Long => -notional * funding_rate,
            Side::Short => notional * funding_rate,
        };
        self.realized_pnl += cash;
        cash
    }
}

pub struct CycleClose {
    pub timestamp: DateTime<Utc>,
    pub realized_r: f64,
    pub pnl_pct: f64,
    pub reason: String,
    pub side: Side,
}

pub fn finalize_cycle(
    pos: &SimPosition,
    ts: DateTime<Utc>,
    reason: &str,
    cycle: &mut CycleMachine,
    equity: &mut f64,
) -> CycleClose {
    *equity += pos.realized_pnl;
    let pnl_pct = pos.realized_pnl / pos.entry_equity.max(1.0);
    let realized_r = pos.realized_pnl / pos.cycle_risk_usd.max(1e-9);
    cycle.close_cycle();
    CycleClose {
        timestamp: ts,
        realized_r,
        pnl_pct,
        reason: reason.to_string(),
        side: pos.side,
    }
}
