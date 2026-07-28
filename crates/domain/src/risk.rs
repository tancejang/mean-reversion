use chrono::{DateTime, Datelike, Duration, Timelike, Utc};

use crate::config::RiskConfig;
use crate::types::{ExchangeFilters, FeatureSnapshot, Layer, LayerPlan, RiskLockState, Side};
use crate::{DomainError, DomainResult};

pub fn round_down(value: f64, step: f64) -> f64 {
    if step <= 0.0 {
        return value;
    }
    (value / step).floor() * step
}

pub fn round_price(value: f64, tick_size: f64) -> f64 {
    if tick_size <= 0.0 {
        return value;
    }
    (value / tick_size).round() * tick_size
}

#[derive(Debug, Clone)]
pub struct PositionSizingInput {
    pub side: Side,
    pub equity: f64,
    pub entry_price: f64,
    pub stop_price: f64,
    pub filters: ExchangeFilters,
}

pub fn size_layers(input: &PositionSizingInput, cfg: &RiskConfig) -> DomainResult<Vec<LayerPlan>> {
    let stop_distance = (input.entry_price - input.stop_price).abs();
    if stop_distance <= 0.0 {
        return Err(DomainError::Validation(
            "stop distance must be positive".to_string(),
        ));
    }
    let max_cycle_loss = input.equity * cfg.cycle_risk_pct;
    let mut total_qty = max_cycle_loss / stop_distance;
    let mut total_notional = total_qty * input.entry_price;

    let max_notional_from_leverage = input.equity * cfg.leverage_cap;
    if total_notional > max_notional_from_leverage {
        total_qty = max_notional_from_leverage / input.entry_price;
        total_notional = total_qty * input.entry_price;
    }

    if total_notional < input.filters.min_notional {
        return Err(DomainError::Validation(
            "notional below exchange minimum".to_string(),
        ));
    }

    let layers = [Layer::L1, Layer::L2, Layer::L3];
    let mut plans = Vec::with_capacity(3);
    for layer in layers {
        let qty = round_down(total_qty * layer.weight(), input.filters.step_size);
        if qty <= 0.0 {
            continue;
        }
        let notional = qty * input.entry_price;
        if notional < input.filters.min_notional {
            continue;
        }
        plans.push(LayerPlan {
            layer,
            side: input.side,
            quantity: qty,
            limit_price: round_price(input.entry_price, input.filters.tick_size),
        });
    }

    if plans.is_empty() {
        return Err(DomainError::Validation(
            "all layers filtered by exchange constraints".to_string(),
        ));
    }
    Ok(plans)
}

pub fn stop_price_from_avwap_rule(side: Side, avwap_4h: f64, atr_5m: f64) -> f64 {
    match side {
        Side::Long => avwap_4h - (2.0 * atr_5m),
        Side::Short => avwap_4h + (2.0 * atr_5m),
    }
}

pub fn unified_stop_triggered(
    side: Side,
    feature: &FeatureSnapshot,
    composite_threshold_abs: f64,
) -> bool {
    let composite_breach = match side {
        Side::Long => feature.composite_z <= -composite_threshold_abs,
        Side::Short => feature.composite_z >= composite_threshold_abs,
    };
    let avwap_breach = match side {
        Side::Long => feature.price <= feature.avwap_4h - 2.0 * feature.atr_5m,
        Side::Short => feature.price >= feature.avwap_4h + 2.0 * feature.atr_5m,
    };
    composite_breach || avwap_breach
}

pub fn tighten_stop_no_widen(side: Side, current_stop: f64, new_stop: f64) -> f64 {
    match side {
        Side::Long => current_stop.max(new_stop),
        Side::Short => current_stop.min(new_stop),
    }
}

pub struct RiskLockManager {
    pub state: RiskLockState,
    cfg: RiskConfig,
}

impl RiskLockManager {
    pub fn new(cfg: RiskConfig) -> Self {
        Self {
            state: RiskLockState::default(),
            cfg,
        }
    }

    pub fn refresh_time_windows(&mut self, now: DateTime<Utc>) {
        let day_key = day_key(now);
        if self.state.day_key != day_key {
            self.state.day_key = day_key;
            self.state.daily_loss_pct = 0.0;
            self.state.cycles_today = 0;
        }

        let week_key = week_key(now);
        if self.state.week_key != week_key {
            self.state.week_key = week_key;
            self.state.weekly_loss_pct = 0.0;
        }
    }

    pub fn can_trade(&mut self, now: DateTime<Utc>) -> bool {
        self.refresh_time_windows(now);
        if let Some(until) = self.state.pause_until {
            if now < until {
                return false;
            }
            self.state.pause_until = None;
            self.state.consecutive_losses = 0;
        }

        self.state.daily_loss_pct < self.cfg.daily_max_loss_pct
            && self.state.weekly_loss_pct < self.cfg.weekly_max_loss_pct
            && self.state.cycles_today < self.cfg.max_cycles_per_day
    }

    pub fn on_cycle_closed(&mut self, now: DateTime<Utc>, pnl_pct_of_equity: f64) {
        self.refresh_time_windows(now);
        self.state.cycles_today += 1;
        if pnl_pct_of_equity < 0.0 {
            let loss = pnl_pct_of_equity.abs();
            self.state.daily_loss_pct += loss;
            self.state.weekly_loss_pct += loss;
            self.state.consecutive_losses += 1;
            if self.state.consecutive_losses >= 3 {
                self.state.pause_until =
                    Some(now + Duration::hours(self.cfg.pause_hours_after_3_losses));
            }
        } else {
            self.state.consecutive_losses = 0;
        }
    }
}

pub fn day_key(ts: DateTime<Utc>) -> String {
    format!("{:04}-{:02}-{:02}", ts.year(), ts.month(), ts.day())
}

pub fn week_key(ts: DateTime<Utc>) -> String {
    let iso = ts.iso_week();
    format!("{}-W{:02}", iso.year(), iso.week())
}

pub fn monday_utc_start(ts: DateTime<Utc>) -> DateTime<Utc> {
    let weekday = ts.weekday().num_days_from_monday() as i64;
    let date = ts.date_naive() - chrono::Days::new(weekday as u64);
    let naive = date.and_hms_opt(0, 0, 0).expect("valid monday midnight");
    DateTime::<Utc>::from_naive_utc_and_offset(naive, Utc)
}

pub fn at_utc_midnight(ts: DateTime<Utc>) -> bool {
    ts.hour() == 0 && ts.minute() == 0 && ts.second() == 0
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;

    use super::*;

    #[test]
    fn sizing_honors_leverage_cap() {
        let input = PositionSizingInput {
            side: Side::Long,
            equity: 1000.0,
            entry_price: 100.0,
            stop_price: 98.0,
            filters: ExchangeFilters {
                tick_size: 0.1,
                step_size: 0.001,
                min_notional: 10.0,
            },
        };
        let cfg = RiskConfig {
            leverage_cap: 1.0,
            ..RiskConfig::default()
        };
        let plans = size_layers(&input, &cfg).unwrap();
        let total_qty: f64 = plans.iter().map(|p| p.quantity).sum();
        assert!(total_qty * 100.0 <= 1000.0 + 1e-9);
    }

    #[test]
    fn stop_no_widen_rule() {
        let s1 = tighten_stop_no_widen(Side::Long, 95.0, 94.0);
        assert_eq!(s1, 95.0);
        let s2 = tighten_stop_no_widen(Side::Short, 105.0, 106.0);
        assert_eq!(s2, 105.0);
    }

    #[test]
    fn pause_after_three_losses() {
        let mut mgr = RiskLockManager::new(RiskConfig::default());
        let t0 = Utc.with_ymd_and_hms(2026, 1, 5, 0, 0, 0).unwrap();
        mgr.on_cycle_closed(t0, -0.01);
        mgr.on_cycle_closed(t0, -0.01);
        mgr.on_cycle_closed(t0, -0.01);
        assert!(!mgr.can_trade(t0 + Duration::hours(1)));
        assert!(mgr.can_trade(t0 + Duration::hours(49)));
    }
}
