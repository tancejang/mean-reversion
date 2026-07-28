use chrono::Utc;

use crate::types::RegimeSnapshot;

#[derive(Debug, Clone)]
pub struct RegimeInput {
    pub adx_percentile_1h: f64,
    pub abs_ema_slope_percentile_1h: f64,
    pub atr_percentile_1h: f64,
    pub funding_rate: f64,
    pub atr_percentile_5m: f64,
}

#[derive(Debug, Clone)]
pub struct RegimeThresholds {
    pub adx_percentile_max: f64,
    pub ema_slope_percentile_max: f64,
    pub atr_1h_percentile_min: f64,
    pub atr_1h_percentile_max: f64,
    pub funding_min: f64,
    pub funding_max: f64,
    pub atr_5m_percentile_max: f64,
}

pub fn evaluate_regime(input: &RegimeInput, t: &RegimeThresholds) -> RegimeSnapshot {
    let adx_ok = input.adx_percentile_1h < t.adx_percentile_max;
    let ema_slope_ok = input.abs_ema_slope_percentile_1h < t.ema_slope_percentile_max;
    let atr_1h_ok = input.atr_percentile_1h >= t.atr_1h_percentile_min
        && input.atr_percentile_1h <= t.atr_1h_percentile_max;
    let funding_ok = input.funding_rate >= t.funding_min && input.funding_rate <= t.funding_max;
    let atr_5m_ok = input.atr_percentile_5m <= t.atr_5m_percentile_max;

    let mut reasons = Vec::new();
    if !adx_ok {
        reasons.push("ADX regime too strong".to_string());
    }
    if !ema_slope_ok {
        reasons.push("EMA50 slope too steep".to_string());
    }
    if !atr_1h_ok {
        reasons.push("1H ATR percentile out of band".to_string());
    }
    if !funding_ok {
        reasons.push("funding rate out of range".to_string());
    }
    if !atr_5m_ok {
        reasons.push("5m ATR percentile too high".to_string());
    }

    RegimeSnapshot {
        timestamp: Utc::now(),
        adx_ok,
        ema_slope_ok,
        atr_1h_ok,
        funding_ok,
        atr_5m_ok,
        trading_allowed: adx_ok && ema_slope_ok && atr_1h_ok && funding_ok && atr_5m_ok,
        reasons,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn regime_truth_table() {
        let t = RegimeThresholds {
            adx_percentile_max: 40.0,
            ema_slope_percentile_max: 50.0,
            atr_1h_percentile_min: 30.0,
            atr_1h_percentile_max: 70.0,
            funding_min: -0.0005,
            funding_max: 0.0005,
            atr_5m_percentile_max: 75.0,
        };
        let pass = RegimeInput {
            adx_percentile_1h: 20.0,
            abs_ema_slope_percentile_1h: 40.0,
            atr_percentile_1h: 50.0,
            funding_rate: 0.0,
            atr_percentile_5m: 60.0,
        };
        assert!(evaluate_regime(&pass, &t).trading_allowed);

        let fail = RegimeInput {
            adx_percentile_1h: 45.0,
            ..pass
        };
        assert!(!evaluate_regime(&fail, &t).trading_allowed);
    }
}
