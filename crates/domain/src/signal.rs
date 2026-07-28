use crate::config::StrategyConfig;
use crate::types::{FeatureSnapshot, SignalDecision};

pub fn fee_aware_trade_qualification(
    feature: &FeatureSnapshot,
    maker_fee_bps: f64,
    min_expected_move_pct: f64,
) -> bool {
    let expected_move_fraction = feature.distance_to_daily_vwap_pct / 100.0;
    let roundtrip_maker = (maker_fee_bps / 10_000.0) * 2.0;
    let fee_multiple = roundtrip_maker * 3.0;
    let min_expected_fraction = min_expected_move_pct / 100.0;
    expected_move_fraction >= fee_multiple && expected_move_fraction >= min_expected_fraction
}

pub fn evaluate_entry_signal(
    feature: &FeatureSnapshot,
    regime_allowed: bool,
    cfg: &StrategyConfig,
    maker_fee_bps: f64,
) -> SignalDecision {
    if !regime_allowed
        || !fee_aware_trade_qualification(feature, maker_fee_bps, cfg.min_expected_move_pct)
    {
        return SignalDecision::None;
    }

    let slope_cap = 0.2 * feature.atr_5m;
    let long_ok = feature.long_side_samples_ready
        && feature.z1_neg_tail_percentile >= 85.0
        && feature.z2_neg_tail_percentile >= 80.0
        && feature.distance_to_daily_vwap_pct >= cfg.min_distance_to_vwap_pct
        && feature.volume_percentile >= cfg.volume_spike_percentile_min
        && feature.oi_delta_percentile <= cfg.oi_delta_percentile_max
        && feature.daily_vwap_slope_6 >= 0.0
        && feature.avwap_4h_slope_6 >= 0.0
        && feature.daily_vwap_slope_6.abs() < slope_cap
        && feature.avwap_4h_slope_6.abs() < slope_cap;

    let short_ok = feature.short_side_samples_ready
        && feature.z1_pos_tail_percentile >= 85.0
        && feature.z2_pos_tail_percentile >= 80.0
        && feature.distance_to_daily_vwap_pct >= cfg.min_distance_to_vwap_pct
        && feature.volume_percentile >= cfg.volume_spike_percentile_min
        && feature.oi_delta_percentile <= cfg.oi_delta_percentile_max
        && feature.daily_vwap_slope_6 <= 0.0
        && feature.avwap_4h_slope_6 <= 0.0
        && feature.daily_vwap_slope_6.abs() < slope_cap
        && feature.avwap_4h_slope_6.abs() < slope_cap;

    match (long_ok, short_ok) {
        (true, false) => SignalDecision::Long,
        (false, true) => SignalDecision::Short,
        _ => SignalDecision::None,
    }
}

#[cfg(test)]
mod tests {
    use chrono::Utc;

    use super::*;

    fn sample() -> FeatureSnapshot {
        FeatureSnapshot {
            symbol: "BTCUSDT".to_string(),
            timestamp: Utc::now(),
            candle_index: 1,
            price: 100.0,
            atr_5m: 1.0,
            atr_5m_percentile: 50.0,
            daily_vwap: 101.0,
            avwap_4h: 100.5,
            daily_vwap_slope_6: 0.05,
            avwap_4h_slope_6: 0.05,
            z1: -2.0,
            z2: -1.7,
            composite_z: -1.9,
            z1_neg_tail_percentile: 90.0,
            z1_pos_tail_percentile: 0.0,
            z2_neg_tail_percentile: 85.0,
            z2_pos_tail_percentile: 0.0,
            composite_neg_tail_percentile: 90.0,
            composite_pos_tail_percentile: 0.0,
            long_side_samples_ready: true,
            short_side_samples_ready: true,
            distance_to_daily_vwap_pct: 0.25,
            volume_percentile: 80.0,
            oi_delta_percentile: 40.0,
            funding_rate: 0.0,
        }
    }

    #[test]
    fn fee_qualification_rejects_low_edge() {
        let mut f = sample();
        f.distance_to_daily_vwap_pct = 0.05;
        assert!(!fee_aware_trade_qualification(&f, 2.0, 0.12));
    }
}
