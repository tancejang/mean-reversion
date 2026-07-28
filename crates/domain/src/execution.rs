use crate::types::{BookTicker, Side};

#[derive(Debug, Clone)]
pub struct ExecutionPolicy {
    pub post_only_offset_bps: f64,
    pub extreme_ioc_threshold_percentile: f64,
    pub ioc_slippage_cap_bps: f64,
    pub cancel_after_candles: u32,
}

impl Default for ExecutionPolicy {
    fn default() -> Self {
        Self {
            post_only_offset_bps: 1.0,
            extreme_ioc_threshold_percentile: 95.0,
            ioc_slippage_cap_bps: 5.0,
            cancel_after_candles: 2,
        }
    }
}

pub fn maker_priority_limit_price(ticker: &BookTicker, side: Side, offset_bps: f64) -> f64 {
    let factor = offset_bps / 10_000.0;
    match side {
        Side::Long => ticker.bid_price * (1.0 - factor),
        Side::Short => ticker.ask_price * (1.0 + factor),
    }
}

pub fn ioc_cap_price_from_mid(ticker: &BookTicker, side: Side, slippage_cap_bps: f64) -> f64 {
    let mid = (ticker.bid_price + ticker.ask_price) / 2.0;
    let factor = slippage_cap_bps / 10_000.0;
    match side {
        Side::Long => mid * (1.0 + factor),
        Side::Short => mid * (1.0 - factor),
    }
}

pub fn should_use_ioc_extreme_mode(side_tail_percentile: f64, trigger: f64) -> bool {
    side_tail_percentile > trigger
}

#[cfg(test)]
mod tests {
    use chrono::Utc;

    use super::*;

    #[test]
    fn extreme_threshold_switch() {
        assert!(should_use_ioc_extreme_mode(96.0, 95.0));
        assert!(!should_use_ioc_extreme_mode(94.0, 95.0));
    }

    #[test]
    fn maker_limit_placement_side_specific() {
        let t = BookTicker {
            symbol: "BTCUSDT".to_string(),
            bid_price: 100.0,
            ask_price: 100.1,
            timestamp: Utc::now(),
        };
        let buy = maker_priority_limit_price(&t, Side::Long, 1.0);
        let sell = maker_priority_limit_price(&t, Side::Short, 1.0);
        assert!(buy < 100.0);
        assert!(sell > 100.1);
    }
}
