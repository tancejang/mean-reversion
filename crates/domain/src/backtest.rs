use crate::types::{Kline, Side};

#[derive(Debug, Clone)]
pub struct FillModelConfig {
    pub queue_haircut_bps: f64,
    pub max_participation_rate: f64,
}

impl Default for FillModelConfig {
    fn default() -> Self {
        Self {
            queue_haircut_bps: 1.0,
            max_participation_rate: 0.10,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FillOutcome {
    Filled,
    Pending,
    CancelledTimeout,
}

pub fn conservative_maker_fill_check(
    side: Side,
    limit_price: f64,
    next_bar: &Kline,
    cfg: &FillModelConfig,
    candles_waited: u32,
    timeout_candles: u32,
) -> FillOutcome {
    let haircut = cfg.queue_haircut_bps / 10_000.0;
    let through_price = match side {
        Side::Long => limit_price * (1.0 - haircut),
        Side::Short => limit_price * (1.0 + haircut),
    };
    let crossed = match side {
        Side::Long => next_bar.low <= through_price,
        Side::Short => next_bar.high >= through_price,
    };
    if crossed {
        return FillOutcome::Filled;
    }
    if candles_waited >= timeout_candles {
        FillOutcome::CancelledTimeout
    } else {
        FillOutcome::Pending
    }
}

#[cfg(test)]
mod tests {
    use chrono::Utc;

    use super::*;

    fn bar(low: f64, high: f64) -> Kline {
        Kline {
            symbol: "BTCUSDT".to_string(),
            open_time: Utc::now(),
            close_time: Utc::now(),
            open: (low + high) / 2.0,
            high,
            low,
            close: (low + high) / 2.0,
            volume: 100.0,
        }
    }

    #[test]
    fn maker_fill_requires_trade_through() {
        let cfg = FillModelConfig {
            queue_haircut_bps: 1.0,
            max_participation_rate: 0.10,
        };
        let no_fill =
            conservative_maker_fill_check(Side::Long, 100.0, &bar(99.995, 101.0), &cfg, 1, 2);
        assert_eq!(no_fill, FillOutcome::Pending);
        let fill = conservative_maker_fill_check(Side::Long, 100.0, &bar(99.98, 101.0), &cfg, 1, 2);
        assert_eq!(fill, FillOutcome::Filled);
    }
}
