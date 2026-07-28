use chrono::{DateTime, Datelike, Timelike, Utc};

use crate::types::Kline;

#[derive(Debug, Clone)]
pub struct AnchorSnapshot {
    pub daily_vwap: f64,
    pub avwap_4h: f64,
    pub daily_reset: bool,
    pub reset_4h: bool,
}

#[derive(Debug, Clone)]
pub struct AnchorEngine {
    current_day: Option<(i32, u32, u32)>,
    current_4h_bucket: Option<(i32, u32, u32, u32)>,
    daily_pv: f64,
    daily_v: f64,
    bucket_pv: f64,
    bucket_v: f64,
}

impl Default for AnchorEngine {
    fn default() -> Self {
        Self::new()
    }
}

impl AnchorEngine {
    pub fn new() -> Self {
        Self {
            current_day: None,
            current_4h_bucket: None,
            daily_pv: 0.0,
            daily_v: 0.0,
            bucket_pv: 0.0,
            bucket_v: 0.0,
        }
    }

    pub fn update(&mut self, bar: &Kline) -> AnchorSnapshot {
        let ts = bar.close_time;
        let day_key = (ts.year(), ts.month(), ts.day());
        let bucket = self.bucket_key(ts);

        let daily_reset = self.current_day != Some(day_key);
        let reset_4h = self.current_4h_bucket != Some(bucket);

        if daily_reset {
            self.daily_pv = 0.0;
            self.daily_v = 0.0;
            self.current_day = Some(day_key);
        }
        if reset_4h {
            self.bucket_pv = 0.0;
            self.bucket_v = 0.0;
            self.current_4h_bucket = Some(bucket);
        }

        let typical_price = (bar.high + bar.low + bar.close) / 3.0;
        self.daily_pv += typical_price * bar.volume;
        self.daily_v += bar.volume.max(1e-9);
        self.bucket_pv += typical_price * bar.volume;
        self.bucket_v += bar.volume.max(1e-9);

        AnchorSnapshot {
            daily_vwap: self.daily_pv / self.daily_v,
            avwap_4h: self.bucket_pv / self.bucket_v,
            daily_reset,
            reset_4h,
        }
    }

    fn bucket_key(&self, ts: DateTime<Utc>) -> (i32, u32, u32, u32) {
        let bucket_hour = (ts.hour() / 4) * 4;
        (ts.year(), ts.month(), ts.day(), bucket_hour)
    }
}

#[cfg(test)]
mod tests {
    use chrono::NaiveDateTime;

    use super::*;

    fn bar(ts: &str, close: f64) -> Kline {
        let naive = NaiveDateTime::parse_from_str(ts, "%Y-%m-%d %H:%M:%S").unwrap();
        let t = naive.and_utc();
        Kline {
            symbol: "BTCUSDT".to_string(),
            open_time: t,
            close_time: t,
            open: close,
            high: close,
            low: close,
            close,
            volume: 10.0,
        }
    }

    #[test]
    fn resets_daily_and_4h_boundaries() {
        let mut engine = AnchorEngine::new();
        let a = engine.update(&bar("2026-01-01 23:55:00", 100.0));
        assert!(a.daily_reset);
        assert!(a.reset_4h);

        let b = engine.update(&bar("2026-01-02 00:00:00", 110.0));
        assert!(b.daily_reset);
        assert!(b.reset_4h);

        let c = engine.update(&bar("2026-01-02 03:55:00", 120.0));
        assert!(!c.daily_reset);
        assert!(!c.reset_4h);

        let d = engine.update(&bar("2026-01-02 04:00:00", 130.0));
        assert!(!d.daily_reset);
        assert!(d.reset_4h);
    }
}
