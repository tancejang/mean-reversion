use domain::types::Kline;

pub fn atr_series(bars: &[Kline], period: usize) -> Vec<f64> {
    if bars.is_empty() {
        return Vec::new();
    }
    let mut out = vec![0.0; bars.len()];
    let mut trs = vec![0.0; bars.len()];
    for i in 0..bars.len() {
        let prev_close = if i == 0 {
            bars[i].close
        } else {
            bars[i - 1].close
        };
        let tr1 = bars[i].high - bars[i].low;
        let tr2 = (bars[i].high - prev_close).abs();
        let tr3 = (bars[i].low - prev_close).abs();
        trs[i] = tr1.max(tr2).max(tr3);
    }
    let alpha = 1.0 / period as f64;
    out[0] = trs[0];
    for i in 1..bars.len() {
        out[i] = (alpha * trs[i]) + ((1.0 - alpha) * out[i - 1]);
    }
    out
}

pub fn ema_series(values: &[f64], period: usize) -> Vec<f64> {
    if values.is_empty() {
        return Vec::new();
    }
    let alpha = 2.0 / (period as f64 + 1.0);
    let mut out = vec![values[0]; values.len()];
    for i in 1..values.len() {
        out[i] = (alpha * values[i]) + ((1.0 - alpha) * out[i - 1]);
    }
    out
}

pub fn adx_series(bars: &[Kline], period: usize) -> Vec<f64> {
    let n = bars.len();
    if n == 0 || period == 0 {
        return Vec::new();
    }
    let mut tr = vec![0.0; n];
    let mut plus_dm = vec![0.0; n];
    let mut minus_dm = vec![0.0; n];

    for i in 1..n {
        let up_move = bars[i].high - bars[i - 1].high;
        let down_move = bars[i - 1].low - bars[i].low;
        plus_dm[i] = if up_move > down_move && up_move > 0.0 {
            up_move
        } else {
            0.0
        };
        minus_dm[i] = if down_move > up_move && down_move > 0.0 {
            down_move
        } else {
            0.0
        };

        let high_low = bars[i].high - bars[i].low;
        let high_close = (bars[i].high - bars[i - 1].close).abs();
        let low_close = (bars[i].low - bars[i - 1].close).abs();
        tr[i] = high_low.max(high_close).max(low_close);
    }

    let mut adx = vec![0.0; n];
    if n <= period {
        return adx;
    }

    let mut tr_smooth = tr[1..=period].iter().sum::<f64>();
    let mut plus_smooth = plus_dm[1..=period].iter().sum::<f64>();
    let mut minus_smooth = minus_dm[1..=period].iter().sum::<f64>();
    let mut dx = vec![0.0; n];

    for i in period..n {
        if i > period {
            tr_smooth = tr_smooth - (tr_smooth / period as f64) + tr[i];
            plus_smooth = plus_smooth - (plus_smooth / period as f64) + plus_dm[i];
            minus_smooth = minus_smooth - (minus_smooth / period as f64) + minus_dm[i];
        }
        if tr_smooth <= 0.0 {
            dx[i] = 0.0;
            continue;
        }
        let plus_di = 100.0 * (plus_smooth / tr_smooth);
        let minus_di = 100.0 * (minus_smooth / tr_smooth);
        let denom = plus_di + minus_di;
        dx[i] = if denom > 0.0 {
            100.0 * ((plus_di - minus_di).abs() / denom)
        } else {
            0.0
        };
    }

    let adx_seed_end = (2 * period).min(n - 1);
    if adx_seed_end <= period {
        return adx;
    }
    let seed_count = (adx_seed_end - period + 1) as f64;
    let seed_avg = dx[period..=adx_seed_end].iter().sum::<f64>() / seed_count;
    adx[adx_seed_end] = seed_avg;

    for i in (adx_seed_end + 1)..n {
        adx[i] = ((adx[i - 1] * (period as f64 - 1.0)) + dx[i]) / period as f64;
    }
    adx
}

pub fn slope_over_last<F>(bars: &[Kline], idx: usize, len: usize, mut f: F) -> f64
where
    F: FnMut(&Kline) -> f64,
{
    if idx == 0 {
        return 0.0;
    }
    let start = idx.saturating_sub(len - 1);
    let first = f(&bars[start]);
    let last = f(&bars[idx]);
    (last - first) / ((idx - start).max(1) as f64)
}

#[cfg(test)]
mod tests {
    use chrono::Utc;

    use super::*;

    #[test]
    fn adx_series_returns_valid_values() {
        let mut bars = Vec::new();
        for i in 0..80 {
            let base = 100.0 + i as f64 * 0.4;
            bars.push(Kline {
                symbol: "BTCUSDT".to_string(),
                open_time: Utc::now(),
                close_time: Utc::now(),
                open: base,
                high: base + 1.2,
                low: base - 0.8,
                close: base + 0.5,
                volume: 1000.0 + i as f64,
            });
        }
        let adx = adx_series(&bars, 14);
        assert_eq!(adx.len(), bars.len());
        let last = *adx.last().unwrap_or(&0.0);
        assert!(last.is_finite());
        assert!(last >= 0.0);
    }
}
