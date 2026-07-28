use std::collections::VecDeque;

use crate::types::Side;

#[derive(Debug, Clone)]
pub struct RollingPercentile {
    capacity: usize,
    values: VecDeque<f64>,
}

impl RollingPercentile {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            values: VecDeque::with_capacity(capacity),
        }
    }

    pub fn len(&self) -> usize {
        self.values.len()
    }

    pub fn push(&mut self, value: f64) {
        if self.values.len() == self.capacity {
            self.values.pop_front();
        }
        self.values.push_back(value);
    }

    pub fn percentile_rank(&self, value: f64) -> Option<f64> {
        if self.values.is_empty() {
            return None;
        }
        let mut count = 0usize;
        for v in &self.values {
            if *v <= value {
                count += 1;
            }
        }
        Some((count as f64 / self.values.len() as f64) * 100.0)
    }

    pub fn percentile_value(&self, percentile: f64) -> Option<f64> {
        if self.values.is_empty() {
            return None;
        }
        let mut sorted: Vec<f64> = self.values.iter().copied().collect();
        sorted.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        let p = percentile.clamp(0.0, 100.0);
        let idx = ((p / 100.0) * ((sorted.len() - 1) as f64)).round() as usize;
        sorted.get(idx).copied()
    }
}

#[derive(Debug, Clone)]
pub struct SideDistribution {
    positive: VecDeque<f64>,
    negative: VecDeque<f64>,
    capacity: usize,
    min_samples: usize,
}

impl SideDistribution {
    pub fn new(capacity: usize, min_samples: usize) -> Self {
        Self {
            positive: VecDeque::with_capacity(capacity),
            negative: VecDeque::with_capacity(capacity),
            capacity,
            min_samples,
        }
    }

    pub fn push(&mut self, z: f64) {
        if z > 0.0 {
            if self.positive.len() == self.capacity {
                self.positive.pop_front();
            }
            self.positive.push_back(z.abs());
        } else if z < 0.0 {
            if self.negative.len() == self.capacity {
                self.negative.pop_front();
            }
            self.negative.push_back(z.abs());
        }
    }

    pub fn side_sample_ready(&self, side: Side) -> bool {
        match side {
            Side::Long => self.negative.len() >= self.min_samples,
            Side::Short => self.positive.len() >= self.min_samples,
        }
    }

    pub fn tail_percentile_for(&self, side: Side, z_value: f64) -> Option<f64> {
        match side {
            Side::Long => {
                if z_value >= 0.0 || self.negative.is_empty() {
                    return Some(0.0);
                }
                percentile_rank_abs(&self.negative, z_value.abs())
            }
            Side::Short => {
                if z_value <= 0.0 || self.positive.is_empty() {
                    return Some(0.0);
                }
                percentile_rank_abs(&self.positive, z_value.abs())
            }
        }
    }

    pub fn threshold_abs_for(&self, side: Side, percentile: f64) -> Option<f64> {
        match side {
            Side::Long => percentile_value_abs(&self.negative, percentile),
            Side::Short => percentile_value_abs(&self.positive, percentile),
        }
    }
}

fn percentile_rank_abs(values: &VecDeque<f64>, value: f64) -> Option<f64> {
    if values.is_empty() {
        return None;
    }
    let mut count = 0usize;
    for v in values {
        if *v <= value {
            count += 1;
        }
    }
    Some((count as f64 / values.len() as f64) * 100.0)
}

fn percentile_value_abs(values: &VecDeque<f64>, percentile: f64) -> Option<f64> {
    if values.is_empty() {
        return None;
    }
    let mut sorted: Vec<f64> = values.iter().copied().collect();
    sorted.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let p = percentile.clamp(0.0, 100.0);
    let idx = ((p / 100.0) * ((sorted.len() - 1) as f64)).round() as usize;
    sorted.get(idx).copied()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rolling_percentile_basic() {
        let mut rp = RollingPercentile::new(5);
        for v in [1.0, 2.0, 3.0, 4.0, 5.0] {
            rp.push(v);
        }
        let rank = rp.percentile_rank(3.0).unwrap();
        assert!((rank - 60.0).abs() < 1e-6);
        assert_eq!(rp.percentile_value(50.0).unwrap(), 3.0);
    }

    #[test]
    fn side_distribution_split_and_gate() {
        let mut dist = SideDistribution::new(10, 2);
        dist.push(-1.0);
        dist.push(-2.0);
        dist.push(1.5);
        dist.push(2.5);

        assert!(dist.side_sample_ready(Side::Long));
        assert!(dist.side_sample_ready(Side::Short));

        let long_tail = dist.tail_percentile_for(Side::Long, -2.0).unwrap();
        let short_tail = dist.tail_percentile_for(Side::Short, 2.5).unwrap();
        assert!(long_tail >= 99.0);
        assert!(short_tail >= 99.0);
    }
}
