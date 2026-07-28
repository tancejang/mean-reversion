use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum Side {
    Long,
    Short,
}

impl Side {
    pub fn opposite(self) -> Self {
        match self {
            Self::Long => Self::Short,
            Self::Short => Self::Long,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum SignalDecision {
    Long,
    Short,
    None,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum Layer {
    L1,
    L2,
    L3,
}

impl Layer {
    pub fn ordinal(self) -> u8 {
        match self {
            Self::L1 => 1,
            Self::L2 => 2,
            Self::L3 => 3,
        }
    }

    pub fn weight(self) -> f64 {
        match self {
            Self::L1 => 0.40,
            Self::L2 => 0.35,
            Self::L3 => 0.25,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum CycleState {
    Flat,
    Layer1,
    Layer2,
    Layer3,
    Exiting,
    Paused,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum Timeframe {
    M5,
    H1,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Kline {
    pub symbol: String,
    pub open_time: DateTime<Utc>,
    pub close_time: DateTime<Utc>,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BookTicker {
    pub symbol: String,
    pub bid_price: f64,
    pub ask_price: f64,
    pub timestamp: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FeatureSnapshot {
    pub symbol: String,
    pub timestamp: DateTime<Utc>,
    pub candle_index: u64,
    pub price: f64,
    pub atr_5m: f64,
    pub atr_5m_percentile: f64,
    pub daily_vwap: f64,
    pub avwap_4h: f64,
    pub daily_vwap_slope_6: f64,
    pub avwap_4h_slope_6: f64,
    pub z1: f64,
    pub z2: f64,
    pub composite_z: f64,
    pub z1_neg_tail_percentile: f64,
    pub z1_pos_tail_percentile: f64,
    pub z2_neg_tail_percentile: f64,
    pub z2_pos_tail_percentile: f64,
    pub composite_neg_tail_percentile: f64,
    pub composite_pos_tail_percentile: f64,
    pub long_side_samples_ready: bool,
    pub short_side_samples_ready: bool,
    pub distance_to_daily_vwap_pct: f64,
    pub volume_percentile: f64,
    pub oi_delta_percentile: f64,
    pub funding_rate: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RegimeSnapshot {
    pub timestamp: DateTime<Utc>,
    pub adx_ok: bool,
    pub ema_slope_ok: bool,
    pub atr_1h_ok: bool,
    pub funding_ok: bool,
    pub atr_5m_ok: bool,
    pub trading_allowed: bool,
    pub reasons: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LayerPlan {
    pub layer: Layer,
    pub side: Side,
    pub quantity: f64,
    pub limit_price: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PositionSnapshot {
    pub symbol: String,
    pub side: Side,
    pub quantity: f64,
    pub average_entry_price: f64,
    pub unrealized_pnl: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExchangeFilters {
    pub tick_size: f64,
    pub step_size: f64,
    pub min_notional: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderAck {
    pub order_id: String,
    pub symbol: String,
    pub side: Side,
    pub quantity: f64,
    pub price: f64,
    pub maker_intent: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderRequest {
    pub symbol: String,
    pub side: Side,
    pub quantity: f64,
    pub price: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CycleEvent {
    pub id: String,
    pub symbol: String,
    pub timestamp: DateTime<Utc>,
    pub event_type: String,
    pub side: Option<Side>,
    pub layer: Option<Layer>,
    pub message: String,
    pub realized_r: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderEvent {
    pub id: String,
    pub timestamp: DateTime<Utc>,
    pub symbol: String,
    pub order_id: String,
    pub event_type: String,
    pub side: Side,
    pub quantity: f64,
    pub price: f64,
    pub maker: bool,
    pub fee_paid: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RiskEvent {
    pub id: String,
    pub timestamp: DateTime<Utc>,
    pub event_type: String,
    pub details: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BacktestQuery {
    pub from: DateTime<Utc>,
    pub to: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RiskLockState {
    pub day_key: String,
    pub week_key: String,
    pub daily_loss_pct: f64,
    pub weekly_loss_pct: f64,
    pub cycles_today: u32,
    pub consecutive_losses: u32,
    pub pause_until: Option<DateTime<Utc>>,
}

impl Default for RiskLockState {
    fn default() -> Self {
        Self {
            day_key: String::new(),
            week_key: String::new(),
            daily_loss_pct: 0.0,
            weekly_loss_pct: 0.0,
            cycles_today: 0,
            consecutive_losses: 0,
            pause_until: None,
        }
    }
}
