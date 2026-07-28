use std::env;

use anyhow::{anyhow, Context, Result};

use crate::types::ExchangeFilters;

#[derive(Debug, Clone)]
pub struct StrategyConfig {
    pub symbol: String,
    pub composite_weight_z1: f64,
    pub composite_weight_z2: f64,
    pub min_distance_to_vwap_pct: f64,
    pub min_expected_move_pct: f64,
    pub volume_spike_percentile_min: f64,
    pub oi_delta_percentile_max: f64,
    pub atr_5m_percentile_max: f64,
    pub adx_percentile_max: f64,
    pub ema_slope_percentile_max: f64,
    pub atr_1h_percentile_min: f64,
    pub atr_1h_percentile_max: f64,
    pub funding_min: f64,
    pub funding_max: f64,
    pub min_side_samples: usize,
    pub layer_l1_trigger_pct: f64,
    pub layer_l2_trigger_pct: f64,
    pub layer_l3_trigger_pct: f64,
    pub extreme_ioc_trigger_pct: f64,
    pub hard_stop_trigger_pct: f64,
}

impl Default for StrategyConfig {
    fn default() -> Self {
        Self {
            symbol: "BTCUSDT".to_string(),
            composite_weight_z1: 0.6,
            composite_weight_z2: 0.4,
            min_distance_to_vwap_pct: 0.25,
            min_expected_move_pct: 0.12,
            volume_spike_percentile_min: 70.0,
            oi_delta_percentile_max: 60.0,
            atr_5m_percentile_max: 75.0,
            adx_percentile_max: 40.0,
            ema_slope_percentile_max: 50.0,
            atr_1h_percentile_min: 30.0,
            atr_1h_percentile_max: 70.0,
            funding_min: -0.0005,
            funding_max: 0.0005,
            min_side_samples: 1500,
            layer_l1_trigger_pct: 85.0,
            layer_l2_trigger_pct: 92.0,
            layer_l3_trigger_pct: 97.0,
            extreme_ioc_trigger_pct: 95.0,
            hard_stop_trigger_pct: 99.5,
        }
    }
}

impl StrategyConfig {
    pub fn validate(&self) -> Result<()> {
        if self.symbol != "BTCUSDT" {
            return Err(anyhow!("only BTCUSDT is supported in v1"));
        }
        let sum = self.composite_weight_z1 + self.composite_weight_z2;
        if (sum - 1.0).abs() > 1e-9 {
            return Err(anyhow!("composite weights must sum to 1.0"));
        }
        if self.min_side_samples < 1000 {
            return Err(anyhow!("min_side_samples must be >= 1000"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct RiskConfig {
    pub cycle_risk_pct: f64,
    pub daily_max_loss_pct: f64,
    pub weekly_max_loss_pct: f64,
    pub max_cycles_per_day: u32,
    pub pause_hours_after_3_losses: i64,
    pub leverage_cap: f64,
    pub maker_fee_bps: f64,
    pub taker_fee_bps: f64,
}

impl Default for RiskConfig {
    fn default() -> Self {
        Self {
            cycle_risk_pct: 0.015,
            daily_max_loss_pct: 0.03,
            weekly_max_loss_pct: 0.06,
            max_cycles_per_day: 2,
            pause_hours_after_3_losses: 48,
            leverage_cap: 5.0,
            maker_fee_bps: 2.0,
            taker_fee_bps: 5.0,
        }
    }
}

#[derive(Debug, Clone)]
pub struct RuntimeConfig {
    pub mode: String,
    pub binance_base_url: String,
    pub binance_ws_base_url: String,
    pub database_url: String,
    pub parquet_dir: String,
    pub discord_webhook_url: Option<String>,
    pub log_level: String,
    pub stale_data_timeout_secs: i64,
    pub exchange_filters: ExchangeFilters,
}

#[derive(Debug, Clone)]
pub struct AppConfig {
    pub strategy: StrategyConfig,
    pub risk: RiskConfig,
    pub runtime: RuntimeConfig,
}

impl AppConfig {
    pub fn from_env() -> Result<Self> {
        let mut strategy = StrategyConfig {
            symbol: required("SYMBOL")?,
            ..StrategyConfig::default()
        };
        if let Some(v) = optional_parse("COMPOSITE_WEIGHT_Z1") {
            strategy.composite_weight_z1 = v;
        }
        if let Some(v) = optional_parse("COMPOSITE_WEIGHT_Z2") {
            strategy.composite_weight_z2 = v;
        }
        if let Some(v) = optional_parse("MIN_DISTANCE_TO_VWAP_PCT") {
            strategy.min_distance_to_vwap_pct = v;
        }
        if let Some(v) = optional_parse("MIN_EXPECTED_MOVE_PCT") {
            strategy.min_expected_move_pct = v;
        }
        if let Some(v) = optional_parse("VOLUME_SPIKE_PERCENTILE_MIN") {
            strategy.volume_spike_percentile_min = v;
        }
        if let Some(v) = optional_parse("OI_DELTA_PERCENTILE_MAX") {
            strategy.oi_delta_percentile_max = v;
        }
        if let Some(v) = optional_parse("ATR_5M_PERCENTILE_MAX") {
            strategy.atr_5m_percentile_max = v;
        }
        if let Some(v) = optional_parse("ADX_PERCENTILE_MAX") {
            strategy.adx_percentile_max = v;
        }
        if let Some(v) = optional_parse("EMA_SLOPE_PERCENTILE_MAX") {
            strategy.ema_slope_percentile_max = v;
        }
        if let Some(v) = optional_parse("ATR_1H_PERCENTILE_MIN") {
            strategy.atr_1h_percentile_min = v;
        }
        if let Some(v) = optional_parse("ATR_1H_PERCENTILE_MAX") {
            strategy.atr_1h_percentile_max = v;
        }
        if let Some(v) = optional_parse("FUNDING_MIN") {
            strategy.funding_min = v;
        }
        if let Some(v) = optional_parse("FUNDING_MAX") {
            strategy.funding_max = v;
        }
        if let Some(v) = optional_parse("MIN_SIDE_SAMPLES") {
            strategy.min_side_samples = v;
        }
        if let Some(v) = optional_parse("LAYER_L1_TRIGGER_PCT") {
            strategy.layer_l1_trigger_pct = v;
        }
        if let Some(v) = optional_parse("LAYER_L2_TRIGGER_PCT") {
            strategy.layer_l2_trigger_pct = v;
        }
        if let Some(v) = optional_parse("LAYER_L3_TRIGGER_PCT") {
            strategy.layer_l3_trigger_pct = v;
        }
        if let Some(v) = optional_parse("EXTREME_IOC_TRIGGER_PCT") {
            strategy.extreme_ioc_trigger_pct = v;
        }
        if let Some(v) = optional_parse("HARD_STOP_TRIGGER_PCT") {
            strategy.hard_stop_trigger_pct = v;
        }
        strategy.validate()?;

        let risk = RiskConfig {
            cycle_risk_pct: parse_required("CYCLE_RISK_PCT")?,
            daily_max_loss_pct: parse_required("DAILY_MAX_LOSS_PCT")?,
            weekly_max_loss_pct: parse_required("WEEKLY_MAX_LOSS_PCT")?,
            max_cycles_per_day: parse_required("MAX_CYCLES_PER_DAY")?,
            pause_hours_after_3_losses: parse_required("PAUSE_HOURS_AFTER_3_LOSSES")?,
            leverage_cap: parse_required("LEVERAGE_CAP")?,
            maker_fee_bps: parse_required("MAKER_FEE_BPS")?,
            taker_fee_bps: parse_required("TAKER_FEE_BPS")?,
        };

        let runtime = RuntimeConfig {
            mode: required("APP_MODE")?,
            binance_base_url: required("BINANCE_BASE_URL")?,
            binance_ws_base_url: required("BINANCE_WS_BASE_URL")?,
            database_url: required("DATABASE_URL")?,
            parquet_dir: required("PARQUET_DIR")?,
            discord_webhook_url: optional("DISCORD_WEBHOOK_URL"),
            log_level: optional("LOG_LEVEL").unwrap_or_else(|| "info".to_string()),
            stale_data_timeout_secs: optional_parse("STALE_DATA_TIMEOUT_SECS").unwrap_or(90),
            exchange_filters: ExchangeFilters {
                tick_size: optional_parse("TICK_SIZE").unwrap_or(0.1),
                step_size: optional_parse("STEP_SIZE").unwrap_or(0.001),
                min_notional: optional_parse("MIN_NOTIONAL").unwrap_or(100.0),
            },
        };

        Ok(Self {
            strategy,
            risk,
            runtime,
        })
    }
}

fn required(key: &str) -> Result<String> {
    env::var(key).with_context(|| format!("missing env variable {key}"))
}

fn optional(key: &str) -> Option<String> {
    env::var(key).ok().filter(|v| !v.trim().is_empty())
}

fn parse_required<T>(key: &str) -> Result<T>
where
    T: std::str::FromStr,
    T::Err: std::fmt::Display,
{
    let raw = required(key)?;
    raw.parse::<T>()
        .map_err(|e| anyhow!("failed parsing {key}: {e}"))
}

fn optional_parse<T>(key: &str) -> Option<T>
where
    T: std::str::FromStr,
{
    env::var(key).ok().and_then(|v| v.parse::<T>().ok())
}
