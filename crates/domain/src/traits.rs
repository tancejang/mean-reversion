use async_trait::async_trait;
use chrono::{DateTime, Utc};

use crate::types::{
    BacktestQuery, CycleEvent, FeatureSnapshot, Kline, OrderAck, OrderEvent, OrderRequest,
    PositionSnapshot, RiskEvent, Side, Timeframe,
};
use crate::DomainResult;

#[async_trait]
pub trait MarketDataFeed: Send + Sync {
    async fn subscribe_5m_klines(&self, symbol: &str) -> DomainResult<()>;
    async fn subscribe_1h_klines(&self, symbol: &str) -> DomainResult<()>;
    async fn subscribe_book_ticker(&self, symbol: &str) -> DomainResult<()>;
    async fn poll_open_interest(
        &self,
        symbol: &str,
        interval_minutes: u32,
    ) -> DomainResult<Vec<(DateTime<Utc>, f64)>>;
    async fn poll_funding_rate(&self, symbol: &str) -> DomainResult<f64>;
    async fn load_historical(
        &self,
        symbol: &str,
        timeframe: Timeframe,
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    ) -> DomainResult<Vec<Kline>>;
}

#[async_trait]
pub trait ExecutionVenue: Send + Sync {
    async fn place_post_only_limit(&self, request: OrderRequest) -> DomainResult<OrderAck>;
    async fn place_ioc_limit(
        &self,
        request: OrderRequest,
        slippage_cap_bps: f64,
    ) -> DomainResult<OrderAck>;
    async fn cancel(&self, order_id: &str) -> DomainResult<()>;
    async fn fetch_position(&self, symbol: &str) -> DomainResult<Option<PositionSnapshot>>;
    async fn fetch_account_equity(&self) -> DomainResult<f64>;
}

#[async_trait]
pub trait JournalStore: Send + Sync {
    async fn append_cycle_event(&self, event: CycleEvent) -> DomainResult<()>;
    async fn append_order_event(&self, event: OrderEvent) -> DomainResult<()>;
    async fn append_feature_snapshot(&self, snapshot: FeatureSnapshot) -> DomainResult<()>;
    async fn append_risk_event(&self, event: RiskEvent) -> DomainResult<()>;
    async fn query_backtest_range(&self, query: BacktestQuery) -> DomainResult<Vec<CycleEvent>>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotificationLevel {
    Info,
    Warn,
    Error,
}

#[async_trait]
pub trait NotificationSink: Send + Sync {
    async fn notify(&self, level: NotificationLevel, title: &str, body: &str) -> DomainResult<()>;
}

#[derive(Debug, Clone)]
pub struct FeeModel {
    pub maker_fee_bps: f64,
    pub taker_fee_bps: f64,
}

impl FeeModel {
    pub fn maker_rate(&self) -> f64 {
        self.maker_fee_bps / 10_000.0
    }

    pub fn taker_rate(&self) -> f64 {
        self.taker_fee_bps / 10_000.0
    }

    pub fn roundtrip_maker_rate(&self) -> f64 {
        self.maker_rate() * 2.0
    }
}

#[derive(Debug, Clone)]
pub struct CyclePnl {
    pub timestamp: DateTime<Utc>,
    pub pnl_pct_of_equity: f64,
    pub realized_r: f64,
    pub side: Side,
}
