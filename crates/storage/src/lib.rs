use std::fs::{create_dir_all, File};
use std::path::Path;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use domain::traits::JournalStore;
use domain::types::{BacktestQuery, CycleEvent, FeatureSnapshot, OrderEvent, RiskEvent, Side};
use domain::{DomainError, DomainResult};
use parquet::arrow::arrow_writer::ArrowWriter;
use parquet::file::properties::WriterProperties;
use sqlx::{PgPool, Row};

pub struct PostgresJournalStore {
    pool: PgPool,
}

impl PostgresJournalStore {
    pub async fn connect(database_url: &str) -> DomainResult<Self> {
        let pool = PgPool::connect(database_url)
            .await
            .map_err(|e| DomainError::External(format!("postgres connect failed: {e}")))?;
        let store = Self { pool };
        store.init_schema().await?;
        Ok(store)
    }

    async fn init_schema(&self) -> DomainResult<()> {
        let ddl = [
            "CREATE TABLE IF NOT EXISTS cycle_events (
              id TEXT PRIMARY KEY,
              symbol TEXT NOT NULL,
              ts TIMESTAMPTZ NOT NULL,
              event_type TEXT NOT NULL,
              side TEXT NULL,
              layer TEXT NULL,
              message TEXT NOT NULL,
              realized_r DOUBLE PRECISION NULL
            )",
            "CREATE TABLE IF NOT EXISTS order_events (
              id TEXT PRIMARY KEY,
              ts TIMESTAMPTZ NOT NULL,
              symbol TEXT NOT NULL,
              order_id TEXT NOT NULL,
              event_type TEXT NOT NULL,
              side TEXT NOT NULL,
              quantity DOUBLE PRECISION NOT NULL,
              price DOUBLE PRECISION NOT NULL,
              maker BOOLEAN NOT NULL,
              fee_paid DOUBLE PRECISION NOT NULL
            )",
            "CREATE TABLE IF NOT EXISTS feature_snapshots (
              id BIGSERIAL PRIMARY KEY,
              symbol TEXT NOT NULL,
              ts TIMESTAMPTZ NOT NULL,
              payload JSONB NOT NULL
            )",
            "CREATE TABLE IF NOT EXISTS risk_events (
              id TEXT PRIMARY KEY,
              ts TIMESTAMPTZ NOT NULL,
              event_type TEXT NOT NULL,
              details TEXT NOT NULL
            )",
            "CREATE TABLE IF NOT EXISTS runtime_state (
              state_key TEXT PRIMARY KEY,
              payload JSONB NOT NULL,
              updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )",
        ];
        for stmt in ddl {
            sqlx::query(stmt)
                .execute(&self.pool)
                .await
                .map_err(|e| DomainError::External(format!("schema init failed: {e}")))?;
        }
        Ok(())
    }

    pub async fn upsert_runtime_state(
        &self,
        state_key: &str,
        payload: serde_json::Value,
    ) -> DomainResult<()> {
        sqlx::query(
            "INSERT INTO runtime_state (state_key, payload, updated_at)
             VALUES ($1,$2,NOW())
             ON CONFLICT (state_key)
             DO UPDATE SET payload = EXCLUDED.payload, updated_at = NOW()",
        )
        .bind(state_key)
        .bind(payload)
        .execute(&self.pool)
        .await
        .map_err(|e| DomainError::External(format!("upsert_runtime_state failed: {e}")))?;
        Ok(())
    }

    pub async fn load_runtime_state(
        &self,
        state_key: &str,
    ) -> DomainResult<Option<serde_json::Value>> {
        let row = sqlx::query(
            "SELECT payload
             FROM runtime_state
             WHERE state_key = $1",
        )
        .bind(state_key)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| DomainError::External(format!("load_runtime_state failed: {e}")))?;
        Ok(row.map(|r| r.get::<serde_json::Value, _>("payload")))
    }
}

#[async_trait]
impl JournalStore for PostgresJournalStore {
    async fn append_cycle_event(&self, event: CycleEvent) -> DomainResult<()> {
        sqlx::query(
            "INSERT INTO cycle_events (id, symbol, ts, event_type, side, layer, message, realized_r)
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8)",
        )
        .bind(event.id)
        .bind(event.symbol)
        .bind(event.timestamp)
        .bind(event.event_type)
        .bind(event.side.map(|s| format!("{:?}", s)))
        .bind(event.layer.map(|l| format!("{:?}", l)))
        .bind(event.message)
        .bind(event.realized_r)
        .execute(&self.pool)
        .await
        .map_err(|e| DomainError::External(format!("append_cycle_event failed: {e}")))?;
        Ok(())
    }

    async fn append_order_event(&self, event: OrderEvent) -> DomainResult<()> {
        sqlx::query(
            "INSERT INTO order_events (id, ts, symbol, order_id, event_type, side, quantity, price, maker, fee_paid)
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)",
        )
        .bind(event.id)
        .bind(event.timestamp)
        .bind(event.symbol)
        .bind(event.order_id)
        .bind(event.event_type)
        .bind(format!("{:?}", event.side))
        .bind(event.quantity)
        .bind(event.price)
        .bind(event.maker)
        .bind(event.fee_paid)
        .execute(&self.pool)
        .await
        .map_err(|e| DomainError::External(format!("append_order_event failed: {e}")))?;
        Ok(())
    }

    async fn append_feature_snapshot(&self, snapshot: FeatureSnapshot) -> DomainResult<()> {
        let ts = snapshot.timestamp;
        let symbol = snapshot.symbol.clone();
        let payload = serde_json::to_value(snapshot)
            .map_err(|e| DomainError::External(format!("feature json encode failed: {e}")))?;
        sqlx::query(
            "INSERT INTO feature_snapshots (symbol, ts, payload)
             VALUES ($1,$2,$3)",
        )
        .bind(symbol)
        .bind(ts)
        .bind(payload)
        .execute(&self.pool)
        .await
        .map_err(|e| DomainError::External(format!("append_feature_snapshot failed: {e}")))?;
        Ok(())
    }

    async fn append_risk_event(&self, event: RiskEvent) -> DomainResult<()> {
        sqlx::query(
            "INSERT INTO risk_events (id, ts, event_type, details)
             VALUES ($1,$2,$3,$4)",
        )
        .bind(event.id)
        .bind(event.timestamp)
        .bind(event.event_type)
        .bind(event.details)
        .execute(&self.pool)
        .await
        .map_err(|e| DomainError::External(format!("append_risk_event failed: {e}")))?;
        Ok(())
    }

    async fn query_backtest_range(&self, query: BacktestQuery) -> DomainResult<Vec<CycleEvent>> {
        let rows = sqlx::query(
            "SELECT id, symbol, ts, event_type, side, layer, message, realized_r
             FROM cycle_events
             WHERE ts >= $1 AND ts <= $2
             ORDER BY ts ASC",
        )
        .bind(query.from)
        .bind(query.to)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| DomainError::External(format!("query_backtest_range failed: {e}")))?;

        let mut events = Vec::with_capacity(rows.len());
        for row in rows {
            let side_raw: Option<String> = row.get("side");
            let side = side_raw.as_deref().and_then(parse_side);
            events.push(CycleEvent {
                id: row.get("id"),
                symbol: row.get("symbol"),
                timestamp: row.get::<DateTime<Utc>, _>("ts"),
                event_type: row.get("event_type"),
                side,
                layer: None,
                message: row.get("message"),
                realized_r: row.get("realized_r"),
            });
        }
        Ok(events)
    }
}

fn parse_side(value: &str) -> Option<Side> {
    match value {
        "Long" => Some(Side::Long),
        "Short" => Some(Side::Short),
        _ => None,
    }
}

pub struct ParquetExporter;

impl ParquetExporter {
    pub fn export_cycle_events(path: impl AsRef<Path>, events: &[CycleEvent]) -> DomainResult<()> {
        if let Some(parent) = path.as_ref().parent() {
            if !parent.as_os_str().is_empty() {
                create_dir_all(parent).map_err(|e| {
                    DomainError::External(format!("parquet directory create failed: {e}"))
                })?;
            }
        }
        let schema = Arc::new(Schema::new(vec![Field::new("json", DataType::Utf8, false)]));
        let props = WriterProperties::builder().build();
        let file = File::create(path.as_ref())
            .map_err(|e| DomainError::External(format!("parquet file create failed: {e}")))?;
        let mut writer = ArrowWriter::try_new(file, schema.clone(), Some(props))
            .map_err(|e| DomainError::External(format!("parquet writer init failed: {e}")))?;
        let rows = events
            .iter()
            .map(|e| serde_json::to_string(e).unwrap_or_default())
            .collect::<Vec<_>>();
        let arr: ArrayRef = Arc::new(StringArray::from(rows));
        let batch = RecordBatch::try_new(schema, vec![arr])
            .map_err(|e| DomainError::External(format!("record batch creation failed: {e}")))?;
        writer
            .write(&batch)
            .map_err(|e| DomainError::External(format!("parquet write failed: {e}")))?;
        writer
            .close()
            .map_err(|e| DomainError::External(format!("parquet close failed: {e}")))?;
        Ok(())
    }
}
