# Mean-Reversion Futures Engine

A modular Rust trading engine for researching and running a layered BTCUSDT mean-reversion strategy on Binance USD-M futures. The same domain model supports configuration validation, historical backtesting, and live market execution.

## Highlights

- Separate `validate-config`, `backtest`, and `live` CLI modes
- Layered entries and explicit trade-cycle state
- Percentile-based market regime and signal filters
- Position sizing and portfolio guardrails
- Maker/taker fee modeling
- Daily and weekly loss limits
- Losing-streak cooldowns and cycle limits
- PostgreSQL event storage and Parquet backtest output
- Binance REST/WebSocket adapter
- Optional Discord notifications

## Workspace design

```text
crates/
├── domain/            # strategy state, signals, risk, execution and regime rules
├── adapters-binance/  # Binance exchange integration
├── storage/           # PostgreSQL and Parquet persistence
├── notifier/          # alert delivery
└── app/               # CLI, live runner, backtest runner and simulation
```

The domain crate does not depend on exchange or storage details. Traits define those boundaries, allowing the live runner and simulator to reuse the same core decision logic.

## Tech stack

- Rust 2021
- Tokio and async-trait
- reqwest and tokio-tungstenite
- SQLx with PostgreSQL
- Apache Arrow and Parquet
- Clap
- Docker Compose

## Getting started

### Prerequisites

- Rust stable toolchain
- PostgreSQL 16, or Docker with Docker Compose

### Configure

```bash
cp .env.example .env
```

Review the risk limits before running any mode. Live mode also requires valid exchange credentials wherever the Binance adapter expects them.

### Validate configuration

```bash
cargo run -p app -- validate-config
```

### Run a backtest

```bash
cargo run -p app -- backtest --days 90
```

Backtest event files are written beneath the configured `PARQUET_DIR` and are intentionally ignored by Git.

### Run with Docker

```bash
docker compose up --build
```

The included compose file starts PostgreSQL and runs the application in backtest mode.

### Run live

```bash
cargo run -p app -- live
```

Use exchange testnet credentials first and confirm every protection in a controlled environment before enabling live execution.

## Risk controls

Configuration includes:

- risk per trade cycle
- daily and weekly maximum loss
- maximum cycles per day
- cooldown after consecutive losses
- leverage cap
- stale-data timeout
- fee assumptions
- lookback windows and percentile thresholds

## Quality checks

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets
cargo test --workspace
```

## Project status

This is an active research and engineering project. The architecture and backtest tooling are suitable for strategy exploration, but live-trading readiness requires additional exchange-level integration testing, reconciliation, monitoring, and operational controls.

## Disclaimer

This software is for research and educational use. Futures trading involves substantial risk, and backtest results do not predict future performance.
