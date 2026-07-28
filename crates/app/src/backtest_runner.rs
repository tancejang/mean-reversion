use std::collections::VecDeque;
use std::env;
use std::sync::Arc;

use adapters_binance::BinanceAdapter;
use anyhow::{Context, Result};
use chrono::{DateTime, Timelike, Utc};
use domain::anchors::AnchorEngine;
use domain::backtest::{conservative_maker_fill_check, FillModelConfig, FillOutcome};
use domain::config::AppConfig;
use domain::engine::{DecisionEngine, EngineDecision, EngineInput};
use domain::execution::{
    ioc_cap_price_from_mid, maker_priority_limit_price, should_use_ioc_extreme_mode,
};
use domain::percentile::{RollingPercentile, SideDistribution};
use domain::regime::{evaluate_regime, RegimeInput, RegimeThresholds};
use domain::risk::{round_down, stop_price_from_avwap_rule, RiskLockManager};
use domain::signal::evaluate_entry_signal;
use domain::state::CycleMachine;
use domain::traits::{JournalStore, MarketDataFeed, NotificationLevel, NotificationSink};
use domain::types::{
    BookTicker, CycleEvent, FeatureSnapshot, Kline, Layer, OrderEvent, Side, SignalDecision,
    Timeframe,
};
use notifier::{DiscordWebhookNotifier, NoopNotifier};
use storage::{ParquetExporter, PostgresJournalStore};
use tracing::info;
use uuid::Uuid;

use crate::indicators::{adx_series, atr_series, ema_series, slope_over_last};
use crate::sim::{finalize_cycle, SimPosition};

pub async fn validate_config(cfg: &AppConfig) -> Result<()> {
    cfg.strategy.validate()?;
    let _store = PostgresJournalStore::connect(&cfg.runtime.database_url).await?;
    Ok(())
}

pub async fn run(cfg: AppConfig, days: i64) -> Result<()> {
    let adapter = build_adapter(&cfg);
    let notifier = build_notifier(&cfg);
    let store = PostgresJournalStore::connect(&cfg.runtime.database_url).await?;

    notifier
        .notify(
            NotificationLevel::Info,
            "Backtest started",
            "Loading historical data",
        )
        .await
        .ok();

    let to = Utc::now();
    let from = to - chrono::Duration::days(days);
    let bars_5m = adapter
        .load_historical(&cfg.strategy.symbol, Timeframe::M5, from, to)
        .await
        .context("failed loading 5m bars")?;
    let bars_1h = adapter
        .load_historical(&cfg.strategy.symbol, Timeframe::H1, from, to)
        .await
        .unwrap_or_default();
    if bars_5m.len() < 300 {
        anyhow::bail!("insufficient 5m bars for backtest");
    }

    let funding_history = adapter
        .load_funding_history(&cfg.strategy.symbol, from, to)
        .await
        .unwrap_or_default();
    let mut funding_ptr = 0usize;
    let mut current_funding_rate = adapter
        .poll_funding_rate(&cfg.strategy.symbol)
        .await
        .unwrap_or(0.0);
    if let Some((_, rate)) = funding_history.first() {
        current_funding_rate = *rate;
    }
    let oi_history = adapter
        .poll_open_interest(&cfg.strategy.symbol, 5)
        .await
        .unwrap_or_default();

    let atr_5m = atr_series(&bars_5m, 14);
    let atr_1h = atr_series(&bars_1h, 14);
    let ema_1h = ema_series(&bars_1h.iter().map(|b| b.close).collect::<Vec<_>>(), 50);
    let adx_1h = adx_series(&bars_1h, 14);

    let mut h1_ptr = 0usize;
    let mut oi_ptr = 0usize;
    let mut current_adx = 20.0;
    let mut current_ema_abs = 0.0;
    let mut current_atr_1h = 0.0;

    let mut adx_roll = RollingPercentile::new(60 * 24);
    let mut ema_slope_roll = RollingPercentile::new(60 * 24);
    let mut atr_1h_roll = RollingPercentile::new(60 * 24);

    let mut atr_5m_roll = RollingPercentile::new(30 * 24 * 12);
    let mut volume_roll = RollingPercentile::new(30 * 24 * 12);
    let mut oi_delta_roll = RollingPercentile::new(30 * 24 * 12);
    let mut oi_values: VecDeque<f64> = VecDeque::with_capacity(8);

    let mut z1_dist = SideDistribution::new(30 * 24 * 12, cfg.strategy.min_side_samples);
    let mut z2_dist = SideDistribution::new(30 * 24 * 12, cfg.strategy.min_side_samples);
    let mut composite_dist = SideDistribution::new(30 * 24 * 12, cfg.strategy.min_side_samples);

    let mut anchor_engine = AnchorEngine::new();
    let mut cycle = CycleMachine::new();
    let mut risk_lock = RiskLockManager::new(cfg.risk.clone());
    let engine = DecisionEngine::new(cfg.strategy.clone(), cfg.risk.clone());
    let fill_cfg = FillModelConfig::default();

    let mut equity = env::var("BACKTEST_START_EQUITY")
        .ok()
        .and_then(|v| v.parse::<f64>().ok())
        .unwrap_or(10_000.0);
    let mut sim_pos: Option<SimPosition> = None;
    let mut cycle_events_for_export = Vec::new();
    let mut last_funding_applied_at: Option<DateTime<Utc>> = None;
    let mut diag = BacktestDiagnostics::default();

    for i in 100..(bars_5m.len() - 2) {
        diag.candles_evaluated += 1;
        let bar = &bars_5m[i];

        while h1_ptr + 1 < bars_1h.len() && bars_1h[h1_ptr + 1].close_time <= bar.close_time {
            h1_ptr += 1;
            if h1_ptr < adx_1h.len() {
                current_adx = adx_1h[h1_ptr];
            }
            if h1_ptr > 0 && h1_ptr < ema_1h.len() {
                current_ema_abs = (ema_1h[h1_ptr] - ema_1h[h1_ptr - 1]).abs();
            }
            if h1_ptr < atr_1h.len() {
                current_atr_1h = atr_1h[h1_ptr];
            }
            adx_roll.push(current_adx);
            ema_slope_roll.push(current_ema_abs);
            atr_1h_roll.push(current_atr_1h);
        }

        while oi_ptr + 1 < oi_history.len() && oi_history[oi_ptr + 1].0 <= bar.close_time {
            oi_ptr += 1;
            oi_values.push_back(oi_history[oi_ptr].1);
            if oi_values.len() > 8 {
                oi_values.pop_front();
            }
            if oi_values.len() >= 4 {
                let a = oi_values[oi_values.len() - 4];
                let b = oi_values[oi_values.len() - 1];
                if a > 0.0 {
                    oi_delta_roll.push(((b - a) / a) * 100.0);
                }
            }
        }
        while funding_ptr + 1 < funding_history.len()
            && funding_history[funding_ptr + 1].0 <= bar.close_time
        {
            funding_ptr += 1;
            current_funding_rate = funding_history[funding_ptr].1;
        }

        let latest_oi_delta = if oi_values.len() >= 4 {
            let a = oi_values[oi_values.len() - 4];
            let b = oi_values[oi_values.len() - 1];
            if a > 0.0 {
                ((b - a) / a) * 100.0
            } else {
                0.0
            }
        } else {
            0.0
        };

        let anchors = anchor_engine.update(bar);
        let atr = atr_5m[i].max(1e-6);
        let z1 = (bar.close - anchors.daily_vwap) / atr;
        let z2 = (bar.close - anchors.avwap_4h) / atr;
        let composite_z =
            (cfg.strategy.composite_weight_z1 * z1) + (cfg.strategy.composite_weight_z2 * z2);
        let long_samples_ready = z1_dist.side_sample_ready(Side::Long)
            && z2_dist.side_sample_ready(Side::Long)
            && composite_dist.side_sample_ready(Side::Long);
        let short_samples_ready = z1_dist.side_sample_ready(Side::Short)
            && z2_dist.side_sample_ready(Side::Short)
            && composite_dist.side_sample_ready(Side::Short);

        let feature = FeatureSnapshot {
            symbol: cfg.strategy.symbol.clone(),
            timestamp: bar.close_time,
            candle_index: i as u64,
            price: bar.close,
            atr_5m: atr,
            atr_5m_percentile: atr_5m_roll.percentile_rank(atr).unwrap_or(50.0),
            daily_vwap: anchors.daily_vwap,
            avwap_4h: anchors.avwap_4h,
            daily_vwap_slope_6: slope_over_last(&bars_5m, i, 6, |x| x.close),
            avwap_4h_slope_6: slope_over_last(&bars_5m, i, 6, |x| x.close),
            z1,
            z2,
            composite_z,
            z1_neg_tail_percentile: z1_dist.tail_percentile_for(Side::Long, z1).unwrap_or(0.0),
            z1_pos_tail_percentile: z1_dist.tail_percentile_for(Side::Short, z1).unwrap_or(0.0),
            z2_neg_tail_percentile: z2_dist.tail_percentile_for(Side::Long, z2).unwrap_or(0.0),
            z2_pos_tail_percentile: z2_dist.tail_percentile_for(Side::Short, z2).unwrap_or(0.0),
            composite_neg_tail_percentile: composite_dist
                .tail_percentile_for(Side::Long, composite_z)
                .unwrap_or(0.0),
            composite_pos_tail_percentile: composite_dist
                .tail_percentile_for(Side::Short, composite_z)
                .unwrap_or(0.0),
            long_side_samples_ready: long_samples_ready,
            short_side_samples_ready: short_samples_ready,
            distance_to_daily_vwap_pct: ((bar.close - anchors.daily_vwap).abs()
                / anchors.daily_vwap)
                * 100.0,
            volume_percentile: volume_roll.percentile_rank(bar.volume).unwrap_or(50.0),
            oi_delta_percentile: oi_delta_roll
                .percentile_rank(latest_oi_delta)
                .unwrap_or(50.0),
            funding_rate: current_funding_rate,
        };

        store.append_feature_snapshot(feature.clone()).await.ok();

        if let Some(pos) = sim_pos.as_ref() {
            let unrealized = pos.unrealized_pnl(feature.price);
            if unrealized.is_finite() {
                let _ = unrealized;
            }
        }

        if let Some(pos) = sim_pos.as_mut() {
            apply_funding_if_due(
                pos,
                &feature,
                current_funding_rate,
                &mut last_funding_applied_at,
                &store,
                &mut cycle_events_for_export,
            )
            .await;
            handle_exit_ladder(
                pos,
                &feature,
                bar,
                &mut cycle,
                &mut risk_lock,
                &mut equity,
                &store,
                &mut cycle_events_for_export,
                cfg.risk.maker_fee_bps,
                cfg.risk.taker_fee_bps,
            )
            .await?;
            if pos.quantity_open <= 1e-9 {
                sim_pos = None;
            }
        }

        if !risk_lock.can_trade(feature.timestamp) && sim_pos.is_none() {
            diag.risk_locked_skips += 1;
            atr_5m_roll.push(atr);
            volume_roll.push(bar.volume);
            z1_dist.push(z1);
            z2_dist.push(z2);
            composite_dist.push(composite_z);
            continue;
        }

        let adx_pct = adx_roll.percentile_rank(current_adx).unwrap_or(20.0);
        let ema_pct = ema_slope_roll
            .percentile_rank(current_ema_abs)
            .unwrap_or(20.0);
        let atr1h_pct = atr_1h_roll.percentile_rank(current_atr_1h).unwrap_or(50.0);

        let regime = evaluate_regime(
            &RegimeInput {
                adx_percentile_1h: adx_pct,
                abs_ema_slope_percentile_1h: ema_pct,
                atr_percentile_1h: atr1h_pct,
                funding_rate: current_funding_rate,
                atr_percentile_5m: feature.atr_5m_percentile,
            },
            &RegimeThresholds {
                adx_percentile_max: cfg.strategy.adx_percentile_max,
                ema_slope_percentile_max: cfg.strategy.ema_slope_percentile_max,
                atr_1h_percentile_min: cfg.strategy.atr_1h_percentile_min,
                atr_1h_percentile_max: cfg.strategy.atr_1h_percentile_max,
                funding_min: cfg.strategy.funding_min,
                funding_max: cfg.strategy.funding_max,
                atr_5m_percentile_max: cfg.strategy.atr_5m_percentile_max,
            },
        );
        if regime.trading_allowed {
            diag.regime_pass += 1;
        } else {
            if !regime.adx_ok {
                diag.regime_fail_adx += 1;
            }
            if !regime.ema_slope_ok {
                diag.regime_fail_ema += 1;
            }
            if !regime.atr_1h_ok {
                diag.regime_fail_atr1h += 1;
            }
            if !regime.funding_ok {
                diag.regime_fail_funding += 1;
            }
            if !regime.atr_5m_ok {
                diag.regime_fail_atr5m += 1;
            }
        }
        let raw_signal = evaluate_entry_signal(&feature, true, &cfg.strategy, cfg.risk.maker_fee_bps);
        match raw_signal {
            SignalDecision::Long => diag.signal_long_raw += 1,
            SignalDecision::Short => diag.signal_short_raw += 1,
            SignalDecision::None => {}
        }
        let gated_signal = evaluate_entry_signal(
            &feature,
            regime.trading_allowed,
            &cfg.strategy,
            cfg.risk.maker_fee_bps,
        );
        match gated_signal {
            SignalDecision::Long => diag.signal_long += 1,
            SignalDecision::Short => diag.signal_short += 1,
            SignalDecision::None => {}
        }
        if !regime.trading_allowed
            && matches!(raw_signal, SignalDecision::Long | SignalDecision::Short)
            && matches!(gated_signal, SignalDecision::None)
        {
            diag.signals_blocked_by_regime += 1;
        }

        let stop_abs = if let Some(side) = cycle.side {
            composite_dist
                .threshold_abs_for(side, cfg.strategy.hard_stop_trigger_pct)
                .unwrap_or(4.0)
        } else {
            4.0
        };

        let mut preview_cycle = cycle.clone();
        match engine.decide(
            &EngineInput {
                feature: feature.clone(),
                regime,
                account_equity: equity,
                filters: cfg.runtime.exchange_filters.clone(),
                composite_stop_abs_threshold: stop_abs,
            },
            &mut preview_cycle,
        )? {
            EngineDecision::NoAction => {}
            EngineDecision::Exit { reason } => {
                diag.exit_decisions += 1;
                if let Some(pos) = sim_pos.as_mut() {
                    pos.close_qty(
                        pos.quantity_open,
                        feature.price,
                        cfg.risk.taker_fee_bps / 10_000.0,
                    );
                    let closed =
                        finalize_cycle(pos, feature.timestamp, &reason, &mut cycle, &mut equity);
                    risk_lock.on_cycle_closed(closed.timestamp, closed.pnl_pct);
                    record_cycle_close(&store, &mut cycle_events_for_export, closed).await;
                    sim_pos = None;
                }
            }
            EngineDecision::Enter {
                side,
                layer,
                stop_price,
            } => {
                diag.enter_decisions += 1;
                let side_tail = if side == Side::Long {
                    feature.composite_neg_tail_percentile
                } else {
                    feature.composite_pos_tail_percentile
                };
                let ticker = BookTicker {
                    symbol: cfg.strategy.symbol.clone(),
                    bid_price: feature.price * 0.99999,
                    ask_price: feature.price * 1.00001,
                    timestamp: feature.timestamp,
                };
                let ioc =
                    should_use_ioc_extreme_mode(side_tail, cfg.strategy.extreme_ioc_trigger_pct);
                let order_price = if ioc {
                    ioc_cap_price_from_mid(&ticker, side, 5.0)
                } else {
                    maker_priority_limit_price(&ticker, side, 1.0)
                };
                let filled = simulate_and_apply_fill(
                    &bars_5m,
                    i,
                    side,
                    layer.layer,
                    layer.quantity,
                    order_price,
                    stop_price,
                    ioc,
                    &fill_cfg,
                    &cfg,
                    &mut cycle,
                    &store,
                    &mut sim_pos,
                    &mut cycle_events_for_export,
                    equity,
                )
                .await?;
                if filled {
                    diag.filled_orders += 1;
                } else {
                    diag.unfilled_orders += 1;
                }
            }
            EngineDecision::AddLayer { side, layer } => {
                diag.add_decisions += 1;
                let ticker = BookTicker {
                    symbol: cfg.strategy.symbol.clone(),
                    bid_price: feature.price * 0.99999,
                    ask_price: feature.price * 1.00001,
                    timestamp: feature.timestamp,
                };
                let order_price = maker_priority_limit_price(&ticker, side, 1.0);
                let stop_price = stop_price_from_avwap_rule(side, feature.avwap_4h, feature.atr_5m);
                let filled = simulate_and_apply_fill(
                    &bars_5m,
                    i,
                    side,
                    layer.layer,
                    layer.quantity,
                    order_price,
                    stop_price,
                    false,
                    &fill_cfg,
                    &cfg,
                    &mut cycle,
                    &store,
                    &mut sim_pos,
                    &mut cycle_events_for_export,
                    equity,
                )
                .await?;
                if filled {
                    diag.filled_orders += 1;
                } else {
                    diag.unfilled_orders += 1;
                }
            }
        }

        atr_5m_roll.push(atr);
        volume_roll.push(bar.volume);
        z1_dist.push(z1);
        z2_dist.push(z2);
        composite_dist.push(composite_z);
    }

    let parquet_path = format!(
        "{}/backtest_cycle_events_{}.parquet",
        cfg.runtime.parquet_dir,
        Utc::now().timestamp()
    );
    ParquetExporter::export_cycle_events(parquet_path, &cycle_events_for_export)?;

    info!("backtest completed. final equity={:.2}", equity);
    info!(
        "backtest diagnostics candles={} regime_pass={} regime_fail_adx={} regime_fail_ema={} regime_fail_atr1h={} regime_fail_funding={} regime_fail_atr5m={} signal_long_raw={} signal_short_raw={} signal_long={} signal_short={} signals_blocked_by_regime={} enter_decisions={} add_decisions={} exit_decisions={} filled_orders={} unfilled_orders={} risk_locked_skips={}",
        diag.candles_evaluated,
        diag.regime_pass,
        diag.regime_fail_adx,
        diag.regime_fail_ema,
        diag.regime_fail_atr1h,
        diag.regime_fail_funding,
        diag.regime_fail_atr5m,
        diag.signal_long_raw,
        diag.signal_short_raw,
        diag.signal_long,
        diag.signal_short,
        diag.signals_blocked_by_regime,
        diag.enter_decisions,
        diag.add_decisions,
        diag.exit_decisions,
        diag.filled_orders,
        diag.unfilled_orders,
        diag.risk_locked_skips
    );
    notifier
        .notify(
            NotificationLevel::Info,
            "Backtest finished",
            &format!("Final equity: {:.2}", equity),
        )
        .await
        .ok();
    Ok(())
}

async fn simulate_and_apply_fill(
    bars_5m: &[Kline],
    idx: usize,
    side: Side,
    layer: Layer,
    quantity: f64,
    price: f64,
    stop_price: f64,
    ioc: bool,
    fill_cfg: &FillModelConfig,
    cfg: &AppConfig,
    cycle: &mut CycleMachine,
    store: &PostgresJournalStore,
    sim_pos: &mut Option<SimPosition>,
    export_events: &mut Vec<CycleEvent>,
    equity: f64,
) -> Result<bool> {
    let mut outcome;
    let mut fill_ts = bars_5m[idx + 1].close_time;
    let mut fill_bar_idx = idx + 1;
    if ioc {
        outcome = FillOutcome::Filled;
    } else {
        outcome = conservative_maker_fill_check(side, price, &bars_5m[idx + 1], fill_cfg, 1, 2);
        if outcome == FillOutcome::Pending {
            outcome = conservative_maker_fill_check(side, price, &bars_5m[idx + 2], fill_cfg, 2, 2);
            fill_ts = bars_5m[idx + 2].close_time;
            fill_bar_idx = idx + 2;
        }
    }
    if outcome != FillOutcome::Filled {
        return Ok(false);
    }
    let cap_qty_raw = bars_5m[fill_bar_idx].volume * fill_cfg.max_participation_rate;
    let fill_qty = round_down(
        quantity.min(cap_qty_raw),
        cfg.runtime.exchange_filters.step_size,
    );
    if fill_qty <= 0.0 || (fill_qty * price) < cfg.runtime.exchange_filters.min_notional {
        return Ok(false);
    }

    let fee_rate = if ioc {
        cfg.risk.taker_fee_bps / 10_000.0
    } else {
        cfg.risk.maker_fee_bps / 10_000.0
    };
    let fee_paid = fill_qty * price * fee_rate;

    store
        .append_order_event(OrderEvent {
            id: Uuid::new_v4().to_string(),
            timestamp: fill_ts,
            symbol: cfg.strategy.symbol.clone(),
            order_id: Uuid::new_v4().to_string(),
            event_type: if ioc {
                "ioc_filled".to_string()
            } else {
                "maker_filled".to_string()
            },
            side,
            quantity: fill_qty,
            price,
            maker: !ioc,
            fee_paid,
        })
        .await
        .ok();

    if let Some(pos) = sim_pos.as_mut() {
        pos.add_fill(fill_qty, price, fee_paid);
    } else {
        *sim_pos = Some(SimPosition::new(
            side, fill_qty, price, stop_price, fee_paid, equity,
        ));
    }
    let fill_candle_index = fill_bar_idx as u64;
    match layer {
        Layer::L1 => {
            if cycle.can_open_cycle() {
                cycle.open_cycle(side, fill_candle_index)?;
            }
        }
        Layer::L2 | Layer::L3 => {
            if cycle.can_add_layer(layer, fill_candle_index) {
                cycle.add_layer(layer, fill_candle_index)?;
            }
        }
    }

    let event = CycleEvent {
        id: Uuid::new_v4().to_string(),
        symbol: cfg.strategy.symbol.clone(),
        timestamp: fill_ts,
        event_type: "layer_filled".to_string(),
        side: Some(side),
        layer: Some(layer),
        message: format!("filled qty={fill_qty} price={price} ioc={ioc}"),
        realized_r: None,
    };
    store.append_cycle_event(event.clone()).await.ok();
    export_events.push(event);
    Ok(true)
}

async fn handle_exit_ladder(
    pos: &mut SimPosition,
    feature: &FeatureSnapshot,
    bar: &Kline,
    cycle: &mut CycleMachine,
    risk_lock: &mut RiskLockManager,
    equity: &mut f64,
    store: &PostgresJournalStore,
    export_events: &mut Vec<CycleEvent>,
    maker_fee_bps: f64,
    taker_fee_bps: f64,
) -> Result<()> {
    let mid = (feature.daily_vwap + feature.avwap_4h) / 2.0;
    let fee_rate = maker_fee_bps / 10_000.0;
    let stop_fee_rate = taker_fee_bps / 10_000.0;

    let stop_hit = match pos.side {
        Side::Long => bar.low <= pos.stop_price,
        Side::Short => bar.high >= pos.stop_price,
    };
    if stop_hit {
        pos.close_qty(pos.quantity_open, pos.stop_price, stop_fee_rate);
        let closed = finalize_cycle(pos, feature.timestamp, "hard_stop", cycle, equity);
        risk_lock.on_cycle_closed(closed.timestamp, closed.pnl_pct);
        record_cycle_close(store, export_events, closed).await;
        return Ok(());
    }

    if !pos.exited_70 {
        let hit = match pos.side {
            Side::Long => bar.high >= feature.daily_vwap,
            Side::Short => bar.low <= feature.daily_vwap,
        };
        if hit {
            let qty = pos.quantity_open * 0.70;
            pos.close_qty(qty, feature.daily_vwap, fee_rate);
            pos.exited_70 = true;
        }
    }

    if !pos.exited_20 {
        let hit = match pos.side {
            Side::Long => bar.high >= mid,
            Side::Short => bar.low <= mid,
        };
        if hit {
            let qty = pos.quantity_open * 0.6666666667;
            pos.close_qty(qty, mid, fee_rate);
            pos.exited_20 = true;
            pos.peak_or_trough = feature.price;
        }
    }

    if pos.exited_20 && pos.quantity_open > 0.0 {
        match pos.side {
            Side::Long => {
                pos.peak_or_trough = pos.peak_or_trough.max(bar.high);
                let trail = pos.peak_or_trough - (0.8 * feature.atr_5m);
                pos.trail_stop = Some(trail);
                if bar.low <= trail || feature.composite_z >= 0.0 {
                    pos.close_qty(pos.quantity_open, trail.max(feature.price), fee_rate);
                }
            }
            Side::Short => {
                pos.peak_or_trough = pos.peak_or_trough.min(bar.low);
                let trail = pos.peak_or_trough + (0.8 * feature.atr_5m);
                pos.trail_stop = Some(trail);
                if bar.high >= trail || feature.composite_z <= 0.0 {
                    pos.close_qty(pos.quantity_open, trail.min(feature.price), fee_rate);
                }
            }
        }
    }

    if pos.quantity_open <= 1e-9 {
        let closed = finalize_cycle(
            pos,
            feature.timestamp,
            "exit_ladder_complete",
            cycle,
            equity,
        );
        risk_lock.on_cycle_closed(closed.timestamp, closed.pnl_pct);
        record_cycle_close(store, export_events, closed).await;
    }
    Ok(())
}

async fn record_cycle_close(
    store: &PostgresJournalStore,
    export_events: &mut Vec<CycleEvent>,
    closed: crate::sim::CycleClose,
) {
    let event = CycleEvent {
        id: Uuid::new_v4().to_string(),
        symbol: "BTCUSDT".to_string(),
        timestamp: closed.timestamp,
        event_type: "cycle_closed".to_string(),
        side: Some(closed.side),
        layer: None,
        message: closed.reason,
        realized_r: Some(closed.realized_r),
    };
    store.append_cycle_event(event.clone()).await.ok();
    export_events.push(event);
}

async fn apply_funding_if_due(
    pos: &mut SimPosition,
    feature: &FeatureSnapshot,
    funding_rate: f64,
    last_applied: &mut Option<DateTime<Utc>>,
    store: &PostgresJournalStore,
    export_events: &mut Vec<CycleEvent>,
) {
    if !is_funding_timestamp(feature.timestamp) {
        return;
    }
    if last_applied.is_some_and(|ts| ts == feature.timestamp) {
        return;
    }
    let cash = pos.apply_funding(funding_rate, feature.price);
    *last_applied = Some(feature.timestamp);
    if cash.abs() <= 1e-9 {
        return;
    }
    let event = CycleEvent {
        id: Uuid::new_v4().to_string(),
        symbol: feature.symbol.clone(),
        timestamp: feature.timestamp,
        event_type: "funding_applied".to_string(),
        side: Some(pos.side),
        layer: None,
        message: format!("funding_rate={funding_rate:.8} funding_cash={cash:.6}"),
        realized_r: None,
    };
    store.append_cycle_event(event.clone()).await.ok();
    export_events.push(event);
}

fn is_funding_timestamp(ts: DateTime<Utc>) -> bool {
    ts.minute() == 0 && ts.second() == 0 && (ts.hour() % 8 == 0)
}

fn build_adapter(cfg: &AppConfig) -> BinanceAdapter {
    BinanceAdapter::new(
        cfg.runtime.binance_base_url.clone(),
        cfg.runtime.binance_ws_base_url.clone(),
        env::var("BINANCE_API_KEY").ok(),
        env::var("BINANCE_API_SECRET").ok(),
        cfg.strategy.symbol.clone(),
    )
}

#[derive(Debug, Default)]
struct BacktestDiagnostics {
    candles_evaluated: u64,
    regime_pass: u64,
    regime_fail_adx: u64,
    regime_fail_ema: u64,
    regime_fail_atr1h: u64,
    regime_fail_funding: u64,
    regime_fail_atr5m: u64,
    signal_long_raw: u64,
    signal_short_raw: u64,
    signal_long: u64,
    signal_short: u64,
    signals_blocked_by_regime: u64,
    enter_decisions: u64,
    add_decisions: u64,
    exit_decisions: u64,
    filled_orders: u64,
    unfilled_orders: u64,
    risk_locked_skips: u64,
}

fn build_notifier(cfg: &AppConfig) -> Arc<dyn NotificationSink> {
    if let Some(url) = &cfg.runtime.discord_webhook_url {
        Arc::new(DiscordWebhookNotifier::new(url.clone()))
    } else {
        Arc::new(NoopNotifier)
    }
}
