use std::collections::{HashMap, HashSet, VecDeque};
use std::env;
use std::sync::Arc;

use adapters_binance::{BinanceAdapter, UserFillEvent};
use anyhow::{bail, Result};
use chrono::{Duration, Utc};
use domain::anchors::AnchorEngine;
use domain::config::AppConfig;
use domain::engine::{DecisionEngine, EngineDecision, EngineInput};
use domain::execution::{
    ioc_cap_price_from_mid, maker_priority_limit_price, should_use_ioc_extreme_mode,
};
use domain::percentile::{RollingPercentile, SideDistribution};
use domain::regime::{evaluate_regime, RegimeInput, RegimeThresholds};
use domain::risk::{
    round_down, stop_price_from_avwap_rule, tighten_stop_no_widen, RiskLockManager,
};
use domain::state::CycleMachine;
use domain::traits::{
    ExecutionVenue, JournalStore, MarketDataFeed, NotificationLevel, NotificationSink,
};
use domain::types::{
    BookTicker, CycleState, FeatureSnapshot, Kline, Layer, OrderEvent, OrderRequest, RiskEvent,
    Side, Timeframe,
};
use notifier::{DiscordWebhookNotifier, NoopNotifier};
use serde::{Deserialize, Serialize};
use storage::PostgresJournalStore;
use tokio::time::MissedTickBehavior;
use tracing::{info, warn};
use uuid::Uuid;

use crate::indicators::{adx_series, atr_series, ema_series};

const MAX_5M_BARS: usize = 30 * 24 * 12 + 500;
const MAX_1H_BARS: usize = 60 * 24 + 500;

#[derive(Debug, Clone)]
struct PendingOrder {
    order_id: String,
    side: Side,
    layer: Layer,
    decision_candle_index: u64,
    cancel_after_candle_index: u64,
    cancel_requested: bool,
    state_applied: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
enum ExitOrderKind {
    HardExit,
    Tp70,
    Tp20,
    FinalTrail,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ExitLadderState {
    active: bool,
    side: Option<Side>,
    baseline_qty: f64,
    tp1_done: bool,
    tp2_done: bool,
    peak_or_trough: Option<f64>,
    trail_stop: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistedLiveState {
    cycle_state: CycleState,
    cycle_side: Option<Side>,
    cycle_last_layer_candle_index: Option<u64>,
    exit_ladder: ExitLadderState,
    active_stop: Option<ActiveStopOrder>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ActiveStopOrder {
    order_id: String,
    stop_price: f64,
    close_side: Side,
}

impl Default for ExitLadderState {
    fn default() -> Self {
        Self {
            active: false,
            side: None,
            baseline_qty: 0.0,
            tp1_done: false,
            tp2_done: false,
            peak_or_trough: None,
            trail_stop: None,
        }
    }
}

pub async fn run(cfg: AppConfig) -> Result<()> {
    let adapter = build_adapter(&cfg);
    let leverage_target = parse_target_leverage(cfg.risk.leverage_cap)?;
    adapter
        .enforce_isolated_margin_and_leverage(&cfg.strategy.symbol, leverage_target)
        .await
        .map_err(|e| anyhow::anyhow!("startup margin/leverage enforcement failed: {e}"))?;
    let store = PostgresJournalStore::connect(&cfg.runtime.database_url).await?;
    let notifier = build_notifier(&cfg);
    notifier
        .notify(
            NotificationLevel::Info,
            "Live runner started",
            "Bot is online (websocket mode)",
        )
        .await
        .ok();

    let now = Utc::now();
    let mut bars_5m = adapter
        .load_historical(
            &cfg.strategy.symbol,
            Timeframe::M5,
            now - Duration::days(35),
            now,
        )
        .await
        .unwrap_or_default();
    let mut bars_1h = adapter
        .load_historical(
            &cfg.strategy.symbol,
            Timeframe::H1,
            now - Duration::days(70),
            now,
        )
        .await
        .unwrap_or_default();

    if bars_5m.len() < 300 || bars_1h.len() < 100 {
        bail!("insufficient preload history for live mode");
    }
    trim_front(&mut bars_5m, MAX_5M_BARS);
    trim_front(&mut bars_1h, MAX_1H_BARS);

    let engine = DecisionEngine::new(cfg.strategy.clone(), cfg.risk.clone());
    let mut cycle = CycleMachine::new();
    let mut risk_lock = RiskLockManager::new(cfg.risk.clone());

    let mut anchor_engine = AnchorEngine::new();
    let mut daily_vwap_series: Vec<f64> = Vec::with_capacity(bars_5m.len());
    let mut avwap_4h_series: Vec<f64> = Vec::with_capacity(bars_5m.len());

    let mut z1_dist = SideDistribution::new(30 * 24 * 12, cfg.strategy.min_side_samples);
    let mut z2_dist = SideDistribution::new(30 * 24 * 12, cfg.strategy.min_side_samples);
    let mut comp_dist = SideDistribution::new(30 * 24 * 12, cfg.strategy.min_side_samples);
    let mut atr_5m_roll = RollingPercentile::new(30 * 24 * 12);
    let mut volume_roll = RollingPercentile::new(30 * 24 * 12);

    seed_5m_state(
        &cfg,
        &bars_5m,
        &mut anchor_engine,
        &mut daily_vwap_series,
        &mut avwap_4h_series,
        &mut z1_dist,
        &mut z2_dist,
        &mut comp_dist,
        &mut atr_5m_roll,
        &mut volume_roll,
    );

    let mut adx_roll = RollingPercentile::new(60 * 24);
    let mut ema_slope_roll = RollingPercentile::new(60 * 24);
    let mut atr_1h_roll = RollingPercentile::new(60 * 24);
    let (mut current_adx, mut current_ema_abs, mut current_atr_1h) = seed_1h_state(
        &bars_1h,
        &mut adx_roll,
        &mut ema_slope_roll,
        &mut atr_1h_roll,
    );

    let mut oi_delta_roll = RollingPercentile::new(30 * 24 * 12);
    let mut oi_values: VecDeque<f64> = VecDeque::with_capacity(8);
    let mut latest_oi_percentile = 50.0;
    let mut last_oi_refresh = now - Duration::minutes(10);
    refresh_oi_state(
        &adapter,
        &cfg,
        &mut oi_values,
        &mut oi_delta_roll,
        &mut latest_oi_percentile,
    )
    .await;

    let mut funding_rate = adapter
        .poll_funding_rate(&cfg.strategy.symbol)
        .await
        .unwrap_or(0.0);
    let mut last_funding_refresh = now;

    let mut latest_book: Option<BookTicker> = None;
    let mut latest_candle_index = bars_5m
        .last()
        .map(|b| b.close_time.timestamp() as u64)
        .unwrap_or(0);
    let mut pending_orders: Vec<PendingOrder> = Vec::new();
    let mut pending_exit_order_ids: HashSet<String> = HashSet::new();
    let mut pending_exit_order_kinds: HashMap<String, ExitOrderKind> = HashMap::new();
    let mut exit_ladder = ExitLadderState::default();
    let mut active_stop: Option<ActiveStopOrder> = None;
    let state_key = format!("live_state_{}", cfg.strategy.symbol);
    let stale_timeout = Duration::seconds(cfg.runtime.stale_data_timeout_secs.max(15));
    let mut last_market_data_event = Utc::now();
    let mut stale_watchdog = tokio::time::interval(std::time::Duration::from_secs(1));
    stale_watchdog.set_missed_tick_behavior(MissedTickBehavior::Delay);

    if let Some(saved_payload) = store.load_runtime_state(&state_key).await? {
        if let Ok(saved) = serde_json::from_value::<PersistedLiveState>(saved_payload) {
            cycle.state = saved.cycle_state;
            cycle.side = saved.cycle_side;
            cycle.last_layer_candle_index = saved.cycle_last_layer_candle_index;
            exit_ladder = saved.exit_ladder;
            active_stop = saved.active_stop;
            info!(
                "restored live runtime state: cycle={:?} side={:?}",
                cycle.state, cycle.side
            );
        } else {
            warn!("failed decoding saved runtime state; starting with defaults");
        }
    }

    let mut rx_5m = adapter.stream_5m_klines(&cfg.strategy.symbol).await?;
    let mut rx_1h = adapter.stream_1h_klines(&cfg.strategy.symbol).await?;
    let mut rx_book = adapter.stream_book_ticker(&cfg.strategy.symbol).await?;
    let mut rx_fills = adapter.stream_user_fills().await?;

    info!(
        "live websocket subscriptions established for {}",
        cfg.strategy.symbol
    );

    loop {
        tokio::select! {
            _ = stale_watchdog.tick() => {
                if Utc::now() - last_market_data_event > stale_timeout {
                    return emergency_flatten_and_halt(
                        &cfg,
                        &adapter,
                        &store,
                        notifier.clone(),
                        &format!(
                            "market data stale for {} seconds",
                            (Utc::now() - last_market_data_event).num_seconds()
                        ),
                        latest_book.as_ref(),
                        &mut cycle,
                        &mut pending_orders,
                        &mut pending_exit_order_ids,
                        &mut pending_exit_order_kinds,
                        &mut exit_ladder,
                        &mut active_stop,
                        &state_key,
                    ).await;
                }
            }
            Some(ticker) = rx_book.recv() => {
                latest_book = Some(ticker);
                last_market_data_event = Utc::now();
            }
            Some(fill) = rx_fills.recv() => {
                handle_fill_update(
                    &cfg,
                    &fill,
                    &adapter,
                    &store,
                    &mut cycle,
                    &mut pending_orders,
                    &mut pending_exit_order_ids,
                    &mut pending_exit_order_kinds,
                    &mut exit_ladder,
                    &mut active_stop,
                    &state_key,
                    latest_candle_index,
                ).await;
            }
            Some(bar_1h) = rx_1h.recv() => {
                if push_unique_bar(&mut bars_1h, bar_1h, MAX_1H_BARS) {
                    let metrics = update_h1_metrics(&bars_1h);
                    current_adx = metrics.0;
                    current_ema_abs = metrics.1;
                    current_atr_1h = metrics.2;
                    adx_roll.push(current_adx);
                    ema_slope_roll.push(current_ema_abs);
                    atr_1h_roll.push(current_atr_1h);
                }
                last_market_data_event = Utc::now();
            }
            Some(bar_5m) = rx_5m.recv() => {
                if !push_unique_bar(&mut bars_5m, bar_5m, MAX_5M_BARS) {
                    continue;
                }
                last_market_data_event = Utc::now();
                let bar = bars_5m.last().cloned();
                let Some(bar) = bar else {
                    continue;
                };
                latest_candle_index = bar.close_time.timestamp() as u64;

                if bar.close_time - last_funding_refresh >= Duration::minutes(5) {
                    funding_rate = adapter
                        .poll_funding_rate(&cfg.strategy.symbol)
                        .await
                        .unwrap_or(funding_rate);
                    last_funding_refresh = bar.close_time;
                }
                if bar.close_time - last_oi_refresh >= Duration::minutes(5) {
                    refresh_oi_state(
                        &adapter,
                        &cfg,
                        &mut oi_values,
                        &mut oi_delta_roll,
                        &mut latest_oi_percentile,
                    )
                    .await;
                    last_oi_refresh = bar.close_time;
                }

                let anchors = anchor_engine.update(&bar);
                daily_vwap_series.push(anchors.daily_vwap);
                avwap_4h_series.push(anchors.avwap_4h);
                trim_front(&mut daily_vwap_series, MAX_5M_BARS);
                trim_front(&mut avwap_4h_series, MAX_5M_BARS);

                let atr_5m = atr_series(&bars_5m, 14);
                let atr_value = *atr_5m.last().unwrap_or(&1.0);
                let atr_safe = atr_value.max(1e-6);

                let z1 = (bar.close - anchors.daily_vwap) / atr_safe;
                let z2 = (bar.close - anchors.avwap_4h) / atr_safe;
                let composite_z =
                    (cfg.strategy.composite_weight_z1 * z1) + (cfg.strategy.composite_weight_z2 * z2);

                let atr_5m_pct = atr_5m_roll.percentile_rank(atr_value).unwrap_or(50.0);
                let volume_pct = volume_roll.percentile_rank(bar.volume).unwrap_or(50.0);

                let adx_pct = adx_roll.percentile_rank(current_adx).unwrap_or(50.0);
                let ema_pct = ema_slope_roll.percentile_rank(current_ema_abs).unwrap_or(50.0);
                let atr_1h_pct = atr_1h_roll.percentile_rank(current_atr_1h).unwrap_or(50.0);

                let regime = evaluate_regime(
                    &RegimeInput {
                        adx_percentile_1h: adx_pct,
                        abs_ema_slope_percentile_1h: ema_pct,
                        atr_percentile_1h: atr_1h_pct,
                        funding_rate,
                        atr_percentile_5m: atr_5m_pct,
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

                let daily_slope = slope_from_values(&daily_vwap_series, 6);
                let avwap_slope = slope_from_values(&avwap_4h_series, 6);
                let long_samples_ready = z1_dist.side_sample_ready(Side::Long)
                    && z2_dist.side_sample_ready(Side::Long)
                    && comp_dist.side_sample_ready(Side::Long);
                let short_samples_ready = z1_dist.side_sample_ready(Side::Short)
                    && z2_dist.side_sample_ready(Side::Short)
                    && comp_dist.side_sample_ready(Side::Short);

                let feature = FeatureSnapshot {
                    symbol: cfg.strategy.symbol.clone(),
                    timestamp: bar.close_time,
                    candle_index: bar.close_time.timestamp() as u64,
                    price: bar.close,
                    atr_5m: atr_value,
                    atr_5m_percentile: atr_5m_pct,
                    daily_vwap: anchors.daily_vwap,
                    avwap_4h: anchors.avwap_4h,
                    daily_vwap_slope_6: daily_slope,
                    avwap_4h_slope_6: avwap_slope,
                    z1,
                    z2,
                    composite_z,
                    z1_neg_tail_percentile: z1_dist.tail_percentile_for(Side::Long, z1).unwrap_or(0.0),
                    z1_pos_tail_percentile: z1_dist.tail_percentile_for(Side::Short, z1).unwrap_or(0.0),
                    z2_neg_tail_percentile: z2_dist.tail_percentile_for(Side::Long, z2).unwrap_or(0.0),
                    z2_pos_tail_percentile: z2_dist.tail_percentile_for(Side::Short, z2).unwrap_or(0.0),
                    composite_neg_tail_percentile: comp_dist.tail_percentile_for(Side::Long, composite_z).unwrap_or(0.0),
                    composite_pos_tail_percentile: comp_dist.tail_percentile_for(Side::Short, composite_z).unwrap_or(0.0),
                    long_side_samples_ready: long_samples_ready,
                    short_side_samples_ready: short_samples_ready,
                    distance_to_daily_vwap_pct: ((bar.close - anchors.daily_vwap).abs() / anchors.daily_vwap) * 100.0,
                    volume_percentile: volume_pct,
                    oi_delta_percentile: latest_oi_percentile,
                    funding_rate,
                };

                store.append_feature_snapshot(feature.clone()).await.ok();

                let can_trade_now = risk_lock.can_trade(feature.timestamp);
                if !can_trade_now && cycle.can_open_cycle() {
                    atr_5m_roll.push(atr_value);
                    volume_roll.push(bar.volume);
                    z1_dist.push(z1);
                    z2_dist.push(z2);
                    comp_dist.push(composite_z);
                    continue;
                }

                for pending in pending_orders.iter_mut() {
                    if !pending.cancel_requested
                        && feature.candle_index >= pending.cancel_after_candle_index
                    {
                        if let Err(e) = adapter.cancel(&pending.order_id).await {
                            warn!(
                                "failed canceling stale order {} at candle {}: {}",
                                pending.order_id, feature.candle_index, e
                            );
                        } else {
                            pending.cancel_requested = true;
                            info!(
                                "cancel requested for stale order {} at candle {}",
                                pending.order_id, feature.candle_index
                            );
                        }
                    }
                }

                maybe_place_exit_ladder_orders(
                    &cfg,
                    &adapter,
                    &store,
                    &feature,
                    &bar,
                    latest_book.as_ref(),
                    &mut cycle,
                    &mut pending_orders,
                    &mut pending_exit_order_ids,
                    &mut pending_exit_order_kinds,
                    &mut exit_ladder,
                )
                .await?;

                if let Err(e) = maintain_exchange_hard_stop(
                    &cfg,
                    &adapter,
                    &feature,
                    &mut cycle,
                    &mut active_stop,
                )
                .await
                {
                    return emergency_flatten_and_halt(
                        &cfg,
                        &adapter,
                        &store,
                        notifier.clone(),
                        &format!("hard-stop maintenance failed: {e}"),
                        latest_book.as_ref(),
                        &mut cycle,
                        &mut pending_orders,
                        &mut pending_exit_order_ids,
                        &mut pending_exit_order_kinds,
                        &mut exit_ladder,
                        &mut active_stop,
                        &state_key,
                    )
                    .await;
                }

                let equity = adapter.fetch_account_equity().await.unwrap_or(0.0);
                let stop_abs = if let Some(side) = cycle.side {
                    comp_dist
                        .threshold_abs_for(side, cfg.strategy.hard_stop_trigger_pct)
                        .unwrap_or(4.0)
                } else {
                    4.0
                };

                let mut preview_cycle = cycle.clone();
                let decision = engine.decide(
                    &EngineInput {
                        feature: feature.clone(),
                        regime,
                        account_equity: equity,
                        filters: cfg.runtime.exchange_filters.clone(),
                        composite_stop_abs_threshold: stop_abs,
                    },
                    &mut preview_cycle,
                )?;

                match decision {
                    EngineDecision::NoAction => {}
                    EngineDecision::Exit { reason } => {
                        notifier
                            .notify(NotificationLevel::Warn, "Exit signal", &reason)
                            .await
                            .ok();
                        for pending in pending_orders.iter_mut() {
                            if !pending.cancel_requested {
                                if let Err(e) = adapter.cancel(&pending.order_id).await {
                                    warn!(
                                        "failed canceling entry/add order {} on exit signal: {}",
                                        pending.order_id, e
                                    );
                                } else {
                                    pending.cancel_requested = true;
                                }
                            }
                        }

                        if pending_exit_order_ids.is_empty() {
                            if let Some(position) =
                                adapter.fetch_position(&cfg.strategy.symbol).await?
                            {
                                let close_side = position.side.opposite();
                                let book = latest_book.clone().unwrap_or(BookTicker {
                                    symbol: cfg.strategy.symbol.clone(),
                                    bid_price: feature.price * 0.99999,
                                    ask_price: feature.price * 1.00001,
                                    timestamp: feature.timestamp,
                                });
                                let close_price = ioc_cap_price_from_mid(&book, close_side, 5.0);
                                let req = OrderRequest {
                                    symbol: cfg.strategy.symbol.clone(),
                                    side: close_side,
                                    quantity: position.quantity,
                                    price: close_price,
                                };
                                let qty = quantize_exit_qty(
                                    req.quantity,
                                    req.price,
                                    cfg.runtime.exchange_filters.step_size,
                                    cfg.runtime.exchange_filters.min_notional,
                                );
                                if qty > 0.0 {
                                    place_exit_order(
                                        &cfg,
                                        &adapter,
                                        &store,
                                        &feature,
                                        &mut pending_exit_order_ids,
                                        &mut pending_exit_order_kinds,
                                        close_side,
                                        qty,
                                        close_price,
                                        ExitOrderKind::HardExit,
                                    )
                                    .await?;
                                }
                            } else {
                                cycle.close_cycle();
                                pending_orders.clear();
                                pending_exit_order_ids.clear();
                                pending_exit_order_kinds.clear();
                                exit_ladder = ExitLadderState::default();
                            }
                        }
                    }
                    EngineDecision::Enter { side, layer, .. }
                    | EngineDecision::AddLayer { side, layer } => {
                        if !pending_exit_order_ids.is_empty() || exit_ladder.tp1_done {
                            continue;
                        }
                        if has_pending_layer(&pending_orders, layer.layer) {
                            continue;
                        }
                        let book = latest_book.clone().unwrap_or(BookTicker {
                            symbol: cfg.strategy.symbol.clone(),
                            bid_price: feature.price * 0.99999,
                            ask_price: feature.price * 1.00001,
                            timestamp: feature.timestamp,
                        });

                        let side_tail = if side == Side::Long {
                            feature.composite_neg_tail_percentile
                        } else {
                            feature.composite_pos_tail_percentile
                        };
                        let ioc = should_use_ioc_extreme_mode(
                            side_tail,
                            cfg.strategy.extreme_ioc_trigger_pct,
                        );
                        let price = if ioc {
                            ioc_cap_price_from_mid(&book, side, 5.0)
                        } else {
                            maker_priority_limit_price(&book, side, 1.0)
                        };

                        let req = OrderRequest {
                            symbol: cfg.strategy.symbol.clone(),
                            side,
                            quantity: layer.quantity,
                            price,
                        };
                        let ack = if ioc {
                            adapter.place_ioc_limit(req, 5.0).await?
                        } else {
                            adapter.place_post_only_limit(req).await?
                        };
                        pending_orders.push(PendingOrder {
                            order_id: ack.order_id.clone(),
                            side,
                            layer: layer.layer,
                            decision_candle_index: feature.candle_index,
                            cancel_after_candle_index: feature.candle_index + 2,
                            cancel_requested: false,
                            state_applied: false,
                        });
                        store
                            .append_order_event(OrderEvent {
                                id: Uuid::new_v4().to_string(),
                                timestamp: feature.timestamp,
                                symbol: cfg.strategy.symbol.clone(),
                                order_id: ack.order_id,
                                event_type: "live_order_placed".to_string(),
                                side,
                                quantity: ack.quantity,
                                price: ack.price,
                                maker: ack.maker_intent,
                                fee_paid: 0.0,
                            })
                            .await
                            .ok();
                    }
                }

                persist_live_runtime_state(&store, &state_key, &cycle, &exit_ladder, &active_stop).await;

                atr_5m_roll.push(atr_value);
                volume_roll.push(bar.volume);
                z1_dist.push(z1);
                z2_dist.push(z2);
                comp_dist.push(composite_z);
            }
            else => {
                return emergency_flatten_and_halt(
                    &cfg,
                    &adapter,
                    &store,
                    notifier.clone(),
                    "all websocket channels closed",
                    latest_book.as_ref(),
                    &mut cycle,
                    &mut pending_orders,
                    &mut pending_exit_order_ids,
                    &mut pending_exit_order_kinds,
                    &mut exit_ladder,
                    &mut active_stop,
                    &state_key,
                ).await;
            }
        }
    }
}

fn seed_5m_state(
    cfg: &AppConfig,
    bars_5m: &[Kline],
    anchor_engine: &mut AnchorEngine,
    daily_vwap_series: &mut Vec<f64>,
    avwap_4h_series: &mut Vec<f64>,
    z1_dist: &mut SideDistribution,
    z2_dist: &mut SideDistribution,
    comp_dist: &mut SideDistribution,
    atr_5m_roll: &mut RollingPercentile,
    volume_roll: &mut RollingPercentile,
) {
    let atr_5m = atr_series(bars_5m, 14);
    for (i, bar) in bars_5m.iter().enumerate() {
        let anchors = anchor_engine.update(bar);
        daily_vwap_series.push(anchors.daily_vwap);
        avwap_4h_series.push(anchors.avwap_4h);

        let atr = atr_5m[i].max(1e-6);
        let z1 = (bar.close - anchors.daily_vwap) / atr;
        let z2 = (bar.close - anchors.avwap_4h) / atr;
        let comp =
            (cfg.strategy.composite_weight_z1 * z1) + (cfg.strategy.composite_weight_z2 * z2);
        z1_dist.push(z1);
        z2_dist.push(z2);
        comp_dist.push(comp);

        atr_5m_roll.push(atr_5m[i]);
        volume_roll.push(bar.volume);
    }
}

fn seed_1h_state(
    bars_1h: &[Kline],
    adx_roll: &mut RollingPercentile,
    ema_slope_roll: &mut RollingPercentile,
    atr_1h_roll: &mut RollingPercentile,
) -> (f64, f64, f64) {
    let adx = adx_series(bars_1h, 14);
    let atr = atr_series(bars_1h, 14);
    let ema = ema_series(&bars_1h.iter().map(|b| b.close).collect::<Vec<_>>(), 50);

    let mut current_adx = 20.0;
    let mut current_ema_abs = 0.0;
    let mut current_atr = 0.0;

    for i in 1..bars_1h.len() {
        current_adx = *adx.get(i).unwrap_or(&current_adx);
        current_ema_abs = (ema[i] - ema[i - 1]).abs();
        current_atr = *atr.get(i).unwrap_or(&current_atr);
        adx_roll.push(current_adx);
        ema_slope_roll.push(current_ema_abs);
        atr_1h_roll.push(current_atr);
    }

    (current_adx, current_ema_abs, current_atr)
}

fn update_h1_metrics(bars_1h: &[Kline]) -> (f64, f64, f64) {
    let adx = adx_series(bars_1h, 14);
    let atr = atr_series(bars_1h, 14);
    let ema = ema_series(&bars_1h.iter().map(|b| b.close).collect::<Vec<_>>(), 50);
    let idx = bars_1h.len() - 1;
    let adx_val = *adx.get(idx).unwrap_or(&20.0);
    let atr_val = *atr.get(idx).unwrap_or(&0.0);
    let ema_abs = if idx > 0 {
        (ema[idx] - ema[idx - 1]).abs()
    } else {
        0.0
    };
    (adx_val, ema_abs, atr_val)
}

async fn refresh_oi_state(
    adapter: &BinanceAdapter,
    cfg: &AppConfig,
    oi_values: &mut VecDeque<f64>,
    oi_delta_roll: &mut RollingPercentile,
    latest_oi_percentile: &mut f64,
) {
    let history = adapter
        .poll_open_interest(&cfg.strategy.symbol, 5)
        .await
        .unwrap_or_default();
    if history.is_empty() {
        return;
    }

    oi_values.clear();
    for (_, oi) in history {
        oi_values.push_back(oi);
        if oi_values.len() > 8 {
            oi_values.pop_front();
        }
        if oi_values.len() >= 4 {
            let a = oi_values[oi_values.len() - 4];
            let b = oi_values[oi_values.len() - 1];
            if a > 0.0 {
                let delta = ((b - a) / a) * 100.0;
                oi_delta_roll.push(delta);
                *latest_oi_percentile = oi_delta_roll.percentile_rank(delta).unwrap_or(50.0);
            }
        }
    }
}

fn push_unique_bar(bars: &mut Vec<Kline>, bar: Kline, max_len: usize) -> bool {
    if bars
        .iter()
        .rev()
        .take(6)
        .any(|existing| existing.close_time == bar.close_time)
    {
        return false;
    }
    bars.push(bar);
    trim_front(bars, max_len);
    true
}

fn trim_front<T>(values: &mut Vec<T>, max_len: usize) {
    if values.len() <= max_len {
        return;
    }
    let excess = values.len() - max_len;
    values.drain(0..excess);
}

fn slope_from_values(values: &[f64], length: usize) -> f64 {
    if values.len() < 2 {
        return 0.0;
    }
    let end = values.len() - 1;
    let start = end.saturating_sub(length.saturating_sub(1));
    let first = values[start];
    let last = values[end];
    (last - first) / ((end - start).max(1) as f64)
}

async fn maybe_place_exit_ladder_orders(
    cfg: &AppConfig,
    adapter: &BinanceAdapter,
    store: &PostgresJournalStore,
    feature: &FeatureSnapshot,
    bar: &Kline,
    latest_book: Option<&BookTicker>,
    cycle: &mut CycleMachine,
    pending_orders: &mut Vec<PendingOrder>,
    pending_exit_order_ids: &mut HashSet<String>,
    pending_exit_order_kinds: &mut HashMap<String, ExitOrderKind>,
    exit_ladder: &mut ExitLadderState,
) -> Result<()> {
    let Some(cycle_side) = cycle.side else {
        *exit_ladder = ExitLadderState::default();
        return Ok(());
    };
    exit_ladder.active = true;
    exit_ladder.side = Some(cycle_side);

    if !pending_exit_order_ids.is_empty() {
        return Ok(());
    }

    let Some(position) = adapter.fetch_position(&cfg.strategy.symbol).await? else {
        cycle.close_cycle();
        pending_orders.clear();
        pending_exit_order_ids.clear();
        pending_exit_order_kinds.clear();
        *exit_ladder = ExitLadderState::default();
        return Ok(());
    };
    if position.quantity <= 1e-9 {
        return Ok(());
    }

    if exit_ladder.baseline_qty <= 0.0 {
        exit_ladder.baseline_qty = position.quantity;
    } else if !exit_ladder.tp1_done {
        exit_ladder.baseline_qty = exit_ladder.baseline_qty.max(position.quantity);
    }

    let book = latest_book.cloned().unwrap_or(BookTicker {
        symbol: cfg.strategy.symbol.clone(),
        bid_price: feature.price * 0.99999,
        ask_price: feature.price * 1.00001,
        timestamp: feature.timestamp,
    });
    let close_side = position.side.opposite();

    if !exit_ladder.tp1_done {
        let hit = match position.side {
            Side::Long => bar.high >= feature.daily_vwap,
            Side::Short => bar.low <= feature.daily_vwap,
        };
        if hit {
            let qty = quantize_exit_qty(
                position.quantity * 0.70,
                feature.price,
                cfg.runtime.exchange_filters.step_size,
                cfg.runtime.exchange_filters.min_notional,
            );
            if qty > 0.0 {
                let price = ioc_cap_price_from_mid(&book, close_side, 5.0);
                place_exit_order(
                    cfg,
                    adapter,
                    store,
                    feature,
                    pending_exit_order_ids,
                    pending_exit_order_kinds,
                    close_side,
                    qty,
                    price,
                    ExitOrderKind::Tp70,
                )
                .await?;
            }
        }
        return Ok(());
    }

    if !exit_ladder.tp2_done {
        let midpoint = (feature.daily_vwap + feature.avwap_4h) / 2.0;
        let hit = match position.side {
            Side::Long => bar.high >= midpoint,
            Side::Short => bar.low <= midpoint,
        };
        if hit {
            let qty = quantize_exit_qty(
                position.quantity * (2.0 / 3.0),
                feature.price,
                cfg.runtime.exchange_filters.step_size,
                cfg.runtime.exchange_filters.min_notional,
            );
            if qty > 0.0 {
                let price = ioc_cap_price_from_mid(&book, close_side, 5.0);
                place_exit_order(
                    cfg,
                    adapter,
                    store,
                    feature,
                    pending_exit_order_ids,
                    pending_exit_order_kinds,
                    close_side,
                    qty,
                    price,
                    ExitOrderKind::Tp20,
                )
                .await?;
            }
        }
        return Ok(());
    }

    let trigger_final = match position.side {
        Side::Long => {
            let peak = exit_ladder.peak_or_trough.unwrap_or(bar.high).max(bar.high);
            exit_ladder.peak_or_trough = Some(peak);
            let trail = peak - (0.8 * feature.atr_5m);
            exit_ladder.trail_stop = Some(trail);
            bar.low <= trail || feature.composite_z >= 0.0
        }
        Side::Short => {
            let trough = exit_ladder.peak_or_trough.unwrap_or(bar.low).min(bar.low);
            exit_ladder.peak_or_trough = Some(trough);
            let trail = trough + (0.8 * feature.atr_5m);
            exit_ladder.trail_stop = Some(trail);
            bar.high >= trail || feature.composite_z <= 0.0
        }
    };
    if trigger_final {
        let qty = quantize_exit_qty(
            position.quantity,
            feature.price,
            cfg.runtime.exchange_filters.step_size,
            cfg.runtime.exchange_filters.min_notional,
        );
        if qty > 0.0 {
            let price = ioc_cap_price_from_mid(&book, close_side, 5.0);
            place_exit_order(
                cfg,
                adapter,
                store,
                feature,
                pending_exit_order_ids,
                pending_exit_order_kinds,
                close_side,
                qty,
                price,
                ExitOrderKind::FinalTrail,
            )
            .await?;
        }
    }

    Ok(())
}

async fn place_exit_order(
    cfg: &AppConfig,
    adapter: &BinanceAdapter,
    store: &PostgresJournalStore,
    feature: &FeatureSnapshot,
    pending_exit_order_ids: &mut HashSet<String>,
    pending_exit_order_kinds: &mut HashMap<String, ExitOrderKind>,
    side: Side,
    quantity: f64,
    price: f64,
    kind: ExitOrderKind,
) -> Result<()> {
    let req = OrderRequest {
        symbol: cfg.strategy.symbol.clone(),
        side,
        quantity,
        price,
    };
    let ack = adapter.place_reduce_only_ioc_limit(req).await?;
    pending_exit_order_ids.insert(ack.order_id.clone());
    pending_exit_order_kinds.insert(ack.order_id.clone(), kind);
    let event_type = match kind {
        ExitOrderKind::HardExit => "live_exit_hard_order_placed",
        ExitOrderKind::Tp70 => "live_exit_tp70_order_placed",
        ExitOrderKind::Tp20 => "live_exit_tp20_order_placed",
        ExitOrderKind::FinalTrail => "live_exit_final_order_placed",
    };
    store
        .append_order_event(OrderEvent {
            id: Uuid::new_v4().to_string(),
            timestamp: feature.timestamp,
            symbol: cfg.strategy.symbol.clone(),
            order_id: ack.order_id,
            event_type: event_type.to_string(),
            side,
            quantity,
            price,
            maker: false,
            fee_paid: 0.0,
        })
        .await
        .ok();
    Ok(())
}

fn quantize_exit_qty(qty: f64, price: f64, step_size: f64, min_notional: f64) -> f64 {
    let q = round_down(qty, step_size);
    if q <= 0.0 || (q * price) < min_notional {
        0.0
    } else {
        q
    }
}

async fn persist_live_runtime_state(
    store: &PostgresJournalStore,
    state_key: &str,
    cycle: &CycleMachine,
    exit_ladder: &ExitLadderState,
    active_stop: &Option<ActiveStopOrder>,
) {
    let state = PersistedLiveState {
        cycle_state: cycle.state,
        cycle_side: cycle.side,
        cycle_last_layer_candle_index: cycle.last_layer_candle_index,
        exit_ladder: exit_ladder.clone(),
        active_stop: active_stop.clone(),
    };
    match serde_json::to_value(state) {
        Ok(payload) => {
            if let Err(e) = store.upsert_runtime_state(state_key, payload).await {
                warn!("failed persisting runtime state: {}", e);
            }
        }
        Err(e) => warn!("failed serializing runtime state: {}", e),
    }
}

async fn handle_fill_update(
    cfg: &AppConfig,
    fill: &UserFillEvent,
    adapter: &BinanceAdapter,
    store: &PostgresJournalStore,
    cycle: &mut CycleMachine,
    pending_orders: &mut Vec<PendingOrder>,
    pending_exit_order_ids: &mut HashSet<String>,
    pending_exit_order_kinds: &mut HashMap<String, ExitOrderKind>,
    exit_ladder: &mut ExitLadderState,
    active_stop: &mut Option<ActiveStopOrder>,
    state_key: &str,
    latest_candle_index: u64,
) {
    if fill.symbol != cfg.strategy.symbol {
        return;
    }

    store
        .append_order_event(OrderEvent {
            id: Uuid::new_v4().to_string(),
            timestamp: fill.timestamp,
            symbol: fill.symbol.clone(),
            order_id: fill.order_id.clone(),
            event_type: format!(
                "user_stream_{}_{}",
                fill.execution_type.to_lowercase(),
                fill.order_status.to_lowercase()
            ),
            side: fill.side,
            quantity: fill.last_filled_qty,
            price: fill.last_filled_price,
            maker: fill.maker,
            fee_paid: fill.fee_paid,
        })
        .await
        .ok();

    let is_protective_stop = active_stop
        .as_ref()
        .is_some_and(|stop| stop.order_id == fill.order_id);
    let is_exit_order = pending_exit_order_ids.contains(&fill.order_id) || is_protective_stop;
    let exit_kind = pending_exit_order_kinds
        .get(&fill.order_id)
        .copied()
        .unwrap_or(ExitOrderKind::HardExit);
    let mut remove_idx: Option<usize> = None;
    if let Some((idx, pending)) = pending_orders
        .iter_mut()
        .enumerate()
        .find(|(_, p)| p.order_id == fill.order_id)
    {
        if fill.last_filled_qty > 0.0 && !pending.state_applied {
            let transition_candle = pending.decision_candle_index.max(latest_candle_index);
            let apply_result = match pending.layer {
                Layer::L1 => {
                    if cycle.can_open_cycle() {
                        cycle.open_cycle(pending.side, transition_candle)
                    } else {
                        Ok(())
                    }
                }
                Layer::L2 | Layer::L3 => cycle.add_layer(pending.layer, transition_candle),
            };
            match apply_result {
                Ok(_) => {
                    pending.state_applied = true;
                    if pending.layer == Layer::L1 {
                        exit_ladder.active = true;
                        exit_ladder.side = Some(pending.side);
                        exit_ladder.baseline_qty = 0.0;
                        exit_ladder.tp1_done = false;
                        exit_ladder.tp2_done = false;
                        exit_ladder.peak_or_trough = None;
                        exit_ladder.trail_stop = None;
                    }
                    info!(
                        "cycle state transition applied from fill: order={} layer={:?}",
                        pending.order_id, pending.layer
                    );
                }
                Err(e) => warn!(
                    "failed applying cycle transition from fill order {}: {}",
                    pending.order_id, e
                ),
            }
        }

        if is_terminal_order_status(&fill.order_status) {
            remove_idx = Some(idx);
        }
    }

    if let Some(idx) = remove_idx {
        pending_orders.remove(idx);
    }

    if is_exit_order && fill.last_filled_qty > 0.0 {
        match adapter.fetch_position(&cfg.strategy.symbol).await {
            Ok(None) => {
                cycle.close_cycle();
                pending_orders.clear();
                pending_exit_order_ids.clear();
                pending_exit_order_kinds.clear();
                *exit_ladder = ExitLadderState::default();
                *active_stop = None;
                info!(
                    "cycle closed after reduce-only fill {}; position is flat",
                    fill.order_id
                );
            }
            Ok(Some(position)) => {
                let remaining = position.quantity;
                if exit_kind == ExitOrderKind::Tp70
                    && exit_ladder.baseline_qty > 0.0
                    && remaining <= (exit_ladder.baseline_qty * 0.30) + 1e-6
                {
                    exit_ladder.tp1_done = true;
                }
                if exit_kind == ExitOrderKind::Tp20
                    && exit_ladder.baseline_qty > 0.0
                    && remaining <= (exit_ladder.baseline_qty * 0.10) + 1e-6
                {
                    exit_ladder.tp2_done = true;
                    exit_ladder.peak_or_trough = Some(fill.last_filled_price);
                }
            }
            Err(e) => warn!(
                "failed fetching position after exit fill {}: {}",
                fill.order_id, e
            ),
        }
    }
    if is_exit_order && is_terminal_order_status(&fill.order_status) {
        pending_exit_order_ids.remove(&fill.order_id);
        pending_exit_order_kinds.remove(&fill.order_id);
        if is_protective_stop {
            *active_stop = None;
        }
    }

    persist_live_runtime_state(store, state_key, cycle, exit_ladder, active_stop).await;
}

fn has_pending_layer(pending_orders: &[PendingOrder], layer: Layer) -> bool {
    pending_orders.iter().any(|p| p.layer == layer)
}

fn is_terminal_order_status(status: &str) -> bool {
    matches!(
        status,
        "FILLED"
            | "CANCELED"
            | "EXPIRED"
            | "REJECTED"
            | "PARTIALLY_FILLED_CANCELLED"
            | "EXPIRED_IN_MATCH"
    )
}

fn parse_target_leverage(leverage_cap: f64) -> Result<u32> {
    if !leverage_cap.is_finite() || leverage_cap < 1.0 {
        bail!("LEVERAGE_CAP must be a finite value >= 1.0");
    }
    let rounded = leverage_cap.round();
    if (rounded - leverage_cap).abs() > 1e-6 {
        bail!("LEVERAGE_CAP must be an integer for exchange leverage setup");
    }
    Ok(rounded as u32)
}

async fn maintain_exchange_hard_stop(
    cfg: &AppConfig,
    adapter: &BinanceAdapter,
    feature: &FeatureSnapshot,
    cycle: &mut CycleMachine,
    active_stop: &mut Option<ActiveStopOrder>,
) -> Result<()> {
    let Some(cycle_side) = cycle.side else {
        if let Some(stop) = active_stop.take() {
            if let Err(e) = adapter.cancel(&stop.order_id).await {
                warn!(
                    "failed canceling stale protective stop {}: {}",
                    stop.order_id, e
                );
            }
        }
        return Ok(());
    };
    let Some(position) = adapter.fetch_position(&cfg.strategy.symbol).await? else {
        if let Some(stop) = active_stop.take() {
            if let Err(e) = adapter.cancel(&stop.order_id).await {
                warn!(
                    "failed canceling protective stop {} after flat: {}",
                    stop.order_id, e
                );
            }
        }
        cycle.close_cycle();
        return Ok(());
    };
    let pos_side = position.side;
    if pos_side != cycle_side {
        warn!(
            "cycle side {:?} differs from exchange position side {:?}; using exchange side",
            cycle_side, pos_side
        );
    }
    let close_side = pos_side.opposite();
    let tick_size = cfg.runtime.exchange_filters.tick_size.max(1e-9);
    let mut desired_stop = stop_price_from_avwap_rule(pos_side, feature.avwap_4h, feature.atr_5m);
    if let Some(current) = active_stop.as_ref() {
        desired_stop = tighten_stop_no_widen(pos_side, current.stop_price, desired_stop);
    }
    let desired_stop = ((desired_stop / tick_size).round() * tick_size).max(tick_size);
    if desired_stop <= 0.0 {
        bail!("computed protective stop is invalid");
    }

    let exchange_stop = adapter
        .find_close_position_stop_order(&cfg.strategy.symbol, close_side)
        .await?;
    if active_stop.is_none() {
        if let Some(order) = exchange_stop.as_ref() {
            *active_stop = Some(ActiveStopOrder {
                order_id: order.order_id.clone(),
                stop_price: order.stop_price,
                close_side: order.close_side,
            });
        }
    }

    if let Some(local) = active_stop.as_ref() {
        match exchange_stop.as_ref() {
            Some(open) if open.order_id == local.order_id => {}
            Some(_) => bail!("protective stop desync detected on exchange"),
            None => bail!("no stop detected for active position"),
        }
    }
    let needs_replace = match active_stop.as_ref() {
        Some(current) => (desired_stop - current.stop_price).abs() >= (tick_size * 0.5),
        None => true,
    };

    if needs_replace {
        if let Some(current) = active_stop.take() {
            if let Err(e) = adapter.cancel(&current.order_id).await {
                warn!(
                    "failed canceling previous protective stop {} before refresh: {}",
                    current.order_id, e
                );
            }
        }
        let ack = adapter
            .place_reduce_only_stop_market_close_position(
                &cfg.strategy.symbol,
                close_side,
                desired_stop,
            )
            .await?;
        *active_stop = Some(ActiveStopOrder {
            order_id: ack.order_id,
            stop_price: desired_stop,
            close_side,
        });
    }

    let verified = adapter
        .find_close_position_stop_order(&cfg.strategy.symbol, close_side)
        .await?;
    let Some(verified_stop) = verified else {
        bail!("no protective exchange stop found while position is open");
    };
    *active_stop = Some(ActiveStopOrder {
        order_id: verified_stop.order_id,
        stop_price: verified_stop.stop_price,
        close_side: verified_stop.close_side,
    });
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn emergency_flatten_and_halt(
    cfg: &AppConfig,
    adapter: &BinanceAdapter,
    store: &PostgresJournalStore,
    notifier: Arc<dyn NotificationSink>,
    reason: &str,
    latest_book: Option<&BookTicker>,
    cycle: &mut CycleMachine,
    pending_orders: &mut Vec<PendingOrder>,
    pending_exit_order_ids: &mut HashSet<String>,
    pending_exit_order_kinds: &mut HashMap<String, ExitOrderKind>,
    exit_ladder: &mut ExitLadderState,
    active_stop: &mut Option<ActiveStopOrder>,
    state_key: &str,
) -> Result<()> {
    warn!("emergency flatten triggered: {}", reason);
    notifier
        .notify(
            NotificationLevel::Error,
            "Emergency Flatten Triggered",
            reason,
        )
        .await
        .ok();
    store
        .append_risk_event(RiskEvent {
            id: Uuid::new_v4().to_string(),
            timestamp: Utc::now(),
            event_type: "emergency_flatten".to_string(),
            details: reason.to_string(),
        })
        .await
        .ok();

    if let Err(e) = adapter.cancel_all_orders(&cfg.strategy.symbol).await {
        warn!("cancel_all_orders failed during emergency flatten: {}", e);
    }
    *active_stop = None;
    pending_orders.clear();
    pending_exit_order_ids.clear();
    pending_exit_order_kinds.clear();

    if let Some(position) = adapter.fetch_position(&cfg.strategy.symbol).await? {
        let close_side = position.side.opposite();
        let price_hint = latest_book
            .map(|book| (book.bid_price + book.ask_price) / 2.0)
            .unwrap_or(position.average_entry_price.max(1.0));
        let qty = quantize_exit_qty(
            position.quantity,
            price_hint,
            cfg.runtime.exchange_filters.step_size,
            cfg.runtime.exchange_filters.min_notional,
        );
        if qty > 0.0 {
            let req = OrderRequest {
                symbol: cfg.strategy.symbol.clone(),
                side: close_side,
                quantity: qty,
                price: price_hint,
            };
            let ack = adapter.place_reduce_only_market(req).await?;
            store
                .append_order_event(OrderEvent {
                    id: Uuid::new_v4().to_string(),
                    timestamp: Utc::now(),
                    symbol: cfg.strategy.symbol.clone(),
                    order_id: ack.order_id,
                    event_type: "emergency_flatten_market".to_string(),
                    side: close_side,
                    quantity: qty,
                    price: ack.price,
                    maker: false,
                    fee_paid: 0.0,
                })
                .await
                .ok();
        }
    }

    cycle.close_cycle();
    *exit_ladder = ExitLadderState::default();
    persist_live_runtime_state(store, state_key, cycle, exit_ladder, active_stop).await;
    bail!("live runner halted after emergency flatten: {}", reason);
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

fn build_notifier(cfg: &AppConfig) -> Arc<dyn NotificationSink> {
    if let Some(url) = &cfg.runtime.discord_webhook_url {
        Arc::new(DiscordWebhookNotifier::new(url.clone()))
    } else {
        Arc::new(NoopNotifier)
    }
}
