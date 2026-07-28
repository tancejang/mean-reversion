use crate::config::{RiskConfig, StrategyConfig};
use crate::risk::{
    size_layers, stop_price_from_avwap_rule, unified_stop_triggered, PositionSizingInput,
};
use crate::signal::evaluate_entry_signal;
use crate::state::CycleMachine;
use crate::types::{
    ExchangeFilters, FeatureSnapshot, Layer, LayerPlan, RegimeSnapshot, Side, SignalDecision,
};
use crate::{DomainError, DomainResult};

#[derive(Debug, Clone)]
pub struct EngineInput {
    pub feature: FeatureSnapshot,
    pub regime: RegimeSnapshot,
    pub account_equity: f64,
    pub filters: ExchangeFilters,
    pub composite_stop_abs_threshold: f64,
}

#[derive(Debug, Clone)]
pub enum EngineDecision {
    NoAction,
    Enter {
        side: Side,
        layer: LayerPlan,
        stop_price: f64,
    },
    AddLayer {
        side: Side,
        layer: LayerPlan,
    },
    Exit {
        reason: String,
    },
}

pub struct DecisionEngine {
    strategy_cfg: StrategyConfig,
    risk_cfg: RiskConfig,
}

impl DecisionEngine {
    pub fn new(strategy_cfg: StrategyConfig, risk_cfg: RiskConfig) -> Self {
        Self {
            strategy_cfg,
            risk_cfg,
        }
    }

    pub fn decide(
        &self,
        input: &EngineInput,
        cycle: &mut CycleMachine,
    ) -> DomainResult<EngineDecision> {
        let signal = evaluate_entry_signal(
            &input.feature,
            input.regime.trading_allowed,
            &self.strategy_cfg,
            self.risk_cfg.maker_fee_bps,
        );

        if let Some(side) = cycle.side {
            if unified_stop_triggered(side, &input.feature, input.composite_stop_abs_threshold) {
                cycle.mark_exiting();
                return Ok(EngineDecision::Exit {
                    reason: "Unified stop breached".to_string(),
                });
            }
        }

        if cycle.can_open_cycle() {
            return self.decide_entry(input, cycle, signal);
        }

        self.decide_layer_add(input, cycle)
    }

    fn decide_entry(
        &self,
        input: &EngineInput,
        cycle: &mut CycleMachine,
        signal: SignalDecision,
    ) -> DomainResult<EngineDecision> {
        let side = match signal {
            SignalDecision::Long => Side::Long,
            SignalDecision::Short => Side::Short,
            SignalDecision::None => return Ok(EngineDecision::NoAction),
        };

        let stop_price =
            stop_price_from_avwap_rule(side, input.feature.avwap_4h, input.feature.atr_5m);
        let plans = match size_layers(
            &PositionSizingInput {
                side,
                equity: input.account_equity,
                entry_price: input.feature.price,
                stop_price,
                filters: input.filters.clone(),
            },
            &self.risk_cfg,
        ) {
            Ok(plans) => plans,
            Err(DomainError::Validation(_)) => return Ok(EngineDecision::NoAction),
            Err(e) => return Err(e),
        };
        let Some(first) = plans.into_iter().find(|p| p.layer == Layer::L1) else {
            return Ok(EngineDecision::NoAction);
        };
        cycle.open_cycle(side, input.feature.candle_index)?;
        Ok(EngineDecision::Enter {
            side,
            layer: first,
            stop_price,
        })
    }

    fn decide_layer_add(
        &self,
        input: &EngineInput,
        cycle: &mut CycleMachine,
    ) -> DomainResult<EngineDecision> {
        let Some(side) = cycle.side else {
            return Ok(EngineDecision::NoAction);
        };

        let trigger_pct = match cycle.state {
            crate::types::CycleState::Layer1 => self.strategy_cfg.layer_l2_trigger_pct,
            crate::types::CycleState::Layer2 => self.strategy_cfg.layer_l3_trigger_pct,
            _ => return Ok(EngineDecision::NoAction),
        };

        let side_tail = match side {
            Side::Long => input.feature.composite_neg_tail_percentile,
            Side::Short => input.feature.composite_pos_tail_percentile,
        };
        if side_tail < trigger_pct {
            return Ok(EngineDecision::NoAction);
        }

        let target_layer = match cycle.state {
            crate::types::CycleState::Layer1 => Layer::L2,
            crate::types::CycleState::Layer2 => Layer::L3,
            _ => return Ok(EngineDecision::NoAction),
        };
        if !cycle.can_add_layer(target_layer, input.feature.candle_index) {
            return Ok(EngineDecision::NoAction);
        }

        let stop_price =
            stop_price_from_avwap_rule(side, input.feature.avwap_4h, input.feature.atr_5m);
        let plans = match size_layers(
            &PositionSizingInput {
                side,
                equity: input.account_equity,
                entry_price: input.feature.price,
                stop_price,
                filters: input.filters.clone(),
            },
            &self.risk_cfg,
        ) {
            Ok(plans) => plans,
            Err(DomainError::Validation(_)) => return Ok(EngineDecision::NoAction),
            Err(e) => return Err(e),
        };
        let Some(layer_plan) = plans.into_iter().find(|p| p.layer == target_layer) else {
            return Ok(EngineDecision::NoAction);
        };
        cycle.add_layer(target_layer, input.feature.candle_index)?;

        Ok(EngineDecision::AddLayer {
            side,
            layer: layer_plan,
        })
    }
}
