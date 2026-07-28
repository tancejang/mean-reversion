use crate::types::{CycleState, Layer, Side};
use crate::{DomainError, DomainResult};

#[derive(Debug, Clone)]
pub struct CycleMachine {
    pub state: CycleState,
    pub side: Option<Side>,
    pub last_layer_candle_index: Option<u64>,
}

impl Default for CycleMachine {
    fn default() -> Self {
        Self::new()
    }
}

impl CycleMachine {
    pub fn new() -> Self {
        Self {
            state: CycleState::Flat,
            side: None,
            last_layer_candle_index: None,
        }
    }

    pub fn can_open_cycle(&self) -> bool {
        self.state == CycleState::Flat
    }

    pub fn open_cycle(&mut self, side: Side, candle_index: u64) -> DomainResult<()> {
        if !self.can_open_cycle() {
            return Err(DomainError::InvalidState(
                "cannot open new cycle while another is active".to_string(),
            ));
        }
        self.state = CycleState::Layer1;
        self.side = Some(side);
        self.last_layer_candle_index = Some(candle_index);
        Ok(())
    }

    pub fn can_add_layer(&self, layer: Layer, candle_index: u64) -> bool {
        if self.side.is_none() {
            return false;
        }
        let expected_layer = match self.state {
            CycleState::Layer1 => Layer::L2,
            CycleState::Layer2 => Layer::L3,
            _ => return false,
        };
        if layer != expected_layer {
            return false;
        }
        let Some(last_idx) = self.last_layer_candle_index else {
            return false;
        };
        candle_index >= last_idx + 2
    }

    pub fn add_layer(&mut self, layer: Layer, candle_index: u64) -> DomainResult<()> {
        if !self.can_add_layer(layer, candle_index) {
            return Err(DomainError::InvalidState(
                "layer rejected by sequence or spacing rules".to_string(),
            ));
        }
        self.state = match layer {
            Layer::L2 => CycleState::Layer2,
            Layer::L3 => CycleState::Layer3,
            Layer::L1 => {
                return Err(DomainError::InvalidState(
                    "cannot add layer1 inside active cycle".to_string(),
                ))
            }
        };
        self.last_layer_candle_index = Some(candle_index);
        Ok(())
    }

    pub fn mark_exiting(&mut self) {
        if self.side.is_some() {
            self.state = CycleState::Exiting;
        }
    }

    pub fn close_cycle(&mut self) {
        self.state = CycleState::Flat;
        self.side = None;
        self.last_layer_candle_index = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn enforces_layer_spacing_and_order() {
        let mut machine = CycleMachine::new();
        machine.open_cycle(Side::Long, 100).unwrap();

        assert!(!machine.can_add_layer(Layer::L2, 101));
        assert!(machine.can_add_layer(Layer::L2, 102));
        machine.add_layer(Layer::L2, 102).unwrap();

        assert!(!machine.can_add_layer(Layer::L3, 103));
        assert!(machine.can_add_layer(Layer::L3, 104));
        machine.add_layer(Layer::L3, 104).unwrap();
    }

    #[test]
    fn single_net_position_only() {
        let mut machine = CycleMachine::new();
        machine.open_cycle(Side::Short, 1).unwrap();
        assert!(machine.open_cycle(Side::Long, 2).is_err());
    }
}
