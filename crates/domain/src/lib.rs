pub mod anchors;
pub mod backtest;
pub mod config;
pub mod engine;
pub mod error;
pub mod execution;
pub mod percentile;
pub mod regime;
pub mod risk;
pub mod signal;
pub mod state;
pub mod traits;
pub mod types;

pub use error::{DomainError, DomainResult};
