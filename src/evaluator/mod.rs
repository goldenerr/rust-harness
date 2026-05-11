pub mod health;
pub mod metrics;
pub mod trace;
pub mod enforcer;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum EvaluatorAction {
    None = 0,
    Alert = 1,
    RateLimit = 2,
    Backpressure = 3,
    CircuitBreak = 4,
    Degrade = 5,
    Restart = 6,
    CrashLoopStop = 7,
}

use crate::contract::ServiceContract;
use crate::evaluator::metrics::MetricsCollector;
use std::sync::Arc;

pub struct Evaluator {
    pub metrics: Arc<MetricsCollector>,
}

impl Evaluator {
    pub fn new() -> Self {
        Self {
            metrics: Arc::new(MetricsCollector::new()),
        }
    }

    pub async fn pre_check(&self, _contract: &ServiceContract) -> Result<(), EvaluatorAction> {
        Ok(())
    }

    pub fn post_check(&self, contract: &ServiceContract, duration: std::time::Duration, is_error: bool) {
        self.metrics.record(contract.name, duration, is_error);
    }
}
