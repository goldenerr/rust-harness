pub mod health;
pub mod metrics;
pub mod trace;
pub mod enforcer;

use std::sync::{Arc, Mutex, RwLock};
use dashmap::DashMap;

use crate::contract::ServiceContract;
use crate::evaluator::metrics::MetricsCollector;
use crate::guard::rate_limit::TokenBucket;
use crate::guard::circuit_breaker::CircuitBreaker;
use crate::guard::backpressure::BackpressureGuard;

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

pub struct Evaluator {
    pub metrics: Arc<MetricsCollector>,
    rate_limiters: DashMap<String, Mutex<TokenBucket>>,
    circuit_breakers: DashMap<String, Arc<CircuitBreaker>>,
    backpressure_guards: DashMap<String, Arc<BackpressureGuard>>,
    /// All registered contracts, used by the background enforcement loop.
    contracts: RwLock<Vec<ServiceContract>>,
}

impl Evaluator {
    pub fn new() -> Self {
        Self {
            metrics: Arc::new(MetricsCollector::new()),
            rate_limiters: DashMap::new(),
            circuit_breakers: DashMap::new(),
            backpressure_guards: DashMap::new(),
            contracts: RwLock::new(Vec::new()),
        }
    }

    /// Register per-service guards from the contract.
    pub fn register_contract(&self, contract: &ServiceContract) {
        let name = contract.name.to_string();

        // Store contract for periodic enforcement
        self.contracts.write().unwrap().push(contract.clone());

        // Rate limiter — use capacity.max_qps as the intuitive setting
        let rl_qps = contract.capacity.max_qps;
        self.rate_limiters.insert(
            name.clone(),
            Mutex::new(TokenBucket::new(rl_qps, rl_qps as f64)),
        );

        // Circuit breaker
        self.circuit_breakers.insert(
            name.clone(),
            Arc::new(CircuitBreaker::new(contract.resilience.circuit_breaker.clone())),
        );

        // Backpressure
        self.backpressure_guards.insert(
            name,
            Arc::new(BackpressureGuard::new(
                contract.capacity.max_concurrency,
                1000, // acquire timeout 1s
            )),
        );
    }

    /// Returns a snapshot of all registered contracts for periodic enforcement.
    pub fn contracts_snapshot(&self) -> Vec<ServiceContract> {
        self.contracts.read().unwrap().clone()
    }

    /// Pre-request guard chain: RateLimit → CircuitBreaker → Backpressure.
    /// Returns `Err(action)` if the request should be rejected.
    pub async fn pre_check(&self, contract: &ServiceContract) -> Result<(), EvaluatorAction> {
        // 1. Rate limit (token bucket)
        if let Some(bucket) = self.rate_limiters.get(contract.name) {
            if !bucket.lock().unwrap().try_acquire() {
                tracing::warn!(service = contract.name, "rate limited");
                return Err(EvaluatorAction::RateLimit);
            }
        }

        // 2. Circuit breaker
        if let Some(cb) = self.circuit_breakers.get(contract.name) {
            if !cb.allow_request() {
                tracing::warn!(service = contract.name, "circuit open");
                return Err(EvaluatorAction::CircuitBreak);
            }
        }

        // 3. Backpressure (concurrency limit)
        if let Some(bp) = self.backpressure_guards.get(contract.name) {
            if bp.available() == 0 {
                tracing::warn!(service = contract.name, "backpressure");
                return Err(EvaluatorAction::Backpressure);
            }
        }

        Ok(())
    }

    /// Post-request: record metrics, update circuit breaker state.
    pub fn post_check(&self, contract: &ServiceContract, duration: std::time::Duration, is_error: bool) {
        self.metrics.record(contract.name, duration, is_error);

        if let Some(cb) = self.circuit_breakers.get(contract.name) {
            if is_error {
                cb.record_failure();
            } else {
                cb.record_success();
            }
        }
    }
}
