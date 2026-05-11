use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServiceContract {
    pub name: &'static str,
    pub capacity: CapacityContract,
    pub quality: QualityContract,
    pub health: HealthContract,
    pub resilience: ResilienceContract,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CapacityContract {
    pub max_qps: u32,
    pub max_concurrency: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QualityContract {
    pub p99_latency_ms: u64,
    pub error_rate_pct: f64,
    pub max_memory_mb: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HealthContract {
    pub interval_secs: u64,
    pub timeout_ms: u64,
    pub healthy_threshold: u8,
    pub unhealthy_threshold: u8,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResilienceContract {
    pub circuit_breaker: CircuitConfig,
    pub rate_limit: RateLimitConfig,
    pub on_failure: FailureAction,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum FailureAction {
    Panic,
    Degrade,
    Restart,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CircuitConfig {
    pub failure_threshold: u32,
    pub success_threshold: u32,
    pub timeout_secs: u64,
}

impl Default for CircuitConfig {
    fn default() -> Self {
        Self { failure_threshold: 5, success_threshold: 2, timeout_secs: 30 }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RateLimitConfig {
    pub max_requests_per_second: u32,
}

impl Default for RateLimitConfig {
    fn default() -> Self {
        Self { max_requests_per_second: 1000 }
    }
}

impl ServiceContract {
    pub fn new(name: &'static str) -> Self {
        ServiceContract {
            name,
            capacity: CapacityContract { max_qps: 1000, max_concurrency: 100 },
            quality: QualityContract { p99_latency_ms: 100, error_rate_pct: 1.0, max_memory_mb: 128 },
            health: HealthContract { interval_secs: 10, timeout_ms: 1000, healthy_threshold: 2, unhealthy_threshold: 3 },
            resilience: ResilienceContract {
                circuit_breaker: CircuitConfig::default(),
                rate_limit: RateLimitConfig::default(),
                on_failure: FailureAction::Restart,
            },
        }
    }

    pub fn qps(mut self, v: u32) -> Self { self.capacity.max_qps = v; self }
    pub fn p99(mut self, v: u64) -> Self { self.quality.p99_latency_ms = v; self }
    pub fn on_failure(mut self, v: FailureAction) -> Self { self.resilience.on_failure = v; self }
}
