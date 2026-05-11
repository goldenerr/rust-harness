use crate::contract::ServiceContract;
use crate::evaluator::metrics::MetricsCollector;

#[derive(Debug, Clone)]
pub enum Violation {
    ErrorRate {
        actual: f64,
        limit: f64,
    },
    P99Latency {
        actual_ms: u64,
        limit_ms: u64,
    },
    QpsExceeded {
        actual: u64,
        limit: u32,
    },
    CrashLoop {
        service: String,
    },
}

impl std::fmt::Display for Violation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Violation::ErrorRate { actual, limit } => {
                write!(f, "error rate {:.2}% exceeds limit {:.2}%", actual * 100.0, limit * 100.0)
            }
            Violation::P99Latency { actual_ms, limit_ms } => {
                write!(f, "p99 latency {}ms exceeds limit {}ms", actual_ms, limit_ms)
            }
            Violation::QpsExceeded { actual, limit } => {
                write!(f, "QPS {} exceeds limit {}", actual, limit)
            }
            Violation::CrashLoop { service } => {
                write!(f, "crash loop detected on {}", service)
            }
        }
    }
}

pub struct ContractEnforcer;

impl ContractEnforcer {
    /// Checks metrics against the service contract and returns all violations.
    pub fn check(contract: &ServiceContract, metrics: &MetricsCollector) -> Vec<Violation> {
        let mut violations = Vec::new();

        // Check error rate
        let error_rate = metrics.error_rate(contract.name);
        let limit = contract.quality.error_rate_pct / 100.0;
        if limit > 0.0 && error_rate > limit {
            violations.push(Violation::ErrorRate {
                actual: error_rate,
                limit,
            });
        }

        // Check p99 latency
        if let Some(p99_ns) = metrics.p99_latency(contract.name) {
            let p99_ms = (p99_ns / 1_000_000) as u64;
            if p99_ms > contract.quality.p99_latency_ms {
                violations.push(Violation::P99Latency {
                    actual_ms: p99_ms,
                    limit_ms: contract.quality.p99_latency_ms,
                });
            }
        }

        violations
    }
}
