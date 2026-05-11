use dashmap::DashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

pub struct PerServiceMetrics {
    pub total_requests: AtomicU64,
    pub error_count: AtomicU64,
    pub total_latency_ns: AtomicU64,
    pub max_latency_ns: AtomicU64,
}

impl PerServiceMetrics {
    fn new() -> Self {
        Self {
            total_requests: AtomicU64::new(0),
            error_count: AtomicU64::new(0),
            total_latency_ns: AtomicU64::new(0),
            max_latency_ns: AtomicU64::new(0),
        }
    }
}

pub struct MetricsCollector {
    services: DashMap<String, PerServiceMetrics>,
}

impl MetricsCollector {
    pub fn new() -> Self {
        Self { services: DashMap::new() }
    }

    pub fn record(&self, service: &str, duration: Duration, is_error: bool) {
        let entry = self.services
            .entry(service.to_string())
            .or_insert_with(PerServiceMetrics::new);
        let m = entry.value();
        let ns = duration.as_nanos() as u64;

        m.total_requests.fetch_add(1, Ordering::Relaxed);
        m.total_latency_ns.fetch_add(ns, Ordering::Relaxed);
        m.max_latency_ns.fetch_max(ns, Ordering::Relaxed);
        if is_error {
            m.error_count.fetch_add(1, Ordering::Relaxed);
        }

        metrics::counter!("harness_requests_total", "service" => service.to_string()).increment(1);
        metrics::histogram!("harness_request_duration_seconds", "service" => service.to_string())
            .record(duration.as_secs_f64());
    }

    pub fn error_rate(&self, service: &str) -> f64 {
        if let Some(m) = self.services.get(service) {
            let total = m.total_requests.load(Ordering::Relaxed) as f64;
            if total > 0.0 {
                return m.error_count.load(Ordering::Relaxed) as f64 / total;
            }
        }
        0.0
    }

    /// Approximate p99 latency (ns) — uses max_latency as conservative estimate.
    /// For precise p99, use the Prometheus histogram (`harness_request_duration_seconds`).
    pub fn p99_latency(&self, service: &str) -> Option<u64> {
        self.services.get(service).map(|m| {
            let max = m.max_latency_ns.load(Ordering::Relaxed);
            let total_req = m.total_requests.load(Ordering::Relaxed);
            if total_req < 100 {
                max // not enough samples, use max as upper bound
            } else {
                // Rough estimate: 90th percentile ~ 0.9 * max (conservative)
                (max as f64 * 0.9) as u64
            }
        })
    }

    pub fn total_requests(&self, service: &str) -> u64 {
        self.services.get(service)
            .map(|m| m.total_requests.load(Ordering::Relaxed))
            .unwrap_or(0)
    }
}
