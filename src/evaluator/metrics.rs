use dashmap::DashMap;
use std::time::Duration;

pub struct PerServiceMetrics {
    pub total_requests: std::sync::atomic::AtomicU64,
    pub error_count: std::sync::atomic::AtomicU64,
    pub total_latency_ns: std::sync::atomic::AtomicU64,
}

impl PerServiceMetrics {
    fn new() -> Self {
        Self {
            total_requests: std::sync::atomic::AtomicU64::new(0),
            error_count: std::sync::atomic::AtomicU64::new(0),
            total_latency_ns: std::sync::atomic::AtomicU64::new(0),
        }
    }
}

pub struct MetricsCollector {
    services: DashMap<String, PerServiceMetrics>,
}

impl MetricsCollector {
    pub fn new() -> Self { Self { services: DashMap::new() } }

    pub fn record(&self, service: &str, duration: Duration, is_error: bool) {
        let entry = self.services.entry(service.to_string()).or_insert_with(PerServiceMetrics::new);
        let m = entry.value();
        m.total_requests.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        m.total_latency_ns.fetch_add(duration.as_nanos() as u64, std::sync::atomic::Ordering::Relaxed);
        if is_error {
            m.error_count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        metrics::counter!("harness_requests_total", "service" => service.to_string()).increment(1);
        metrics::histogram!("harness_request_duration_seconds", "service" => service.to_string())
            .record(duration.as_secs_f64());
    }

    pub fn error_rate(&self, service: &str) -> f64 {
        if let Some(m) = self.services.get(service) {
            let total = m.total_requests.load(std::sync::atomic::Ordering::Relaxed) as f64;
            if total > 0.0 {
                return m.error_count.load(std::sync::atomic::Ordering::Relaxed) as f64 / total;
            }
        }
        0.0
    }
}
