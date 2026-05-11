use metrics_exporter_prometheus::PrometheusBuilder;
use std::net::SocketAddr;

pub fn init_metrics(port: u16) {
    let addr: SocketAddr = ([0, 0, 0, 0], port).into();
    PrometheusBuilder::new()
        .with_http_listener(addr)
        .install()
        .expect("failed to install Prometheus exporter");

    metrics::describe_counter!("harness_requests_total", "total requests per service");
    metrics::describe_gauge!("harness_requests_active", "active requests per service");
    metrics::describe_histogram!("harness_request_duration_seconds", "request duration histogram");

    tracing::info!(port, "Prometheus metrics exporter started");
}
