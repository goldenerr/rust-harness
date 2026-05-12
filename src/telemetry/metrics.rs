//! # Prometheus 指标初始化
//!
//! 启动 Prometheus 指标导出 HTTP 服务器，暴露 `/metrics` 端点。
//!
//! ## 暴露的指标
//!
//! | 指标名                              | 类型      | 标签      | 含义                       |
//! |-------------------------------------|-----------|-----------|----------------------------|
//! | `harness_requests_total`            | Counter   | service   | 服务收到的请求总数          |
//! | `harness_requests_active`           | Gauge     | service   | 当前活跃请求数（预留）      |
//! | `harness_request_duration_seconds`  | Histogram | service   | 请求延迟分布（秒）          |
//!
//! ## 在 Grafana 中查询
//!
//! ```promql
//! # QPS（每秒请求数）
//! rate(harness_requests_total{service="my-svc"}[1m])
//!
//! # P99 延迟
//! histogram_quantile(0.99, harness_request_duration_seconds{service="my-svc"})
//!
//! # 错误率
//! sum(rate(harness_requests_total{service="my-svc", status="error"}[1m]))
//!   / sum(rate(harness_requests_total{service="my-svc"}[1m]))
//! ```

use metrics_exporter_prometheus::PrometheusBuilder;
use std::net::SocketAddr;

/// 初始化 Prometheus 指标导出
///
/// 参数：
/// - `port`: 指标 HTTP 服务器端口，如 `9090`
///
/// 启动后，访问 `http://localhost:{port}/metrics` 查看指标。
///
/// ⚠️ 端口冲突：如果端口已被占用会 panic。
/// 重启前先 `fuser -k {port}/tcp` 释放端口。
pub fn init_metrics(port: u16) {
    // 监听 0.0.0.0:{port}（所有网络接口）
    let addr: SocketAddr = ([0, 0, 0, 0], port).into();
    PrometheusBuilder::new()
        .with_http_listener(addr)
        .install()
        .expect("failed to install Prometheus exporter");

    // 注册指标描述（方便 Prometheus/Grafana 识别）
    metrics::describe_counter!(
        "harness_requests_total",
        "total requests per service"
    );
    metrics::describe_gauge!(
        "harness_requests_active",
        "active requests per service"
    );
    metrics::describe_histogram!(
        "harness_request_duration_seconds",
        "request duration histogram"
    );

    tracing::info!(port, "Prometheus metrics exporter started");
}
