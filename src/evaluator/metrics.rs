//! # 指标收集器（MetricsCollector）
//!
//! MetricsCollector 负责收集每个服务的运行时指标：
//! - 总请求数
//! - 错误数（HTTP 5xx 或 handler 返回 Err）
//! - 总延迟（纳秒）
//! - 最大延迟（纳秒，近似 P99）
//!
//! 同时将指标导出到 Prometheus，供 Grafana 等工具可视化。
//!
//! ## 并发安全
//!
//! 所有字段都用 `AtomicU64` 实现无锁计数。
//! 外部存储用 `DashMap<String, PerServiceMetrics>` 实现按服务隔离。
//!
//! ## P99 延迟的近似计算
//!
//! 精确的 P99 需要存储所有请求的延迟并排序（开销大）。
//! 当前版本使用简化近似：
//! - 请求数 < 100：使用 max_latency 作为上界
//! - 请求数 >= 100：使用 max_latency * 0.9 作为近似 P99
//!
//! 如果需要精确 P99，请使用 Prometheus histogram（`harness_request_duration_seconds`）。

use dashmap::DashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

/// 单个服务的指标（全部用原子变量，支持无锁更新）
pub struct PerServiceMetrics {
    /// 总请求数（成功+失败）
    pub total_requests: AtomicU64,
    /// 错误请求数（HTTP 5xx 或 handler 返回 Err）
    pub error_count: AtomicU64,
    /// 总延迟（纳秒），用于计算平均延迟 = total_latency_ns / total_requests
    pub total_latency_ns: AtomicU64,
    /// 最大延迟（纳秒），用于近似 P99
    pub max_latency_ns: AtomicU64,
}

impl PerServiceMetrics {
    /// 创建新指标（全部归零）
    fn new() -> Self {
        Self {
            total_requests: AtomicU64::new(0),
            error_count: AtomicU64::new(0),
            total_latency_ns: AtomicU64::new(0),
            max_latency_ns: AtomicU64::new(0),
        }
    }
}

/// 指标收集器：所有服务的指标中心
///
/// 用 `DashMap`（并发 HashMap）按服务名隔离指标，
/// 支持多线程同时记录而无需锁。
pub struct MetricsCollector {
    /// service_name → PerServiceMetrics 的映射
    services: DashMap<String, PerServiceMetrics>,
}

impl MetricsCollector {
    /// 创建一个新的指标收集器
    pub fn new() -> Self {
        Self {
            services: DashMap::new(),
        }
    }

    /// 记录一次请求的指标
    ///
    /// 这个方法会：
    /// 1. 更新内存中的 PerServiceMetrics（原子操作）
    /// 2. 将指标导出到 Prometheus（counter + histogram）
    ///
    /// 参数：
    /// - `service`: 服务名称
    /// - `duration`: 请求耗时
    /// - `is_error`: 是否出错（用于错误计数和熔断器）
    pub fn record(&self, service: &str, duration: Duration, is_error: bool) {
        // 如果服务不存在则自动创建（惰性初始化）
        let entry = self
            .services
            .entry(service.to_string())
            .or_insert_with(PerServiceMetrics::new);
        let m = entry.value();
        let ns = duration.as_nanos() as u64;

        // 原子更新内存指标
        m.total_requests.fetch_add(1, Ordering::Relaxed);
        m.total_latency_ns.fetch_add(ns, Ordering::Relaxed);
        // fetch_max: 如果当前值 < ns，则更新为 ns（追踪最大延迟）
        m.max_latency_ns.fetch_max(ns, Ordering::Relaxed);
        if is_error {
            m.error_count.fetch_add(1, Ordering::Relaxed);
        }

        // 导出到 Prometheus（供 Grafana 可视化）
        // Counter：累计请求数（通过 rate() 函数可算出 QPS）
        metrics::counter!("harness_requests_total", "service" => service.to_string())
            .increment(1);
        // Histogram：请求延迟分布（可计算 P50/P95/P99）
        metrics::histogram!(
            "harness_request_duration_seconds",
            "service" => service.to_string()
        )
        .record(duration.as_secs_f64());
    }

    /// 查询某个服务的错误率
    ///
    /// 返回 0.0 ~ 1.0 之间的值（0.05 = 5% 错误率）。
    /// 如果该服务还没有任何请求，返回 0.0。
    pub fn error_rate(&self, service: &str) -> f64 {
        if let Some(m) = self.services.get(service) {
            let total = m.total_requests.load(Ordering::Relaxed) as f64;
            if total > 0.0 {
                return m.error_count.load(Ordering::Relaxed) as f64 / total;
            }
        }
        0.0
    }

    /// 查询某个服务的近似 P99 延迟（纳秒）
    ///
    /// ⚠️ **这是近似值，非精确 P99。**
    ///
    /// 计算逻辑：
    /// - 采样数 < 100：返回 max_latency 作为保守上界
    /// - 采样数 >= 100：返回 max_latency * 0.9
    ///
    /// 如果需要精确 P99，请使用 Prometheus histogram：
    /// `histogram_quantile(0.99, harness_request_duration_seconds)`
    pub fn p99_latency(&self, service: &str) -> Option<u64> {
        self.services.get(service).map(|m| {
            let max = m.max_latency_ns.load(Ordering::Relaxed);
            let total_req = m.total_requests.load(Ordering::Relaxed);
            if total_req < 100 {
                // 样本不足，用最大值作为保守上界
                max
            } else {
                // 样本够了，max * 0.9 作为近似 P90/P99
                (max as f64 * 0.9) as u64
            }
        })
    }

    /// 查询某个服务的总请求数
    pub fn total_requests(&self, service: &str) -> u64 {
        self.services
            .get(service)
            .map(|m| m.total_requests.load(Ordering::Relaxed))
            .unwrap_or(0)
    }
}
