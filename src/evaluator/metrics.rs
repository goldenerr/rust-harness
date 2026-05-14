//! # 指标收集器（MetricsCollector）
//!
//! MetricsCollector 负责收集每个服务的运行时指标：
//! - 总请求数
//! - 错误数（HTTP 5xx 或 handler 返回 Err）
//! - 总延迟（纳秒）
//! - 最大延迟（纳秒）
//! - 最近样本窗口内的 P99 延迟
//!
//! 同时将指标导出到 Prometheus，供 Grafana 等工具可视化。
//!
//! ## 并发安全
//!
//! 计数字段用 `AtomicU64` 实现无锁更新，延迟样本窗口用短生命周期 `Mutex` 保护。
//! 外部存储用 `DashMap<String, PerServiceMetrics>` 实现按服务隔离。
//!
//! ## P99 延迟计算
//!
//! 当前版本保留最近 1024 个请求延迟样本，按排序后的 99 分位计算。
//!
//! 如果需要跨进程或长周期 P99，请使用 Prometheus histogram（`harness_request_duration_seconds`）。

use dashmap::DashMap;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::Duration;

const LATENCY_SAMPLE_LIMIT: usize = 1024;

/// 单个服务的指标（全部用原子变量，支持无锁更新）
pub struct PerServiceMetrics {
    /// 总请求数（成功+失败）
    pub total_requests: AtomicU64,
    /// 错误请求数（HTTP 5xx 或 handler 返回 Err）
    pub error_count: AtomicU64,
    /// 总延迟（纳秒），用于计算平均延迟 = total_latency_ns / total_requests
    pub total_latency_ns: AtomicU64,
    /// 最大延迟（纳秒）
    pub max_latency_ns: AtomicU64,
    /// 最近一段请求延迟样本，用于计算窗口内 P99
    latency_samples_ns: Mutex<VecDeque<u64>>,
}

impl PerServiceMetrics {
    /// 创建新指标（全部归零）
    fn new() -> Self {
        Self {
            total_requests: AtomicU64::new(0),
            error_count: AtomicU64::new(0),
            total_latency_ns: AtomicU64::new(0),
            max_latency_ns: AtomicU64::new(0),
            latency_samples_ns: Mutex::new(VecDeque::with_capacity(LATENCY_SAMPLE_LIMIT)),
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
        // 快速路径：服务已存在，直接用引用查找（零分配）
        if let Some(m) = self.services.get(service) {
            Self::record_into(m.value(), duration, is_error, service);
            return;
        }
        // 慢速路径：首次出现，需要插入新条目
        let m = self
            .services
            .entry(service.to_string())
            .or_insert_with(PerServiceMetrics::new);
        Self::record_into(&*m, duration, is_error, service);
    }

    /// 将指标写入 PerServiceMetrics（内部辅助方法）
    fn record_into(m: &PerServiceMetrics, duration: Duration, is_error: bool, service: &str) {
        let ns = duration.as_nanos() as u64;

        // 原子更新内存指标
        m.total_requests.fetch_add(1, Ordering::Relaxed);
        m.total_latency_ns.fetch_add(ns, Ordering::Relaxed);
        m.max_latency_ns.fetch_max(ns, Ordering::Relaxed);
        {
            let mut samples = m.latency_samples_ns.lock().unwrap();
            if samples.len() == LATENCY_SAMPLE_LIMIT {
                samples.pop_front();
            }
            samples.push_back(ns);
        }
        if is_error {
            m.error_count.fetch_add(1, Ordering::Relaxed);
        }

        // 导出到 Prometheus（供 Grafana 可视化）
        metrics::counter!("harness_requests_total", "service" => service.to_string()).increment(1);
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

    /// 查询某个服务最近样本窗口内的 P99 延迟（纳秒）
    ///
    /// 当前保留最近 1024 个请求延迟样本并排序计算分位数。
    /// 如果需要跨进程、长周期的 P99，请使用 Prometheus histogram：
    /// `histogram_quantile(0.99, harness_request_duration_seconds)`
    pub fn p99_latency(&self, service: &str) -> Option<u64> {
        self.services.get(service).and_then(|m| {
            let samples = m.latency_samples_ns.lock().unwrap();
            if samples.is_empty() {
                return None;
            }

            let mut sorted = samples.iter().copied().collect::<Vec<_>>();
            sorted.sort_unstable();
            let idx = ((sorted.len() as f64 * 0.99).ceil() as usize).saturating_sub(1);
            sorted.get(idx).copied()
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
