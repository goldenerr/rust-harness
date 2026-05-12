//! # 契约执行器（ContractEnforcer）
//!
//! ContractEnforcer 是 Harness 框架的**SLO（Service Level Objective）守护者**。
//! 它定期检查每个服务的实际指标是否违反了在 `ServiceContract` 中承诺的目标。
//!
//! ## 检查的维度
//!
//! 当前检查两项：
//!
//! | 违规类型     | 含义                         | 触发条件                            |
//! |-------------|------------------------------|-------------------------------------|
//! | ErrorRate   | 错误率超过承诺上限            | `实际错误率 > quality.error_rate_pct` |
//! | P99Latency  | P99 延迟超过承诺上限          | `实际 P99 > quality.p99_latency_ms`  |
//! | QpsExceeded | QPS 超过容量（预留）          | `实际 QPS > capacity.max_qps`        |
//! | CrashLoop   | 检测到崩溃循环（预留）        | CrashLoopDetector 触发               |
//!
//! ## 运行方式
//!
//! ContractEnforcer 以**后台协程**方式运行（每 30 秒），
//! 在 `Harness::serve()` 中启动。
//!
//! 检测到违规时：
//! - 每个违规记录一条 WARN 日志
//! - 如果存在违规，额外记录一条 ERROR 日志汇总

use crate::contract::ServiceContract;
use crate::evaluator::metrics::MetricsCollector;

/// 契约违规类型
#[derive(Debug, Clone)]
pub enum Violation {
    /// 错误率超限
    ErrorRate {
        /// 实际错误率（0.0 ~ 1.0）
        actual: f64,
        /// 承诺的错误率上限（0.0 ~ 1.0）
        limit: f64,
    },
    /// P99 延迟超限
    P99Latency {
        /// 实际 P99 延迟（毫秒）
        actual_ms: u64,
        /// 承诺的 P99 延迟上限（毫秒）
        limit_ms: u64,
    },
    /// QPS 超限（预留，当前未实现）
    QpsExceeded {
        /// 实际 QPS
        actual: u64,
        /// 承诺的 QPS 上限
        limit: u32,
    },
    /// 崩溃循环检测（预留，当前未启用）
    CrashLoop {
        /// 服务名称
        service: String,
    },
}

/// 让 Violation 能够格式化为人类可读的字符串
impl std::fmt::Display for Violation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Violation::ErrorRate { actual, limit } => {
                write!(
                    f,
                    "error rate {:.2}% exceeds limit {:.2}%",
                    actual * 100.0,
                    limit * 100.0
                )
            }
            Violation::P99Latency {
                actual_ms,
                limit_ms,
            } => {
                write!(
                    f,
                    "p99 latency {}ms exceeds limit {}ms",
                    actual_ms, limit_ms
                )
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

/// 契约执行器（无状态，纯函数集合）
///
/// 所有方法都是**静态方法**，不持有状态。
/// 状态在 `Evaluator.metrics` 和 `Evaluator.contracts` 中。
pub struct ContractEnforcer;

impl ContractEnforcer {
    /// 检查指标是否违反服务契约
    ///
    /// ## 参数
    ///
    /// - `contract`: 服务契约（包含 SLO 承诺值）
    /// - `metrics`: 指标收集器（包含实际运行数据）
    ///
    /// ## 返回值
    ///
    /// `Vec<Violation>` — 所有违规的列表。如果为空，表示服务正常运行。
    ///
    /// ## 检查流程
    ///
    /// 1. 从 MetricsCollector 获取实际错误率，与 contract.quality.error_rate_pct 比较
    /// 2. 从 MetricsCollector 获取近似 P99，与 contract.quality.p99_latency_ms 比较
    pub fn check(contract: &ServiceContract, metrics: &MetricsCollector) -> Vec<Violation> {
        let mut violations = Vec::new();

        // 检查错误率
        // error_rate_pct 是百分比（如 1.0 表示 1%），除以 100 转为小数
        let error_rate = metrics.error_rate(contract.name);
        let limit = contract.quality.error_rate_pct / 100.0;

        // limit > 0.0 是安全保护：如果设置为 0，不做错误率检查（避免误报）
        if limit > 0.0 && error_rate > limit {
            violations.push(Violation::ErrorRate {
                actual: error_rate,
                limit,
            });
        }

        // 检查 P99 延迟
        // p99_latency 返回纳秒，需要转为毫秒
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
