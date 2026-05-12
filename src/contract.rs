//! # 服务契约（ServiceContract）
//!
//! **契约 = 你对服务质量的承诺。** 它告诉 Harness 框架：
//!
//! - 你的服务能承受多少 QPS？（`capacity.max_qps`）
//! - 你的服务 P99 延迟上限是多少？（`quality.p99_latency_ms`）
//! - 错误率超过多少要告警？（`quality.error_rate_pct`）
//! - 出错了怎么办？（`resilience.on_failure`）
//!
//! Harness 的 Evaluator 和 ContractEnforcer 会持续监控你的服务
//! 是否遵守契约。违反时会记录告警日志。
//!
//! ## 快速使用
//!
//! ```rust,ignore
//! // 默认契约：1000 QPS, 100ms P99, 1% 错误率
//! let contract = ServiceContract::new("my-service");
//!
//! // Builder 模式自定义
//! let contract = ServiceContract::new("my-service")
//!     .qps(5000)          // 5000 QPS
//!     .p99(50)            // P99 延迟 < 50ms
//!     .on_failure(FailureAction::Degrade);  // 失败时降级而非重启
//! ```

use serde::{Deserialize, Serialize};

/// 服务契约 —— 定义了服务的容量、质量、健康和弹性四个维度的承诺
///
/// ## 四个维度
///
/// | 维度      | 字段        | 含义                         |
/// |-----------|-------------|------------------------------|
/// | 容量      | `capacity`  | QPS 上限、并发连接数上限      |
/// | 质量      | `quality`   | P99 延迟、错误率、内存上限   |
/// | 健康      | `health`    | 健康检查间隔、超时、阈值     |
/// | 弹性      | `resilience`| 熔断配置、限流配置、失败动作  |
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServiceContract {
    /// 服务名称，用于日志、指标、路由匹配
    pub name: &'static str,

    /// 容量契约 —— 你的服务能承受多少负载
    pub capacity: CapacityContract,

    /// 质量契约 —— 你的服务承诺的 SLO（Service Level Objective）
    pub quality: QualityContract,

    /// 健康契约 —— 健康检查的策略
    pub health: HealthContract,

    /// 弹性契约 —— 出错时如何保护自己和上游
    pub resilience: ResilienceContract,
}

/// 容量契约：定义服务能承受的最大负载
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CapacityContract {
    /// 每秒最大请求数（QPS, Queries Per Second）
    /// 超过此值的请求会被令牌桶限流拒绝（HTTP 503）
    /// 默认：1000
    pub max_qps: u32,

    /// 最大并发请求数
    /// 超过此值的请求会被背压守卫拒绝（HTTP 503）
    /// 默认：100
    pub max_concurrency: u32,
}

/// 质量契约：定义服务的 SLO（Service Level Objective）
///
/// ContractEnforcer 每隔 30 秒检查一次，违反会记录 ERROR 日志。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QualityContract {
    /// P99 延迟上限（毫秒）
    /// 99% 的请求延迟应小于此值
    /// 默认：100ms
    pub p99_latency_ms: u64,

    /// 错误率上限（百分比，如 1.0 表示 1%）
    /// 错误 = HTTP 5xx 或 `handler()` 返回 `Err(...)`
    /// 默认：1.0%
    pub error_rate_pct: f64,

    /// 最大内存使用（MB），预留字段，当前未强制执行
    /// 默认：128MB
    pub max_memory_mb: u64,

    /// 单次请求处理超时（毫秒）
    /// 超过此时间后，ServiceBus 返回 HTTP 504 并记录一次错误
    /// 默认：30000ms
    pub request_timeout_ms: u64,
}

/// 健康契约：定义健康检查的策略
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HealthContract {
    /// 健康检查间隔（秒）
    /// 默认：10 秒
    pub interval_secs: u64,

    /// 健康检查超时（毫秒）
    /// 如果 `health()` 调用超过此时间未返回，视为不健康
    /// 默认：1000ms
    pub timeout_ms: u64,

    /// 从 Unhealthy 恢复到 Healthy 需要的连续健康检查次数
    /// 默认：2 次
    pub healthy_threshold: u8,

    /// 从 Healthy 降级到 Unhealthy 需要的连续失败次数
    /// 默认：3 次
    pub unhealthy_threshold: u8,
}

/// 弹性契约：出错时如何保护自己
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResilienceContract {
    /// 熔断器配置（失败几次后打开？多久后尝试恢复？）
    pub circuit_breaker: CircuitConfig,

    /// 限流配置（预留字段，实际限流使用 `capacity.max_qps`）
    /// `capacity.max_qps` 是用户直觉的 QPS 设置，
    /// 此字段保留给未来更细粒度的限流规则
    pub rate_limit: RateLimitConfig,

    /// 失败后的动作
    pub on_failure: FailureAction,
}

/// 失败后系统采取的动作
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum FailureAction {
    /// 让进程 panic（不推荐，除非你需要 crash-only 设计）
    Panic,

    /// 降级 —— 返回降级响应（如缓存数据），不影响其他服务
    Degrade,

    /// 重启 —— 终止当前进程，由进程管理器（如 systemd、k8s）重启
    /// ⚠️ 这是最重的处理方式，请谨慎使用
    Restart,
}

/// 熔断器配置
///
/// 熔断器有三个状态：
/// - **Closed**（关闭 = 正常）：请求正常通过
/// - **Open**（打开 = 熔断）：拒绝所有请求
/// - **HalfOpen**（半开 = 试探）：允许少量请求通过，成功则恢复 Closed，失败则回到 Open
///
/// 状态转换：
/// ```text
/// Closed ──(失败 N 次)──→ Open ──(等待 timeout 秒)──→ HalfOpen
///   ↑                                                      │
///   └──────────────(成功 M 次)──────────────────────────────┘
/// ```
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CircuitConfig {
    /// 失败阈值：连续失败多少次后打开熔断器
    /// 在 Closed 状态下，连续 `failure_threshold` 次失败 → 转为 Open
    /// 默认：5 次
    pub failure_threshold: u32,

    /// 成功阈值：在 HalfOpen 状态下，连续多少次成功后恢复 Closed
    /// 默认：2 次
    pub success_threshold: u32,

    /// 熔断超时（秒）：Open 状态持续多久后自动转为 HalfOpen
    /// ⚠️ 不要设为 0 —— 0 表示立即从 Open 转到 HalfOpen，没有冷却时间
    /// 默认：30 秒
    pub timeout_secs: u64,
}

impl Default for CircuitConfig {
    fn default() -> Self {
        Self {
            failure_threshold: 5,
            success_threshold: 2,
            timeout_secs: 30,
        }
    }
}

/// 限流配置（预留字段，当前限流使用 `capacity.max_qps`）
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RateLimitConfig {
    /// 每秒最大请求数
    /// ⚠️ **注意**：当前实际限流使用的是 `capacity.max_qps`，
    /// 此字段保留给未来更细粒度的限流规则（如按用户、按 IP 限流）
    /// 默认：1000
    pub max_requests_per_second: u32,
}

impl Default for RateLimitConfig {
    fn default() -> Self {
        Self {
            max_requests_per_second: 1000,
        }
    }
}

impl ServiceContract {
    /// 创建一个新的服务契约，使用合理的默认值
    ///
    /// | 字段                  | 默认值     |
    /// |-----------------------|-----------|
    /// | 最大 QPS              | 1000      |
    /// | 最大并发              | 100       |
    /// | P99 延迟              | 100ms     |
    /// | 错误率上限            | 1%        |
    /// | 健康检查间隔          | 10s       |
    /// | 熔断失败阈值          | 5 次      |
    /// | 熔断超时              | 30s       |
    /// | 失败动作              | Restart   |
    pub fn new(name: &'static str) -> Self {
        ServiceContract {
            name,
            capacity: CapacityContract {
                max_qps: 1000,
                max_concurrency: 100,
            },
            quality: QualityContract {
                p99_latency_ms: 100,
                error_rate_pct: 1.0,
                max_memory_mb: 128,
                request_timeout_ms: 30_000,
            },
            health: HealthContract {
                interval_secs: 10,
                timeout_ms: 1000,
                healthy_threshold: 2,
                unhealthy_threshold: 3,
            },
            resilience: ResilienceContract {
                circuit_breaker: CircuitConfig::default(),
                rate_limit: RateLimitConfig::default(),
                on_failure: FailureAction::Restart,
            },
        }
    }

    /// Builder 方法：设置最大 QPS
    ///
    /// 这会同时更新 `capacity.max_qps`（用于容量规划）
    /// 和 `rate_limiters` 中的令牌桶速率（用于实际限流）。
    pub fn qps(mut self, v: u32) -> Self {
        self.capacity.max_qps = v;
        self
    }

    /// Builder 方法：设置 P99 延迟上限（毫秒）
    pub fn p99(mut self, v: u64) -> Self {
        self.quality.p99_latency_ms = v;
        self
    }

    /// Builder 方法：设置单次请求处理超时（毫秒）
    pub fn request_timeout_ms(mut self, v: u64) -> Self {
        self.quality.request_timeout_ms = v;
        self
    }

    /// Builder 方法：设置失败后的动作
    pub fn on_failure(mut self, v: FailureAction) -> Self {
        self.resilience.on_failure = v;
        self
    }
}
