//! # 评估器（Evaluator）
//!
//! Evaluator 是整个框架的**运行时守护者**。它实现了三层 Agent 架构中
//! "Evaluator" 的角色 —— 持续监控和评估服务行为。
//!
//! ## 子模块
//!
//! | 模块       | 文件        | 作用                                       |
//! |------------|-------------|--------------------------------------------|
//! | 健康检查   | `health`    | 定期调用 `health()`，追踪状态变化           |
//! | 指标收集   | `metrics`   | 记录请求数/错误率/延迟/P99                 |
//! | 追踪分析   | `trace`     | 预留：OTLP 追踪数据分析                    |
//! | 契约执行   | `enforcer`  | 定期检查指标是否违反契约，记录告警         |
//!
//! ## 核心流程
//!
//! 每个请求的处理流水线：
//! - pre_check()  => [限流 => 熔断 => 背压]
//! - handle()     => 业务逻辑
//! - post_check() => 记录指标 + 更新熔断器状态
//!
//! ## 守卫存储
//!
//! Evaluator 为每个已注册的服务维护独立的守卫实例：
//! - `rate_limiters`: `服务名 → TokenBucket`（限流）
//! - `circuit_breakers`: `服务名 → CircuitBreaker`（熔断）
//! - `backpressure_guards`: `服务名 → BackpressureGuard`（背压）
//!
//! 每个服务的守卫是**独立的**——一个服务的限流不影响另一个。

pub mod enforcer;
pub mod health;
pub mod metrics;
pub mod trace;

use dashmap::DashMap;
use std::sync::{Arc, Mutex, RwLock};

use crate::contract::ServiceContract;
use crate::evaluator::metrics::MetricsCollector;
use crate::guard::backpressure::{BackpressureError, BackpressureGuard, BackpressurePermit};
use crate::guard::circuit_breaker::CircuitBreaker;
use crate::guard::rate_limit::TokenBucket;

/// 评估器的动作 —— 决定对请求做什么
///
/// 按严重程度从小到大排列（`#[derive(PartialOrd, Ord)]`）。
/// 在 pre_check 中，多个守卫可能同时触发，
/// Evaluator 会选择最严重的动作。
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum EvaluatorAction {
    /// 无事发生 —— 继续正常处理
    None = 0,
    /// 告警 —— 放行但记录 WARN（如接近限流阈值）
    Alert = 1,
    /// 限流 —— 拒绝（HTTP 503），令牌桶已空
    RateLimit = 2,
    /// 背压 —— 拒绝（HTTP 503），并发槽已满
    Backpressure = 3,
    /// 熔断 —— 拒绝（HTTP 503），熔断器已打开
    CircuitBreak = 4,
    /// 降级 —— 返回降级响应（如缓存的数据）
    Degrade = 5,
    /// 重启 —— 触发进程重启
    Restart = 6,
    /// 崩溃循环停止 —— 不再重启，防止无限循环
    CrashLoopStop = 7,
}

/// 请求通过守卫链后需要持有的资源。
///
/// 当前只包含背压许可证；当它被 drop 时，并发槽位自动释放。
#[derive(Debug)]
pub struct PreCheckPermit {
    _backpressure: Option<BackpressurePermit>,
}

impl PreCheckPermit {
    fn new(backpressure: Option<BackpressurePermit>) -> Self {
        Self {
            _backpressure: backpressure,
        }
    }
}

impl PartialEq for PreCheckPermit {
    fn eq(&self, _other: &Self) -> bool {
        false
    }
}

/// 评估器：运行时守卫和指标中心
///
/// ## 设计要点
///
/// - 守卫存储在 `DashMap`（高并发 HashMap）中，支持无锁读取
/// - `TokenBucket` 用 `Mutex` 包裹，因为它的 `try_acquire` 需要 `&mut self`
/// - `CircuitBreaker` 和 `BackpressureGuard` 内部已处理并发，用 `Arc` 共享即可
pub struct Evaluator {
    /// 指标收集器（共享），记录所有服务的请求/错误/延迟
    pub metrics: Arc<MetricsCollector>,

    /// 每个服务的令牌桶限流器
    /// DashMap + Mutex：DashMap 提供并发安全的 key-value 存储，
    /// Mutex 保护 TokenBucket 的内部可变性
    rate_limiters: DashMap<String, Mutex<TokenBucket>>,

    /// 每个服务的熔断器
    /// CircuitBreaker 内部用原子变量实现，Arc 多共享即可
    circuit_breakers: DashMap<String, Arc<CircuitBreaker>>,

    /// 每个服务的背压守卫
    /// BackpressureGuard 内部用 Arc<Semaphore>，多共享即可
    backpressure_guards: DashMap<String, Arc<BackpressureGuard>>,

    /// 所有已注册的契约（供后台 ContractEnforcer 定期扫描）
    /// RwLock 因为写入少（注册时）读取多（每 30 秒一次）
    contracts: RwLock<Vec<ServiceContract>>,
}

impl Evaluator {
    /// 创建一个新的 Evaluator（所有守卫集合初始为空）
    pub fn new() -> Self {
        Self {
            metrics: Arc::new(MetricsCollector::new()),
            rate_limiters: DashMap::new(),
            circuit_breakers: DashMap::new(),
            backpressure_guards: DashMap::new(),
            contracts: RwLock::new(Vec::new()),
        }
    }

    /// 为指定服务注册守卫
    ///
    /// 从 `ServiceContract` 中读取配置，创建对应的守卫实例：
    /// - 令牌桶：使用 `capacity.max_qps` 作为 QPS 上限和桶容量
    /// - 熔断器：使用 `resilience.circuit_breaker` 配置
    /// - 背压守卫：使用 `capacity.max_concurrency`，获取超时 1 秒
    ///
    /// ⚠️ 限流使用 `capacity.max_qps`，不是 `resilience.rate_limit.max_requests_per_second`。
    /// 后者是预留字段，用于未来更细粒度的限流规则。
    pub fn register_contract(&self, contract: &ServiceContract) {
        let name = contract.name.to_string();

        // 将契约存入列表（供 ContractEnforcer 定期检查）
        self.contracts.write().unwrap().push(contract.clone());

        // 创建令牌桶：max_qps 既是桶容量也是补充速率
        // 也可以设置不同的容量和速率，但这里简化为相等
        let rl_qps = contract.capacity.max_qps;
        self.rate_limiters.insert(
            name.clone(),
            Mutex::new(TokenBucket::new(rl_qps, rl_qps as f64)),
        );

        // 创建熔断器
        self.circuit_breakers.insert(
            name.clone(),
            Arc::new(CircuitBreaker::new(
                contract.resilience.circuit_breaker.clone(),
            )),
        );

        // 创建背压守卫：并发上限 = max_concurrency，获取超时 = 0（快速失败）
        self.backpressure_guards.insert(
            name,
            Arc::new(BackpressureGuard::new(contract.capacity.max_concurrency, 0)),
        );
    }

    /// 获取所有已注册契约的快照
    ///
    /// 供后台 ContractEnforcer 定期扫描使用（每 30 秒一次）。
    /// 返回的是 `Vec<ServiceContract>` 的克隆，不持有锁。
    pub fn contracts_snapshot(&self) -> Vec<ServiceContract> {
        self.contracts.read().unwrap().clone()
    }

    /// 请求前守卫链：限流 → 熔断 → 背压
    ///
    /// 三个守卫**按顺序**检查，任何一个拒绝就立即返回 `Err(action)`。
    /// 返回 `Ok(())` 表示通过所有检查，请求可以继续处理。
    ///
    /// ## 守卫检查顺序的理由
    ///
    /// 1. **限流**放最前面 — 它最轻量（原子操作），能最早过滤掉超量请求
    /// 2. **熔断**在中间 — 当下游已经挂了，不需要再浪费令牌
    /// 3. **背压**在最后 — 检查是否有空闲槽位，需要异步等待
    pub async fn pre_check(
        &self,
        contract: &ServiceContract,
    ) -> Result<PreCheckPermit, EvaluatorAction> {
        // 1️⃣ 限流检查（令牌桶）
        // 注意：这里用 `get` 而非 `entry`，因为守卫在 register_contract 时已创建
        if let Some(bucket) = self.rate_limiters.get(contract.name) {
            // lock() 获取 Mutex 锁，unrap() 是安全的（只有 panic 才会 poison）
            if !bucket.lock().unwrap().try_acquire() {
                tracing::warn!(service = contract.name, "rate limited");
                return Err(EvaluatorAction::RateLimit);
            }
        }

        // 2️⃣ 熔断检查
        if let Some(cb) = self.circuit_breakers.get(contract.name) {
            // allow_request() 是无锁的（原子操作），非常快
            if !cb.allow_request() {
                tracing::warn!(service = contract.name, "circuit open");
                return Err(EvaluatorAction::CircuitBreak);
            }
        }

        // 3️⃣ 背压检查（并发上限）
        let backpressure = if let Some(bp) = self.backpressure_guards.get(contract.name) {
            match bp.acquire().await {
                Ok(permit) => Some(permit),
                Err(BackpressureError::Timeout | BackpressureError::Closed) => {
                    tracing::warn!(service = contract.name, "backpressure");
                    return Err(EvaluatorAction::Backpressure);
                }
            }
        } else {
            None
        };

        Ok(PreCheckPermit::new(backpressure))
    }

    /// 请求后处理：记录指标 + 更新熔断器状态
    ///
    /// 无论请求成功还是失败，都会调用此方法。
    ///
    /// 参数：
    /// - `contract`: 服务契约
    /// - `duration`: 请求处理耗时
    /// - `is_error`: 是否出错（HTTP 5xx 或 handler 返回 Err）
    pub fn post_check(
        &self,
        contract: &ServiceContract,
        duration: std::time::Duration,
        is_error: bool,
    ) {
        // 记录指标到 MetricsCollector（并发安全）
        self.metrics.record(contract.name, duration, is_error);

        // 更新熔断器状态
        if let Some(cb) = self.circuit_breakers.get(contract.name) {
            if is_error {
                cb.record_failure();
            } else {
                cb.record_success();
            }
        }
    }
}
