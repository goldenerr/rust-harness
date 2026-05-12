//! # 健康检查器（HealthChecker）
//!
//! HealthChecker 是一个**后台协程**，定期调用所有已注册服务的 `health()` 方法，
//! 追踪每个服务的健康状态变化。
//!
//! ## 工作流程
//!
//! 每 10 秒，对每个注册的服务：
//! 1. 调用 service.health()
//! 2. 把返回值映射为 HealthState
//! 3. 如果状态发生变化 => 记录 INFO 日志
//! 4. 更新状态快照
//!
//! ## 健康状态转换规则
//!
//! | 旧状态     | health() 返回  | 新状态     | 说明                   |
//! |------------|---------------|------------|------------------------|
//! | 任意       | Healthy       | Healthy    | 立即恢复（简化版）     |
//! | 任意       | Degraded      | Degraded   | 记录 WARN，但不熔断    |
//! | 任意       | Unhealthy     | Unhealthy  | 记录 ERROR              |
//!
//! ⚠️ 注意：当前实现是简化版，不实现"连续 N 次检测"的防抖逻辑。
//! 防抖阈值（healthy_threshold / unhealthy_threshold）定义在 ServiceContract 中，
//! 留给未来版本实现。

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::RwLock;
use tokio::time;
use crate::service::{Service, HealthStatus};

/// 简化的健康状态（三态）
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HealthState {
    /// 健康
    Healthy,
    /// 降级（部分功能不可用）
    Degraded,
    /// 不健康（服务不可用）
    Unhealthy,
}

/// 健康检查器
///
/// 持有服务注册表和状态快照，定期运行健康检查循环。
pub struct HealthChecker {
    /// 服务注册表：service_name → service 实例
    /// ServiceBus 在 register() 时会把服务添加到这里
    services: Arc<RwLock<HashMap<String, Arc<dyn Service>>>>,

    /// 健康检查间隔，默认 10 秒
    interval: Duration,

    /// 每个服务的当前健康状态
    /// 当状态发生变化时，HealthChecker 会记录 INFO 日志
    states: Arc<RwLock<HashMap<String, HealthState>>>,
}

impl HealthChecker {
    /// 创建一个新的 HealthChecker
    ///
    /// 参数：
    /// - `interval`: 健康检查间隔（如 `Duration::from_secs(10)`）
    pub fn new(interval: Duration) -> Self {
        Self {
            services: Arc::new(RwLock::new(HashMap::new())),
            interval,
            states: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// 获取服务注册表的引用
    ///
    /// ServiceBus 通过此引用在 register() 时添加服务。
    /// 返回的是 `Arc<RwLock<HashMap>>` 的克隆（共享所有权）。
    pub fn registry(&self) -> Arc<RwLock<HashMap<String, Arc<dyn Service>>>> {
        self.services.clone()
    }

    /// 获取状态快照的引用（用于测试和监控）
    pub fn states(&self) -> &Arc<RwLock<HashMap<String, HealthState>>> {
        &self.states
    }

    /// 启动健康检查循环（不会返回，直到程序退出）
    ///
    /// 这是一个**无限循环**，应该通过 `tokio::spawn` 在后台运行。
    ///
    /// 每 `interval` 秒执行一次：
    /// 1. 遍历所有已注册的服务
    /// 2. 调用 `service.health()` 获取健康状态
    /// 3. 将返回值映射为 `HealthState`
    /// 4. 如果状态发生变化，记录日志
    /// 5. 更新状态快照
    pub async fn run(self: Arc<Self>) {
        let mut tick = time::interval(self.interval);
        loop {
            // 等待下一个检查时间点
            tick.tick().await;

            // 获取服务列表的读锁
            let services = self.services.read().await;
            // 获取状态快照的写锁
            let mut states = self.states.write().await;

            for (name, svc) in services.iter() {
                // 调用服务的 health() 方法
                let status = svc.health().await;

                // 将 HealthStatus 映射为 HealthState
                let new_state = match status {
                    HealthStatus::Healthy => HealthState::Healthy,
                    HealthStatus::Degraded { ref reason } => {
                        tracing::warn!(service = name, reason, "service degraded");
                        HealthState::Degraded
                    }
                    HealthStatus::Unhealthy { ref reason } => {
                        tracing::error!(service = name, reason, "service unhealthy");
                        HealthState::Unhealthy
                    }
                };

                // 检测状态变化并记录日志
                if let Some(old) = states.get(name) {
                    if *old != new_state {
                        tracing::info!(
                            service = name,
                            from = ?old,
                            to = ?new_state,
                            "health state transition"
                        );
                    }
                }

                // 更新状态快照
                states.insert(name.clone(), new_state);
            }
        }
    }
}
