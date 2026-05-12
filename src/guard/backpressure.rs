//! # 背压守卫（Backpressure）
//!
//! ## 什么是背压？
//!
//! 背压是一种**过载保护**机制。当系统处理的并发请求数达到上限时，
//! 新的请求会被**立即拒绝**（而不是排队等待），防止系统被压垮。
//!
//! ## 为什么不用无界队列？
//!
//! 无界队列的问题：
//! 1. 请求堆积 → 内存耗尽
//! 2. 排队中的请求最终都会超时（白白浪费资源）
//! 3. 客户端等待很久才收到超时错误（用户体验差）
//!
//! **快速失败（fail fast）** 优于慢慢超时。
//!
//! ## 实现原理
//!
//! Harness 使用 Tokio 的 `Semaphore`（信号量）实现：
//! - `max_concurrency` 个"许可证"
//! - 每个请求处理前获取一个许可证
//! - 没有许可证时，新请求立即返回 503
//!
//!
//! 许可证总数 = max_concurrency:
//! - 请求1 占用许可证 => 处理中...
//! - 请求2 占用许可证 => 处理中...
//! - 请求3 占用许可证 => 处理中...
//! - 请求4 => 没有许可证 => HTTP 503

use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError};

/// 背压守卫
///
/// 限制同时处理的请求数量。
/// 当并发数达到上限时，新请求立即被拒绝。
pub struct BackpressureGuard {
    /// Tokio 信号量，`max_concurrency` 个许可证
    /// Arc 允许多个 BackpressureGuard 共享同一个信号量（如果需要）
    semaphore: Arc<Semaphore>,
    /// 获取许可证的超时时间。超时后请求被拒绝。
    timeout: std::time::Duration,
}

/// 背压许可证（RAII 守卫）
///
/// 当此结构体被 drop 时，自动释放信号量许可证。
/// 你不需要手动管理——请求处理完毕、此值离开作用域时自动释放。
#[derive(Debug)]
pub struct BackpressurePermit {
    _permit: OwnedSemaphorePermit,
}

/// 背压错误类型
#[derive(Debug)]
pub enum BackpressureError {
    /// 等待许可证超时 —— 当前没有空闲槽位
    Timeout,
    /// 信号量已关闭 —— 服务正在关闭
    Closed,
}

impl BackpressureGuard {
    /// 创建背压守卫
    ///
    /// 参数：
    /// - `max_concurrency`: 最大并发请求数
    /// - `acquire_timeout_ms`: 等待许可证的超时（毫秒）
    ///   设为 0 表示不等待——没有空闲槽位立即拒绝
    pub fn new(max_concurrency: u32, acquire_timeout_ms: u64) -> Self {
        Self {
            semaphore: Arc::new(Semaphore::new(max_concurrency as usize)),
            timeout: std::time::Duration::from_millis(acquire_timeout_ms),
        }
    }

    /// 尝试获取一个处理槽位（许可证）
    ///
    /// 返回 `Ok(permit)` = 获取成功，可以处理请求。
    /// 返回 `Err(...)` = 被拒绝：
    /// - `Timeout`：等待超时，系统繁忙
    /// - `Closed`：信号量已关闭，服务正在停止
    ///
    /// ⚠️ 注意：当前版本中，Evaluator 使用 `available()` 检查而非 `acquire()`，
    /// 所以 `acquire()` 方法用于未来更精细的控制。
    pub async fn acquire(&self) -> Result<BackpressurePermit, BackpressureError> {
        if self.timeout.is_zero() {
            return match self.semaphore.clone().try_acquire_owned() {
                Ok(permit) => Ok(BackpressurePermit { _permit: permit }),
                Err(TryAcquireError::NoPermits) => Err(BackpressureError::Timeout),
                Err(TryAcquireError::Closed) => Err(BackpressureError::Closed),
            };
        }

        match tokio::time::timeout(self.timeout, self.semaphore.clone().acquire_owned()).await {
            Ok(Ok(permit)) => Ok(BackpressurePermit { _permit: permit }),
            Ok(Err(_)) => Err(BackpressureError::Closed),
            Err(_) => Err(BackpressureError::Timeout),
        }
    }

    /// 查询当前可用的许可证数（用于监控）
    pub fn available(&self) -> usize {
        self.semaphore.available_permits()
    }
}
