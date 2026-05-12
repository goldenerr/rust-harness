//! # 熔断器（Circuit Breaker）
//!
//! ## 什么是熔断器？
//!
//! 熔断器是保护服务的一种**自动开关**。当下游服务连续出错时，
//! 熔断器会"跳闸"（断开电路），暂时拒绝所有请求，
//! 给下游恢复的时间。一段时间后自动尝试恢复。
//!
//! ## 三种状态
//!
//! ```text
//!      ┌──────────┐     连续失败 N 次     ┌──────────┐
//!      │  Closed  │ ──────────────────→  │   Open   │
//!      │ (正常)   │                      │ (熔断)   │
//!      └──────────┘                      └──────────┘
//!           ↑                                  │
//!           │         等待 timeout_secs 秒      │
//!           │                                  ↓
//!           │                          ┌──────────────┐
//!           └────── 连续成功 M 次 ─────│  HalfOpen    │
//!                                      │ (试探恢复)   │
//!                                      └──────────────┘
//! ```
//!
//! - **Closed（关闭）** = 正常状态，请求自由通过
//! - **Open（打开）** = 熔断状态，拒绝所有请求，立即返回错误
//! - **HalfOpen（半开）** = 试探恢复，允许少量请求通过
//!   - 成功 M 次 → 回到 Closed
//!   - 失败 1 次 → 回到 Open
//!
//! ## 为什么需要熔断？
//!
//! 假设你的服务依赖一个外部 API。当这个 API 挂了：
//! 1. 你的每个请求都会等待超时（比如 5 秒）
//! 2. 大量请求堆积，线程/连接池耗尽
//! 3. 你的整个服务崩溃（**级联故障**）
//!
//! 熔断器在检测到连续失败后**快速失败**（fail fast），
//! 阻止级联故障，保护你的服务。

use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::time::Instant;
use crate::contract::CircuitConfig;

/// 熔断器的三种状态
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CircuitState {
    /// 关闭状态（正常）— 请求自由通过
    Closed = 0,
    /// 打开状态（熔断）— 拒绝所有请求
    Open = 1,
    /// 半开状态（试探）— 允许少量请求通过
    HalfOpen = 2,
}

/// 熔断器
///
/// ## 线程安全
///
/// 熔断器用原子变量（`AtomicU8`, `AtomicU64`）实现无锁并发，
/// 但 `last_failure` 使用 `std::sync::Mutex`（标准互斥锁），
/// 因为 `Instant` 不是 `Copy` 类型，无法用原子操作。
///
/// ## 使用示例
///
/// ```rust,ignore
/// let cb = CircuitBreaker::new(CircuitConfig::default());
///
/// // 每个请求前检查
/// if cb.allow_request() {
///     // 放行，执行业务逻辑
///     if success {
///         cb.record_success();
///     } else {
///         cb.record_failure();
///     }
/// } else {
///     // 熔断中，快速返回错误
///     return Err("circuit open");
/// }
/// ```
pub struct CircuitBreaker {
    /// 当前状态（Closed=0, Open=1, HalfOpen=2），用 AtomicU8 实现无锁读写
    state: AtomicU8,
    /// 失败计数（Closed 状态下累计）
    failure_count: AtomicU64,
    /// 成功计数（HalfOpen 状态下累计）
    success_count: AtomicU64,
    /// 最后一次失败的时间，用于判断 Open→HalfOpen 的冷却时间
    last_failure: std::sync::Mutex<Instant>,
    /// 熔断配置（阈值、超时等）
    config: CircuitConfig,
}

impl CircuitBreaker {
    /// 创建一个新的熔断器
    ///
    /// 初始状态：Closed（正常），计数全部归零。
    pub fn new(config: CircuitConfig) -> Self {
        Self {
            state: AtomicU8::new(CircuitState::Closed as u8),
            failure_count: AtomicU64::new(0),
            success_count: AtomicU64::new(0),
            last_failure: std::sync::Mutex::new(Instant::now()),
            config,
        }
    }

    /// 检查是否允许此请求通过
    ///
    /// - Closed 状态：始终允许
    /// - Open 状态：检查冷却时间是否已过
    ///   - 已过 → 转为 HalfOpen，放行
    ///   - 未过 → 拒绝
    /// - HalfOpen 状态：始终允许（已经在试探恢复了）
    ///
    /// 返回 `true` = 放行，`false` = 熔断拒绝
    pub fn allow_request(&self) -> bool {
        match self.load_state() {
            CircuitState::Closed => true,
            CircuitState::Open => {
                // 检查冷却时间是否已过
                let elapsed = self.last_failure.lock().unwrap().elapsed().as_secs();
                if elapsed >= self.config.timeout_secs {
                    // 冷却时间已过，转为 HalfOpen 开始试探
                    self.state
                        .store(CircuitState::HalfOpen as u8, Ordering::SeqCst);
                    true
                } else {
                    // 还在冷却中，拒绝请求
                    false
                }
            }
            CircuitState::HalfOpen => true,
        }
    }

    /// 记录一次成功
    ///
    /// 只在 HalfOpen 状态下有意义：
    /// - 累计成功次数达到 `success_threshold` → 恢复到 Closed 状态
    /// - 同时清零失败和成功计数
    ///
    /// Closed 状态下调用此方法无效果。
    pub fn record_success(&self) {
        if matches!(self.load_state(), CircuitState::HalfOpen) {
            let count = self.success_count.fetch_add(1, Ordering::SeqCst) + 1;
            if count >= self.config.success_threshold as u64 {
                // 连续成功次数达标，恢复健康
                self.state
                    .store(CircuitState::Closed as u8, Ordering::SeqCst);
                // 重置所有计数器
                self.failure_count.store(0, Ordering::SeqCst);
                self.success_count.store(0, Ordering::SeqCst);
            }
        }
    }

    /// 记录一次失败
    ///
    /// - Closed 状态：累计失败次数，达到 `failure_threshold` → 转为 Open
    /// - HalfOpen 状态：一次失败就回到 Open（保守策略）
    /// - 同时记录失败时间（用于 Open→HalfOpen 的冷却计时）
    pub fn record_failure(&self) {
        let count = self.failure_count.fetch_add(1, Ordering::SeqCst) + 1;
        // 更新最后失败时间
        *self.last_failure.lock().unwrap() = Instant::now();
        if count >= self.config.failure_threshold as u64 {
            self.state
                .store(CircuitState::Open as u8, Ordering::SeqCst);
        }
    }

    /// 获取当前状态（用于监控/日志）
    pub fn state(&self) -> CircuitState {
        self.load_state()
    }

    /// 将 AtomicU8 解码为 CircuitState 枚举
    fn load_state(&self) -> CircuitState {
        match self.state.load(Ordering::SeqCst) {
            0 => CircuitState::Closed,
            1 => CircuitState::Open,
            2 => CircuitState::HalfOpen,
            _ => CircuitState::Closed, // 安全兜底：未知值视为 Closed
        }
    }
}
