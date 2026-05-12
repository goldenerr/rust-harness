//! # 优雅关闭（Graceful Shutdown）
//!
//! ## 什么是优雅关闭？
//!
//! 当你按 Ctrl+C 或收到 SIGTERM 信号时，服务不应该**立即**终止。
//! 优雅关闭的流程是：
//!
//! 1. **停止接受新请求**（设置 draining 标志）
//! 2. **等待正在处理的请求完成**（在 graceful_timeout 内）
//! 3. **关闭连接、刷新日志、清理资源**
//! 4. **退出进程**
//!
//! ## 为什么重要？
//!
//! - 避免请求中途断开（客户端收到 connection reset）
//! - 避免数据丢失（如正在写入数据库的事务）
//! - 负载均衡器有足够时间把此节点摘除
//!
//! ## 当前状态
//!
//! ⚠️ 此模块已实现但**未在 ServiceBus 中启用**。
//! Axum 自带的 `with_graceful_shutdown` 已经提供了基础的优雅关闭。
//! 此模块为将来需要自定义 drain 逻辑的场景预留。

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

/// 优雅关闭控制器
pub struct GracefulShutdown {
    /// 是否正在排空（draining = 不接受新请求）
    draining: Arc<AtomicBool>,
    /// 排空宽限期（在这段时间内等待现有请求完成）
    graceful_timeout: Duration,
}

impl GracefulShutdown {
    /// 创建优雅关闭控制器
    ///
    /// 参数：
    /// - `graceful_timeout_secs`: 排空宽限期（秒），如 30 秒
    pub fn new(graceful_timeout_secs: u64) -> Self {
        Self {
            draining: Arc::new(AtomicBool::new(false)),
            graceful_timeout: Duration::from_secs(graceful_timeout_secs),
        }
    }

    /// 检查是否正在排空
    ///
    /// 如果返回 `true`，ServiceBus 应该拒绝所有新请求（返回 503）。
    pub fn is_draining(&self) -> bool {
        self.draining.load(Ordering::SeqCst)
    }

    /// 获取 draining 标志的副本（供其他组件检查）
    pub fn draining_flag(&self) -> Arc<AtomicBool> {
        self.draining.clone()
    }

    /// 等待关闭信号并执行排空流程
    ///
    /// 流程：
    /// 1. 等待 SIGTERM / Ctrl+C
    /// 2. 设置 draining = true（ServiceBus 开始拒绝新请求）
    /// 3. 等待 graceful_timeout 秒（让现有请求完成）
    /// 4. 函数返回（进程退出）
    pub async fn wait_for_signal(self) {
        // 等待操作系统信号
        let _ = tokio::signal::ctrl_c().await;
        tracing::info!("received shutdown signal, draining...");

        // 设置排空标志，ServiceBus 将拒绝新请求
        self.draining.store(true, Ordering::SeqCst);

        // 等待宽限期结束
        tokio::time::sleep(self.graceful_timeout).await;
        tracing::info!("shutdown complete");
    }
}
