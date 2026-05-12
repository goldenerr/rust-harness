//! # 崩溃循环检测器（Crash Loop Detector）
//!
//! ## 什么是崩溃循环？
//!
//! 当一个服务进程启动后立即崩溃，被自动重启后又崩溃，如此反复，
//! 就进入了**崩溃循环（Crash Loop）**。这会导致：
//!
//! - CPU 浪费在反复启动/崩溃上
//! - 日志被刷屏
//! - 下游服务不断重连
//!
//! ## 检测逻辑
//!
//! 记录每次重启的时间戳。如果在 `window_secs` 时间窗口内
//! 重启次数超过 `max_restarts`，则认为进入崩溃循环，应停止自动重启。
//!
//!
//! 时间轴: R1-R2-R3-R4-R5-R6 ->
//! 窗口内 5次重启 > max_restarts=4 => CrashLoop!
//!
//! ⚠️ 注意：当前版本中 CrashLoopDetector 已实现但**未在 ServiceBus 中启用**，
//! 因为 Tokio 的 task panic 不会导致整个进程退出。启用时机：配合进程管理器（systemd/k8s）使用。

use std::time::Instant;

/// 崩溃循环检测器
pub struct CrashLoopDetector {
    /// 检测窗口（秒），如 60 秒
    window_secs: u64,
    /// 窗口内允许的最大重启次数，如 5 次
    max_restarts: u32,
    /// 最近的重启时间戳列表（只保留窗口内的）
    restarts: Vec<Instant>,
}

impl CrashLoopDetector {
    /// 创建崩溃循环检测器
    ///
    /// 参数：
    /// - `window_secs`: 时间窗口大小（秒）
    /// - `max_restarts`: 窗口内允许的最大重启次数
    pub fn new(window_secs: u64, max_restarts: u32) -> Self {
        Self {
            window_secs,
            max_restarts,
            restarts: Vec::new(),
        }
    }

    /// 记录一次重启，返回是否检测到崩溃循环
    ///
    /// 工作流程：
    /// 1. 清理窗口外的旧记录
    /// 2. 添加当前重启时间
    /// 3. 检查窗口内重启次数是否超限
    ///
    /// 返回 `true` = 检测到崩溃循环，应该停止重启
    /// 返回 `false` = 正常，可以继续重启
    pub fn record_restart(&mut self) -> bool {
        let now = Instant::now();
        let window = std::time::Duration::from_secs(self.window_secs);

        // 清理窗口外的旧记录（只保留最近 window_secs 内的记录）
        self.restarts.retain(|t| now - *t < window);

        // 添加当前重启时间
        self.restarts.push(now);

        // 窗口内重启次数 > max_restarts → 崩溃循环
        self.restarts.len() > self.max_restarts as usize
    }
}
