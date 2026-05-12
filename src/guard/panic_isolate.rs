//! # 恐慌隔离（Panic Isolate）
//!
//! ## 背景
//!
//! 在 Rust 中，`panic!` 会导致当前**线程**崩溃（不是整个进程）。
//! 但如果你在 `async` 任务中 panic，Tokio 会捕获它并停止该 task。
//!
//! ## 当前状态
//!
//! ⚠️ 这个模块已实现但**未在 ServiceBus 中启用**。
//!
//! 原因：
//! 1. Tokio 已经自动处理 task panic（不影响其他 task）
//! 2. `catch_unwind` + `block_on` 在 async 上下文中会**死锁**
//!    （`block_on` 阻塞当前线程等待 future，而 future 需要当前线程运行）
//!
//! 保留此模块以便将来在非 Tokio 或特殊场景使用。

use std::future::Future;
use std::panic::{self, AssertUnwindSafe};

/// 异步恐慌隔离包装器
///
/// 用 `catch_unwind` 包裹一个 future，捕获其中的 panic。
///
/// ## ⚠️ 重要警告
///
/// 此函数使用 `block_on`，在 async 上下文中调用会**死锁**！
/// Tokio 已经自动处理 task panic，不需要额外的手动 panic 隔离。
///
/// ## 适用场景
///
/// 仅在非 Tokio 运行时或独立的线程池中使用。
pub async fn catch_panic<F, T>(future: F) -> Result<T, String>
where
    F: Future<Output = T>,
{
    // ⚠️ 注意：这里用 block_on 是因为 catch_unwind 需要同步闭包
    // 但这在 async 上下文中会死锁 —— 保留此代码仅供参考
    let result = panic::catch_unwind(AssertUnwindSafe(|| {
        let rt = tokio::runtime::Handle::current();
        rt.block_on(future)
    }));

    // 将 panic 消息转为可读的 String
    result.map_err(|e| {
        if let Some(s) = e.downcast_ref::<&str>() {
            s.to_string()
        } else if let Some(s) = e.downcast_ref::<String>() {
            s.clone()
        } else {
            "unknown panic".to_string()
        }
    })
}
