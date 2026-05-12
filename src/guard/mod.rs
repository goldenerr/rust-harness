//! # 守卫模块（Guard）
//!
//! Harness 提供了**五道防线**来保护你的服务：
//!
//! | 防线         | 文件              | 机制                      | 状态    |
//! |--------------|-------------------|---------------------------|---------|
//! | 限流         | `rate_limit`      | 令牌桶（TokenBucket）      | ✅ 启用 |
//! | 背压         | `backpressure`    | Tokio 信号量（Semaphore）  | ✅ 启用 |
//! | 熔断         | `circuit_breaker` | 状态机（Closed→Open→HalfOpen） | ✅ 启用 |
//! | 恐慌隔离     | `panic_isolate`   | `catch_unwind`             | ⚠️ 未启用 |
//! | 崩溃循环检测 | `crash_loop`      | 时间窗口+重启计数          | ⚠️ 未启用 |
//! | 优雅关闭     | `graceful_shutdown`| SIGTERM → drain → exit    | ⚠️ 未启用 |
//!
//! 前三道防线会在每个请求经过 ServiceBus 时自动调用（通过 `Evaluator.pre_check()`）。
//! 后三道防线是预留的，用于更高级的部署场景。

pub mod backpressure;
pub mod circuit_breaker;
pub mod crash_loop;
pub mod graceful_shutdown;
pub mod panic_isolate;
pub mod rate_limit;
