//! # 日志初始化
//!
//! 配置 tracing-subscriber 用于结构化日志输出。
//!
//! 日志格式：**JSON**（每行一个 JSON 对象），方便被 ELK/Loki/Datadog 等采集。
//!
//! ## 日志级别
//!
//! 级别从低到高：`trace` < `debug` < `info` < `warn` < `error`
//!
//! 设置 `info` 时会过滤掉 debug 和 trace 日志。
//! 设置 `warn` 时只输出 warn 和 error。

pub use tracing_subscriber::{fmt, layer::SubscriberExt, EnvFilter};

/// 初始化日志系统
///
/// 参数：
/// - `service_name`: 服务名称，会作为 JSON 字段 `service` 输出
/// - `log_level`: 日志级别（"trace", "debug", "info", "warn", "error"）
///
/// ## 环境变量覆盖
///
/// 如果设置了 `RUST_LOG` 环境变量，会优先使用它覆盖 `log_level` 参数。
/// 例如：`RUST_LOG=harness=debug cargo run`
pub fn init_logging(service_name: &str, log_level: &str) {
    // 优先读取 RUST_LOG 环境变量，fallback 到代码中指定的级别
    let env_filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(log_level));

    // 构建 subscriber：env_filter 控制级别，json 格式输出
    let subscriber = tracing_subscriber::registry()
        .with(env_filter)
        .with(fmt::Layer::new().json());

    // set_global_default 只能调用一次，所以放在初始化阶段
    tracing::subscriber::set_global_default(subscriber)
        .expect("failed to set global tracing subscriber");

    tracing::info!(service = service_name, "logging initialized");
}
