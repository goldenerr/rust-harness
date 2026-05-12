//! # 全局配置
//!
//! `HarnessConfig` 控制整个服务框架的全局行为。
//! 使用 `HarnessConfig::default()` 获取合理的默认值，
//! 然后用结构体更新语法覆盖需要的字段。
//!
//! ## 示例
//!
//! ```rust,ignore
//! let config = HarnessConfig {
//!     service_name: "my-api",
//!     metrics_port: 9091,
//!     ..HarnessConfig::default()  // 其余字段用默认值
//! };
//! ```

/// 服务框架的全局配置
///
/// 所有字段都是 `pub`，可以直接初始化或修改。
/// 参见 [`HarnessConfig::default`] 了解每个字段的默认值。
pub struct HarnessConfig {
    /// 服务名称，会在日志、追踪、Prometheus 指标中使用
    pub service_name: &'static str,

    /// 日志级别：`"trace"`, `"debug"`, `"info"`, `"warn"`, `"error"`
    /// 默认 `"info"` —— 生产环境推荐
    pub log_level: &'static str,

    /// OTLP（OpenTelemetry）导出端点 URL
    /// 例如 `"http://localhost:4317"`（gRPC）或 `"http://localhost:4318/v1/traces"`（HTTP）
    /// 如果为空字符串 `""`，则不启用追踪导出
    pub otel_endpoint: &'static str,

    /// Prometheus 指标暴露端口，默认 `9090`
    /// 启动后访问 `http://localhost:9090/metrics` 查看指标
    pub metrics_port: u16,

    /// 优雅关闭超时（秒）
    /// 收到 SIGTERM 后，在此时间内完成正在处理的请求，然后退出
    /// 默认 30 秒
    pub graceful_timeout_secs: u64,

    /// 崩溃循环检测窗口（秒）
    /// 在此时间窗口内如果重启超过 `crash_loop_max_restarts` 次，
    /// 则认为进入崩溃循环（crash loop）
    /// 默认 60 秒
    pub crash_loop_window_secs: u64,

    /// 崩溃循环检测阈值：窗口内最多允许的重启次数
    /// 超过则停止自动重启，防止无限重启浪费资源
    /// 默认 5 次
    pub crash_loop_max_restarts: u32,
}

impl Default for HarnessConfig {
    /// 创建默认配置
    ///
    /// | 字段                        | 默认值          | 说明                     |
    /// |-----------------------------|-----------------|--------------------------|
    /// | `service_name`              | `"harness-app"` | 服务名称                 |
    /// | `log_level`                 | `"info"`        | 日志级别                 |
    /// | `otel_endpoint`             | `""`            | 禁用 OTLP 导出           |
    /// | `metrics_port`              | `9090`          | Prometheus 指标端口      |
    /// | `graceful_timeout_secs`     | `30`            | 优雅关闭宽限期 30 秒     |
    /// | `crash_loop_window_secs`    | `60`            | 崩溃检测窗口 60 秒       |
    /// | `crash_loop_max_restarts`   | `5`             | 最多 5 次重启后停止      |
    fn default() -> Self {
        Self {
            service_name: "harness-app",
            log_level: "info",
            otel_endpoint: "",
            metrics_port: 9090,
            graceful_timeout_secs: 30,
            crash_loop_window_secs: 60,
            crash_loop_max_restarts: 5,
        }
    }
}
