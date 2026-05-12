//! # OTLP 追踪初始化
//!
//! OTLP（OpenTelemetry Protocol）是 OpenTelemetry 的标准导出协议。
//! 此模块将 Harness 的 tracing span 导出到 OTLP 接收端
//! （如 Jaeger、Tempo、Datadog Agent）。
//!
//! ## 配置
//!
//! 在 `HarnessConfig` 中设置 `otel_endpoint`：
//! - 留空 `""` → 不启动 OTLP 导出（默认）
//! - 设置 URL → 启动 HTTP OTLP 导出
//!
//! 示例端点：
//! - Jaeger: `"http://localhost:4318/v1/traces"`
//! - Grafana Tempo: `"http://tempo:4318/v1/traces"`

use opentelemetry::trace::TracerProvider as _;
use opentelemetry_otlp::WithExportConfig;

/// 初始化 OTLP 追踪导出
///
/// 参数：
/// - `service_name`: 服务名称（出现在追踪数据的 service.name 中）
/// - `otel_endpoint`: OTLP HTTP 端点 URL，空字符串表示禁用
///
/// 返回：
/// - `Some(TracerProvider)` — 导出已启动，需要保持引用（drop 会关闭导出）
/// - `None` — 未配置端点，已跳过
///
/// ⚠️ 返回的 TracerProvider 必须被持有（不能 drop），否则导出会关闭。
/// 当前实现中返回值未被持有（存在 leak），未来需要修复。
pub fn init_tracing(
    service_name: &str,
    otel_endpoint: &str,
) -> Option<opentelemetry_sdk::trace::TracerProvider> {
    if otel_endpoint.is_empty() {
        tracing::info!("no OTLP endpoint configured, skipping tracing export");
        return None;
    }

    // 创建 HTTP OTLP span 导出器
    let exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_http()
        .with_endpoint(otel_endpoint)
        .build()
        .expect("failed to build OTLP exporter");

    // 创建 TracerProvider，使用批量导出（Tokio 运行时）
    let provider = opentelemetry_sdk::trace::TracerProvider::builder()
        .with_batch_exporter(exporter, opentelemetry_sdk::runtime::Tokio)
        .build();

    // 创建 tracer 并设置为全局默认
    let _tracer = provider.tracer(service_name.to_string());
    let _ = opentelemetry::global::set_tracer_provider(provider.clone());

    tracing::info!(endpoint = otel_endpoint, "OTLP tracing initialized");
    Some(provider)
}
