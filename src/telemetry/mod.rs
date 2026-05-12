//! # 遥测模块（Telemetry）
//!
//! Harness 的可观测性三大支柱：
//!
//! | 支柱   | 模块      | 技术栈                          | 作用                       |
//! |--------|-----------|---------------------------------|----------------------------|
//! | 日志   | `logging` | tracing-subscriber + JSON       | 结构化日志，可被 ELK 采集   |
//! | 追踪   | `tracing` | OpenTelemetry + OTLP            | 分布式链路追踪，Jaeger 可视化 |
//! | 指标   | `metrics` | Prometheus exporter             | 指标暴露，Grafana 可视化    |
//!
//! ## 为什么用 tracing 而不是 log crate？
//!
//! `tracing` crate 是 Rust 生态的"日志+追踪"统一方案：
//! - 支持结构化字段（`tracing::info!(user_id = 42, "login")`）
//! - 支持 span（追踪层级）
//! - 一个 API 同时输出日志和 OTLP 追踪

pub mod logging;
pub mod metrics;
pub mod tracing;
