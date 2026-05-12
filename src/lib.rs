//! # Harness — 高并发 Rust 服务脚手架
//!
//! 这是一个**生产级**的 Rust 服务框架，灵感来自「Planner + Generator + Evaluator」
//! 三层 Agent 架构。我们把这三个角色映射到了 Rust 类型：
//!
//! | 角色     | Rust 类型          | 作用                                       |
//! |----------|--------------------|--------------------------------------------|
//! | Planner  | `ServiceContract`  | 定义服务质量契约：QPS、P99延迟、错误率上限   |
//! | Generator| `Service` trait    | 业务逻辑接口，你实现 `handle()` 写业务代码   |
//! | Evaluator| `Evaluator`        | 运行时守护：限流、熔断、背压、健康检查       |
//!
//! ## 快速开始
//!
//! ```rust,ignore
//! use harness::*;
//! use async_trait::async_trait;
//!
//! struct MyService;
//!
//! #[async_trait]
//! impl Service for MyService {
//!     async fn handle(&self, ctx: ServiceContext) -> Result<Response, HarnessError> {
//!         let mut resp = Response::new(format!("Hello! trace_id={}", ctx.trace_id));
//!         *resp.status_mut() = http::StatusCode::OK;
//!         Ok(resp)
//!     }
//!     async fn health(&self) -> HealthStatus { HealthStatus::Healthy }
//! }
//!
//! #[tokio::main]
//! async fn main() {
//!     Harness::new(HarnessConfig::default())
//!         .register(MyService, ServiceContract::new("my-svc"), "/api")
//!         .await
//!         .serve("0.0.0.0:8080")
//!         .await;
//! }
//! ```
//!
//! ## 模块结构
//!
//! - `config`: 全局配置（服务名、端口、超时等）
//! - `contract`: 服务契约定义（QPS、P99、错误率上限等）
//! - `service`: 核心 trait —— 你实现它来写业务逻辑
//! - `bus`: 请求调度总线（路由 + 拦截 + 超时控制）
//! - `evaluator`: 运行时评估器（限流/熔断/背压 + 健康检查 + 指标 + 契约执行）
//! - `guard`: 五道防线组件（令牌桶、熔断器、背压、恐慌隔离、崩溃循环检测、优雅关闭）
//! - `telemetry`: 可观测性（JSON日志 + OTLP追踪 + Prometheus指标）
//! - `harness`: 主控结构体 —— 组装一切并启动服务

// 声明所有子模块
pub mod bus;
pub mod config;
pub mod contract;
pub mod evaluator;
pub mod guard;
pub mod service;
pub mod telemetry;

// 内部模块（不对外暴露）
mod harness;

// 对外暴露核心类型，让使用者可以直接 `use harness::*`
pub use config::HarnessConfig;
pub use contract::{
    CapacityContract, CircuitConfig, FailureAction, HealthContract, QualityContract,
    RateLimitConfig, ResilienceContract, ServiceContract,
};
pub use harness::Harness;
pub use service::{HarnessError, HealthStatus, Response, ServiceContext};
// Service trait 需要从 service 模块导入
// #[async_trait] 需要单独添加依赖 `async-trait` crate
pub use service::Service;
