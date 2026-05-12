//! # Harness — 服务框架主控
//!
//! `Harness` 是整个框架的**组装器和启动器**。它负责：
//!
//! 1. 初始化日志、追踪、指标（通过 `telemetry` 模块）
//! 2. 创建 Evaluator（守卫链）、HealthChecker（健康检查）
//! 3. 创建 ServiceBus（路由调度）
//! 4. 提供 `register()` 方法——注册你的服务
//! 5. 提供 `serve()` 方法——启动 HTTP 服务器 + 后台任务
//!
//! ## 后台任务
//!
//! `serve()` 启动后会同时运行三个协程：
//!
//! | 任务              | 间隔  | 作用                                     |
//! |-------------------|-------|------------------------------------------|
//! | HealthChecker     | 10 秒 | 调用每个服务的 `health()`，记录状态变化   |
//! | ContractEnforcer  | 30 秒 | 检查指标是否违反契约，记录 WARN/ERROR 日志 |
//! | Axum HTTP Server  | —     | 处理 HTTP 请求，路由到 ServiceBus          |

use crate::bus::ServiceBus;
use crate::config::HarnessConfig;
use crate::contract::ServiceContract;
use crate::evaluator::enforcer::ContractEnforcer;
use crate::evaluator::health::HealthChecker;
use crate::evaluator::Evaluator;
use crate::service::Service;
use crate::telemetry;
use axum::{routing::any, Router};
use std::future::IntoFuture;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

/// 服务框架主控结构体
///
/// ## 使用流程
///
/// ```rust,ignore
/// Harness::new(config)           // 1. 初始化基础设施
///     .register(svc, contract, route)  // 2. 注册服务（可链式调用多次）
///     .await
///     .serve("0.0.0.0:8080")    // 3. 启动服务器（阻塞，直到 Ctrl+C）
///     .await;
/// ```
pub struct Harness {
    /// 全局配置
    config: HarnessConfig,
    /// 服务总线（路由 + 调度）
    bus: ServiceBus,
    /// 评估器（守卫链 + 指标），保留引用以防被 drop
    #[allow(dead_code)]
    evaluator: Arc<Evaluator>,
    /// 健康检查器，在 `serve()` 中启动后台协程
    health_checker: Arc<HealthChecker>,
}

impl Harness {
    /// 创建 Harness 实例，初始化所有基础设施
    ///
    /// 初始化顺序：
    /// 1. 日志系统（JSON 格式，可配置级别）
    /// 2. OTLP 追踪（如果配置了 endpoint）
    /// 3. Prometheus 指标暴露（在配置的端口上）
    /// 4. 创建 Evaluator、HealthChecker、ServiceBus
    pub fn new(config: HarnessConfig) -> Self {
        // 初始化可观测性三大组件
        telemetry::logging::init_logging(config.service_name, config.log_level);
        telemetry::tracing::init_tracing(config.service_name, config.otel_endpoint);
        telemetry::metrics::init_metrics(config.metrics_port);

        // 创建核心组件
        let evaluator = Arc::new(Evaluator::new());
        // HealthChecker 默认每 10 秒检查一次
        let health_checker = Arc::new(HealthChecker::new(Duration::from_secs(10)));
        let health_registry = health_checker.registry();
        let bus = ServiceBus::new(evaluator.clone(), health_registry);

        Self {
            config,
            bus,
            evaluator,
            health_checker,
        }
    }

    /// 注册一个服务到框架中
    ///
    /// 这是一个**链式调用**方法（返回 Self），可以连续注册多个服务：
    ///
    /// ```rust,ignore
    /// Harness::new(config)
    ///     .register(UserService,   ServiceContract::new("user"),   "/api/users").await
    ///     .register(OrderService,  ServiceContract::new("order"),  "/api/orders").await
    ///     .register(HealthService, ServiceContract::new("health"), "/health").await
    ///     .serve("0.0.0.0:8080").await;
    /// ```
    ///
    /// 参数：
    /// - `service`: 要实现 `Service` trait 的类型（框架会自动包装成 `Arc<dyn Service>`）
    /// - `contract`: 服务契约，定义了 QPS/延迟/错误率等 SLO
    /// - `route`: 路由前缀，如 `"/api/users"`，请求路径以此开头的都会路由到此服务
    ///
    /// 注意：`register` 是 async 的，因为内部需要获取 `RwLock` 的写锁。
    pub async fn register(
        mut self,
        service: impl Service + 'static,
        contract: ServiceContract,
        route: &'static str,
    ) -> Self {
        self.bus.register(Arc::new(service), contract, route).await;
        self
    }

    /// 启动 HTTP 服务器和后台任务
    ///
    /// 这个方法会**阻塞**直到收到 Ctrl+C（SIGTERM）信号。
    ///
    /// ## 启动的后台任务
    ///
    /// 1. **HealthChecker** — 每 10 秒检查所有服务的健康状态
    /// 2. **ContractEnforcer** — 每 30 秒检查指标是否违反契约
    /// 3. **Axum HTTP Server** — 监听指定地址，处理请求
    ///
    /// ## 路由规则
    ///
    /// 所有请求路径都会被 Axum 捕获（`/{*path}` 通配符），
    /// 然后交给 ServiceBus 做最长前缀匹配。
    ///
    /// ## 优雅关闭
    ///
    /// 收到 Ctrl+C 后，服务器会停止接受新请求，等待正在处理的请求完成。
    /// 超时时间由 `HarnessConfig.graceful_timeout_secs` 控制（默认 30 秒）。
    pub async fn serve(self, addr: &str) {
        let graceful_timeout = Duration::from_secs(self.config.graceful_timeout_secs);
        let shutdown = CancellationToken::new();
        let bus = Arc::new(self.bus);
        let health_checker = self.health_checker;
        let evaluator = self.evaluator;

        // 🔄 后台任务 1：健康检查循环（每 10 秒）
        // 这是一个独立的 tokio task，会一直运行直到程序退出
        let health_shutdown = shutdown.clone();
        tokio::spawn(async move {
            tokio::select! {
                _ = health_checker.run() => {}
                _ = health_shutdown.cancelled() => {}
            }
        });

        // 🔄 后台任务 2：契约执行循环（每 30 秒）
        // 遍历所有注册的契约，检查指标是否违反承诺
        let enforcer_shutdown = shutdown.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_secs(30));
            loop {
                tokio::select! {
                    _ = tick.tick() => {}
                    _ = enforcer_shutdown.cancelled() => break,
                }
                let contracts = evaluator.contracts_snapshot();
                for contract in &contracts {
                    // 检查此契约的指标是否违反承诺
                    let violations = ContractEnforcer::check(contract, &evaluator.metrics);
                    // 每个违规记录一条 WARN 日志（方便搜索和告警）
                    for v in &violations {
                        tracing::warn!(
                            service = contract.name,
                            violation = %v,
                            "contract violation"
                        );
                    }
                    // 如果有违规，额外记录一条 ERROR 级别的汇总日志
                    if !violations.is_empty() {
                        tracing::error!(
                            service = contract.name,
                            count = violations.len(),
                            "{} contract violations detected",
                            violations.len()
                        );
                    }
                }
            }
        });

        // 🌐 Axum HTTP 路由
        // `/{*path}` 通配符捕获所有路径，交给闭包处理
        let app = Router::new().route(
            "/{*path}",
            any({
                let bus = bus.clone();
                move |request: axum::extract::Request| {
                    let bus = bus.clone();
                    async move {
                        let (parts, body) = request.into_parts();
                        let body = match axum::body::to_bytes(body, usize::MAX).await {
                            Ok(bytes) => bytes.to_vec(),
                            Err(_) => {
                                let mut resp = axum::response::Response::new(
                                    axum::body::Body::from("invalid request body"),
                                );
                                *resp.status_mut() = http::StatusCode::BAD_REQUEST;
                                return resp;
                            }
                        };
                        let path = parts.uri.path().to_string();
                        let query = parts.uri.query().map(str::to_string);

                        // 调用 ServiceBus 的 dispatch 方法
                        let resp = bus
                            .dispatch_http(parts.method, path, query, parts.headers, body)
                            .await;
                        // 将 http::Response<String> 转换为 axum::Response
                        let (parts, body_str) = resp.into_parts();
                        axum::response::Response::from_parts(
                            parts,
                            axum::body::Body::from(body_str),
                        )
                    }
                }
            }),
        );

        let addr: SocketAddr = addr.parse().expect("invalid bind address");
        tracing::info!("harness starting on {}", addr);

        // 绑定端口并启动服务器
        let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
        let server = axum::serve(listener, app)
            .with_graceful_shutdown(shutdown.clone().cancelled_owned())
            .into_future();
        tokio::pin!(server);

        tokio::select! {
            result = &mut server => {
                result.unwrap();
            }
            _ = tokio::signal::ctrl_c() => {
                tracing::info!("shutting down...");
                shutdown.cancel();
                match tokio::time::timeout(graceful_timeout, &mut server).await {
                    Ok(result) => result.unwrap(),
                    Err(_) => tracing::warn!(
                        timeout_secs = graceful_timeout.as_secs(),
                        "graceful shutdown timed out"
                    ),
                }
            }
        }
    }
}
