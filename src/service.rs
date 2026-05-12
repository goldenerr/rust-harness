//! # 核心 Service trait 与基础类型
//!
//! 这个模块定义了你需要了解的**最重要的东西**：
//!
//! 1. **[`Service`] trait** — 你实现它来写业务逻辑
//! 2. **[`ServiceContext`]** — 每个请求的上下文（trace_id、截止时间等）
//! 3. **[`HealthStatus`]** — 服务的健康状态
//! 4. **[`HarnessError`]** — 服务返回的错误类型
//! 5. **[`Response`]** — HTTP 响应类型的别名

use async_trait::async_trait;
use std::time::Instant;

/// HTTP 响应的类型别名
///
/// ⚠️ **重要**：这里使用的是 `http::Response<String>`，不是 `hyper::Response<Body>`。
/// Hyper 1.x 移除了 `Body` 类型，所以框架统一使用 `String` 作为响应体。
/// 构建响应时用 `Response::new(body_string)`。
pub type Response = http::Response<String>;

/// 服务的健康状态
///
/// 每个实现了 `Service` trait 的类型都必须实现 `health()` 方法，
/// 返回以下三种状态之一。HealthChecker 会定期调用它来监控服务。
#[derive(Debug, Clone)]
pub enum HealthStatus {
    /// 🟢 健康 — 一切正常
    Healthy,

    /// 🟡 降级 — 服务在运行，但部分功能异常
    /// `reason` 字段描述降级原因（如 "database connection slow"）
    Degraded { reason: String },

    /// 🔴 不健康 — 服务不可用
    /// `reason` 字段描述故障原因（如 "database connection refused"）
    Unhealthy { reason: String },
}

/// 服务处理请求时可能返回的错误
///
/// 你可以在 `handle()` 方法中返回这些错误，
/// ServiceBus 会根据错误类型返回对应的 HTTP 状态码。
#[derive(Debug)]
pub enum HarnessError {
    /// 业务逻辑错误（如参数校验失败、数据未找到）
    /// `status`: HTTP 状态码，如 400、404
    /// `message`: 人类可读的错误描述
    ServiceError { status: u16, message: String },

    /// 请求超时 — 处理时间超过了 deadline
    Timeout,

    /// 服务处理函数 panic 了
    /// `service`: panic 的服务名称
    /// `message`: panic 信息
    ServicePanic {
        service: &'static str,
        message: String,
    },
}

/// 每个请求的上下文信息
///
/// 当 ServiceBus 把请求路由到你的服务时，会构造一个 `ServiceContext`
/// 传给你的 `handle()` 方法。里面包含了追踪信息和截止时间。
pub struct ServiceContext {
    /// OTLP 追踪 ID（UUID v4 格式），用于串联整个请求链路的日志
    pub trace_id: String,

    /// 请求 ID（UUID v4 格式），当前请求的唯一标识
    pub req_id: String,

    /// 服务名称（即 `ServiceContract::new("xxx")` 中注册的名字）
    pub service_name: &'static str,

    /// 截止时间 — 如果 `Instant::now() > deadline`，说明请求已超时
    /// ServiceBus 会在调用前检查，超时的请求会被直接拒绝（HTTP 504）
    pub deadline: Instant,

    /// HTTP 方法
    pub method: http::Method,

    /// HTTP 请求路径
    pub path: String,

    /// URL query 字符串，不包含 `?`
    pub query: Option<String>,

    /// HTTP 请求头
    pub headers: http::HeaderMap,

    /// HTTP 请求体原始字节
    pub body: Vec<u8>,
}

impl ServiceContext {
    /// 创建一个新的请求上下文
    ///
    /// 你通常不需要手动调用这个函数 — ServiceBus 会自动创建。
    /// 只在写测试或自定义调度逻辑时需要。
    pub fn new(
        trace_id: String,
        req_id: String,
        service_name: &'static str,
        deadline: Instant,
    ) -> Self {
        Self {
            trace_id,
            req_id,
            service_name,
            deadline,
            method: http::Method::GET,
            path: String::new(),
            query: None,
            headers: http::HeaderMap::new(),
            body: Vec::new(),
        }
    }

    /// 附加 HTTP 请求信息。
    pub fn with_request(
        mut self,
        method: http::Method,
        path: String,
        query: Option<String>,
        headers: http::HeaderMap,
        body: Vec<u8>,
    ) -> Self {
        self.method = method;
        self.path = path;
        self.query = query;
        self.headers = headers;
        self.body = body;
        self
    }
}

/// **核心 trait：你必须实现它来写业务逻辑**
///
/// ## 需要实现两个方法：
///
/// ### `handle()` — 处理请求
///
/// 这是你的业务逻辑入口，类比于 HTTP 的 handler 函数。
/// 每次收到匹配路由的请求，ServiceBus 都会调用这个方法。
///
/// ```rust,ignore
/// async fn handle(&self, ctx: ServiceContext) -> Result<Response, HarnessError> {
///     // 1. 从 ctx 获取请求上下文（trace_id、deadline 等）
///     // 2. 执行业务逻辑
///     // 3. 返回 Response 或 HarnessError
///     let mut resp = Response::new("OK".to_string());
///     *resp.status_mut() = http::StatusCode::OK;
///     Ok(resp)
/// }
/// ```
///
/// ### `health()` — 健康检查
///
/// HealthChecker 定期（默认每 10 秒）调用此方法。
/// 返回 `HealthStatus::Healthy` 表示一切正常，
/// 返回 `Degraded` 或 `Unhealthy` 会触发告警日志。
///
/// ```rust,ignore
/// async fn health(&self) -> HealthStatus {
///     // 检查数据库连接、Redis 可用性等
///     HealthStatus::Healthy
/// }
/// ```
///
/// ## 为什么用 `#[async_trait]`？
///
/// Rust 原生不支持 async trait 方法（正在稳定化中）。
/// `#[async_trait]` 宏来自 `async-trait` crate，
/// 它把 async fn 编译成返回 `Pin<Box<dyn Future>>` 的普通方法。
#[async_trait]
pub trait Service: Send + Sync {
    /// 处理一个请求，返回响应或错误
    async fn handle(&self, ctx: ServiceContext) -> Result<Response, HarnessError>;

    /// 返回服务的健康状态
    /// HealthChecker 定期调用（默认每 10 秒）来监控服务
    async fn health(&self) -> HealthStatus;
}
