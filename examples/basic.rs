//! # 基本示例：Hello World 服务
//!
//! 这是一个最简单的 Harness 服务示例。
//! 启动后访问 `http://localhost:3000/api/hello`
//! 返回 "Hello from hello! trace_id=..."
//!
//! ## 运行
//!
//! ```bash
//! cargo run --example basic
//! ```
//!
//! ## 测试
//!
//! ```bash
//! # 在另一个终端
//! curl http://localhost:3000/api/hello
//! # 输出: Hello from hello! trace_id=550e8400-e29b-41d4-a716-446655440000
//!
//! # 查看 Prometheus 指标
//! curl http://localhost:9090/metrics
//! ```

use harness::*;
use async_trait::async_trait;

/// 一个简单的 Hello 服务
///
/// 每个请求返回 "Hello from {服务名}! trace_id={追踪ID}"
struct HelloService;

/// 实现 Service trait
///
/// 需要实现两个方法：
/// 1. `handle()` — 处理每个请求的业务逻辑
/// 2. `health()` — 返回健康状态（这里始终健康）
#[async_trait]
impl Service for HelloService {
    /// 处理请求：返回包含 trace_id 的问候消息
    async fn handle(&self, ctx: ServiceContext) -> Result<Response, HarnessError> {
        // 构造响应体：包含服务名和追踪 ID
        let body = format!(
            "Hello from {}! trace_id={}",
            ctx.service_name, ctx.trace_id
        );

        // 构建 HTTP 200 响应
        let mut resp = Response::new(body);
        *resp.status_mut() = http::StatusCode::OK;

        // 设置 Content-Type 头
        resp.headers_mut().insert(
            http::header::CONTENT_TYPE,
            http::HeaderValue::from_static("text/plain"),
        );

        Ok(resp)
    }

    /// 健康检查：始终返回 Healthy
    ///
    /// 在实际项目中，你应该检查数据库连接、Redis 连接等。
    async fn health(&self) -> HealthStatus {
        HealthStatus::Healthy
    }
}

/// 程序入口
#[tokio::main]
async fn main() {
    // 配置：服务名 "hello-world"，不启用 OTLP
    let config = HarnessConfig {
        service_name: "hello-world",
        otel_endpoint: "", // 不导出追踪
        ..HarnessConfig::default()
    };

    // 创建 Harness，注册 HelloService，启动服务器
    Harness::new(config)
        // 注册服务：HelloService 绑定到路由 "/api/hello"
        // ServiceContract::new("hello") 使用默认契约（1000 QPS, 100ms P99 等）
        .register(
            HelloService,
            ServiceContract::new("hello"),
            "/api/hello",
        )
        .await // register 现在是 async（因为内部需要获取 RwLock 写锁）
        // 启动 HTTP 服务器，监听 127.0.0.1:3000
        .serve("127.0.0.1:3000")
        .await;
    // 此时服务器会阻塞在这里，直到收到 Ctrl+C
}
