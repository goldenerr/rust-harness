//! # 服务总线（ServiceBus）
//!
//! `ServiceBus` 是请求的**中央调度器**。它负责：
//!
//! 1. **路由匹配** — 根据请求路径找到对应的服务
//! 2. **守卫串联** — 调用 Evaluator 的 pre_check（限流 → 熔断 → 背压）
//! 3. **超时控制** — 检查 deadline，超时直接返回 504
//! 4. **分发执行** — 调用 `service.handle(ctx)`
//! 5. **后处理** — 调用 Evaluator 的 post_check（记录指标、更新熔断器状态）
//!
//! ## 路由匹配规则
//!
//! ServiceBus 使用**最长前缀匹配**：在请求路径以路由前缀开头的服务中，
//! 选择路由前缀最长的那个。
//!
//! 例如注册了 `/api` 和 `/api/v2`，请求 `/api/v2/users` 会匹配到 `/api/v2`。

use crate::contract::ServiceContract;
use crate::evaluator::Evaluator;
use crate::service::{HealthStatus, Response, Service, ServiceContext};
use http::{HeaderMap, Method};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::RwLock;

/// 内部条目：一条路由注册记录
/// 存储了路由前缀、服务实例和对应的契约
struct ServiceEntry {
    /// 路由前缀，如 `"/api/hello"` 或 `"/api/v2"`
    route: &'static str,
    /// 服务实例（trait object，通过 Arc 共享）
    service: Arc<dyn Service>,
    /// 服务的契约（QPS、延迟、错误率等承诺）
    contract: ServiceContract,
}

/// 构建 HTTP 响应（内部辅助函数）
/// 简化了 `Response::new` + 设置状态码的流程
fn build_response(status: u16, body: String) -> Response {
    let mut resp = Response::new(body);
    *resp.status_mut() =
        http::StatusCode::from_u16(status).unwrap_or(http::StatusCode::INTERNAL_SERVER_ERROR);
    resp
}

/// 服务总线：请求的中央调度器
///
/// ## 职责
///
/// - 注册服务（`register`）：绑定 Service + Contract + 路由前缀
/// - 调度请求（`dispatch`）：路由 → 守卫 → 执行 → 记录
/// - 健康快照（`health_snapshot`）：为 HealthChecker 提供所有服务的健康状态
///
/// ## 线程安全
///
/// `ServiceBus` 内部使用 `Arc<RwLock<HashMap>>` 存储 health_registry。
/// 为什么不用 `DashMap`？
/// DashMap + `dyn Service` 有生命周期 variance 问题，
/// 在 `tokio::spawn` 中会导致编译失败。详见 referencences/dashmap-trait-object.md。
pub struct ServiceBus {
    /// 按注册顺序存储的路由条目
    entries: Vec<ServiceEntry>,
    /// 评估器引用（共享所有权），用于 pre_check / post_check
    evaluator: Arc<Evaluator>,
    /// 健康注册表：service_name → service 实例的映射
    /// HealthChecker 用这个来遍历所有服务并调用 health()
    health_registry: Arc<RwLock<HashMap<String, Arc<dyn Service>>>>,
}

impl ServiceBus {
    /// 创建一个新的 ServiceBus
    ///
    /// 参数：
    /// - `evaluator`: 评估器实例（通常由 Harness 创建并共享）
    /// - `health_registry`: 健康注册表（由 HealthChecker 创建并共享）
    pub fn new(
        evaluator: Arc<Evaluator>,
        health_registry: Arc<RwLock<HashMap<String, Arc<dyn Service>>>>,
    ) -> Self {
        Self {
            entries: Vec::new(),
            evaluator,
            health_registry,
        }
    }

    /// 注册一个服务
    ///
    /// 参数：
    /// - `service`: 服务实例（Arc 包装的 trait object）
    /// - `contract`: 服务契约
    /// - `route`: 路由前缀，如 `"/api/users"`
    ///
    /// 注册过程会做三件事：
    /// 1. 在 Evaluator 中注册守卫（限流器、熔断器、背压守卫）
    /// 2. 在 HealthChecker 中注册（使 HealthChecker 能监控此服务）
    /// 3. 将条目添加到路由表
    pub async fn register(
        &mut self,
        service: Arc<dyn Service>,
        contract: ServiceContract,
        route: &'static str,
    ) {
        // 在 Evaluator 中注册守卫（限流、熔断、背压）
        self.evaluator.register_contract(&contract);

        // 在 HealthChecker 的注册表中添加此服务
        self.health_registry
            .write()
            .await
            .insert(contract.name.to_string(), service.clone());

        tracing::info!(name = contract.name, route, "service registered");
        self.entries.push(ServiceEntry {
            route,
            service,
            contract,
        });
    }

    /// 调度一个请求
    ///
    /// ## 执行流程（按顺序）
    ///
    /// 1. **路由匹配** — 在所有已注册服务中找最长前缀匹配
    /// 2. **创建上下文** — 生成 trace_id、req_id、设置 deadline（30秒）
    /// 3. **pre_check** — 调用 Evaluator 的守卫链（限流→熔断→背压），被拒绝返回 503
    /// 4. **deadline 检查** — 如果已经超时，返回 504
    /// 5. **执行 handler** — 调用 `service.handle(ctx)`，带超时保护
    /// 6. **post_check** — 无论成功失败，都记录指标和更新熔断器状态
    ///
    /// ## 参数
    ///
    /// - `path`: 请求路径，如 `"/api/users/123"`
    ///
    /// ## 返回值
    ///
    /// 总是返回 `Response<String>`（不是 Result）：
    /// - 成功：业务 handler 的响应
    /// - 404：没有匹配的路由
    /// - 503：被守卫拒绝（限流/熔断/背压）
    /// - 504：超时（deadline 已过或 handler 超时）
    /// - 500：handler 返回了错误
    pub async fn dispatch(&self, path: &str) -> Response {
        self.dispatch_http(
            Method::GET,
            path.to_string(),
            None,
            HeaderMap::new(),
            Vec::new(),
        )
        .await
    }

    /// 调度一个包含完整 HTTP 请求信息的请求。
    pub async fn dispatch_http(
        &self,
        method: Method,
        path: String,
        query: Option<String>,
        headers: HeaderMap,
        body: Vec<u8>,
    ) -> Response {
        // 1️⃣ 路由匹配：最长前缀匹配
        // 例：注册了 "/api" 和 "/api/v2"，请求 "/api/v2/users" → 匹配 "/api/v2"
        let Some(entry) = self
            .entries
            .iter()
            .filter(|e| path.starts_with(e.route))
            .max_by_key(|e| e.route.len())
        else {
            return build_response(404, "not found".into());
        };

        // 2️⃣ 创建请求上下文，生成唯一追踪 ID
        let trace_id = uuid::Uuid::new_v4().to_string();
        let req_id = uuid::Uuid::new_v4().to_string();
        let deadline = Instant::now()
            + std::time::Duration::from_millis(entry.contract.quality.request_timeout_ms);
        let ctx = ServiceContext::new(trace_id, req_id, entry.contract.name, deadline)
            .with_request(method, path, query, headers, body);
        let start = Instant::now();

        // 3️⃣ 守卫链：限流 → 熔断 → 背压
        // pre_check 按顺序检查三个守卫，任何一个拒绝就返回对应的 EvaluatorAction
        let _permit = match self.evaluator.pre_check(&entry.contract).await {
            Ok(permit) => permit,
            Err(action) => {
                tracing::warn!(service = entry.contract.name, ?action, "pre_check rejected");
                let body = match action {
                    crate::evaluator::EvaluatorAction::RateLimit => "rate limited",
                    crate::evaluator::EvaluatorAction::CircuitBreak => "circuit open",
                    crate::evaluator::EvaluatorAction::Backpressure => "overloaded",
                    _ => "service unavailable",
                };
                return build_response(503, body.into());
            }
        };

        // 4️⃣ Deadline 检查：如果创建上下文后系统已经过了 30 秒（极端情况）
        if ctx.deadline <= Instant::now() {
            return build_response(504, "upstream timeout".into());
        }

        // 5️⃣ 执行业务 handler，带超时保护
        // tokio::time::timeout_at 保证 handler 不会无限运行
        let result = tokio::time::timeout_at(
            tokio::time::Instant::from_std(ctx.deadline),
            entry.service.handle(ctx),
        )
        .await;

        // 6️⃣ 后处理：无论成功失败，都记录指标和更新熔断器状态
        let duration = start.elapsed();
        match result {
            // ✅ 成功：检查 HTTP 状态码，5xx 也算错误
            Ok(Ok(resp)) => {
                let is_error = resp.status().as_u16() >= 500;
                self.evaluator
                    .post_check(&entry.contract, duration, is_error);
                resp
            }
            // ❌ 业务错误：handler 返回了 Err
            Ok(Err(_)) => {
                self.evaluator.post_check(&entry.contract, duration, true);
                build_response(500, "internal error".into())
            }
            // ⏰ 超时：handler 没在 deadline 前返回
            Err(_) => {
                self.evaluator.post_check(&entry.contract, duration, true);
                build_response(504, "timeout".into())
            }
        }
    }

    /// 获取所有服务的健康状态快照
    ///
    /// 返回 `Vec<(服务名, 健康状态)>`，供 HealthChecker 使用。
    /// ⚠️ 注意：这个方法会**串行**调用每个服务的 `health()` 方法，
    /// 如果某个服务 health() 很慢，会阻塞整个快照。
    pub async fn health_snapshot(&self) -> Vec<(String, HealthStatus)> {
        let mut snap = Vec::new();
        for entry in &self.entries {
            snap.push((
                entry.contract.name.to_string(),
                entry.service.health().await,
            ));
        }
        snap
    }
}
