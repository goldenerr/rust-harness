# Rust 高并发 Harness 脚手架 — 设计文档

> 状态：已自审通过 | 日期：2026-05-11 | 阶段：Phase 1 单进程

---

## 1. 核心理念

来自 [微信文章"多智能体架构——Planner + Generator + Evaluator"](https://mp.weixin.qq.com/s/bDj4Gd2OVWeW3wqVQBJj3A) 的三 Agent 思想，映射到 Rust 脚手架：

| 文章角色 | Rust 映射 | 谁写 |
|---------|----------|------|
| **Planner** | `ServiceContract` — 定义服务 SLA 契约 | 你写一次 |
| **Generator** | `impl Service` — 你的业务代码 | 你写 |
| **Evaluator** | Harness 运行时 — 持续评估+自动响应 | ❌ 零代码 |

**核心洞察：** 服务实现者不自评。Harness 作为独立 Evaluator 持续监控，不达标自动处理。

**第一阶段范围：** 单进程 Harness，所有 Service 在同一 tokio runtime 内直接调用。生产级多进程 + gRPC 通信为第二阶段。

---

## 2. 整体架构

```
                    ┌─────────────────────────────────────────┐
                    │            HARNESS                       │
                    │                                          │
  请求进入 ──────────▶│  ┌──────────────────────────────────┐   │
                    │  │       EVALUATOR (持续评估)          │   │
                    │  │  ①Health  ②Metrics  ③Trace  ④Enforce│   │
                    │  └──────────────────────────────────┘   │
                    │              │                           │
                    │  ┌───────────┴──────────────────────┐   │
                    │  │          SERVICE BUS              │   │
                    │  │   trace_id · span · 限流 · 背压   │   │
                    │  └───┬──────────┬──────────┬────────┘   │
                    │      │          │          │             │
                    │  ┌───┴──┐  ┌───┴──┐  ┌───┴──────────┐ │
                    │  │Svc A │  │Svc B │  │Svc C          │ │
                    │  │Contr.│  │Contr.│  │Contract       │ │
                    │  └──────┘  └──────┘  └───────────────┘ │
                    │          你的业务代码                    │
                    └─────────────────────────────────────────┘
```

### 请求生命周期

```
请求进入
  → Bus: 注入 trace_id, 创建 root span
  → Evaluator.pre:
      RateLimit(令牌?) → Backpressure(并发槽?) → CircuitBreak(熔断?)
      → 拒绝 → 429/503
      → 通过 → 路由到 Service.handle()
  → Service.handle(ctx) → 你的业务逻辑
  → Evaluator.post:
      metrics.observe(duration)
      错误率累加 → 超阈值 → CircuitBreak?
      内存检查 → 连续增长 → 泄漏告警
  → Bus: 关闭 span → 写入 OTLP/Prometheus
  → 响应返回
```

---

## 3. ServiceContract — 契约模型

```rust
pub struct ServiceContract {
    pub name: &'static str,
    pub capacity: CapacityContract,
    pub quality: QualityContract,
    pub health: HealthContract,
    pub resilience: ResilienceContract,
}

pub struct CapacityContract {
    pub max_qps: u32,              // QPS 上限
    pub max_concurrency: u32,      // 最大并发
}

pub struct QualityContract {
    pub p99_latency_ms: u64,       // P99 延迟上限
    pub error_rate_pct: f64,       // 错误率上限 (%)
    pub max_memory_mb: u64,        // 内存上限
}

pub struct HealthContract {
    pub interval_secs: u64,        // 检查间隔
    pub timeout_ms: u64,           // 单次检查超时
    pub healthy_threshold: u8,     // 连续健康 N 次恢复
    pub unhealthy_threshold: u8,   // 连续不健康 N 次判定死亡
}

pub struct ResilienceContract {
    pub circuit_breaker: CircuitConfig,
    pub rate_limit: RateLimitConfig,
    pub on_failure: FailureAction,  // Panic | Degrade | Restart
}

pub enum FailureAction { Panic, Degrade, Restart }
```

### 一键默认（修复问题2）

```rust
impl ServiceContract {
    pub fn new(name: &'static str) -> Self {
        ServiceContract {
            name,
            capacity: CapacityContract { max_qps: 1000, max_concurrency: 100 },
            quality: QualityContract { p99_latency_ms: 100, error_rate_pct: 1.0, max_memory_mb: 128 },
            health: HealthContract { interval_secs: 10, timeout_ms: 1000,
                                     healthy_threshold: 2, unhealthy_threshold: 3 },
            resilience: ResilienceContract {
                circuit_breaker: CircuitConfig::default(),
                rate_limit: RateLimitConfig::default(),
                on_failure: FailureAction::Restart,
            },
        }
    }
    pub fn qps(mut self, v: u32) -> Self { self.capacity.max_qps = v; self }
    pub fn p99(mut self, v: u64) -> Self { self.quality.p99_latency_ms = v; self }
    pub fn on_failure(mut self, v: FailureAction) -> Self { self.resilience.on_failure = v; self }
}
```

**使用：**
```rust
// 最简
harness.register(MyService, ServiceContract::new("order"));

// 定制
harness.register(MyService, ServiceContract::new("order")
    .qps(5000)
    .p99(50)
    .on_failure(FailureAction::Degrade));
```

---

## 4. Service Trait — 业务代码接口

```rust
#[async_trait]
pub trait Service: Send + Sync {
    fn contract() -> ServiceContract where Self: Sized;
    fn route() -> &'static str;                                // 新增：路由前缀
    async fn handle(&self, ctx: Context) -> Result<Response, HarnessError>;
    async fn health(&self) -> HealthStatus;
}

// Response = http::Response<hyper::Body>
pub type Response = http::Response<hyper::Body>;

pub enum HealthStatus {
    Healthy,
    Degraded { reason: String },
    Unhealthy { reason: String },
}

pub enum HarnessError {
    ServiceError { status: u16, message: String },
    Timeout,
    ServicePanic { service: &'static str, message: String },
}

pub struct Context {
    pub trace_id: TraceId,
    pub req_id: ReqId,
    pub service_name: &'static str,
    pub deadline: Instant,           // Bus 自动检查超时
    log: LogHandle,                  // ctx.log().info(...)
    metrics: MetricsHandle,          // ctx.metrics().counter(...)
    span: SpanHandle,                // ctx.span("db.query")
}
```

**路由：** 每个 Service 声明 `route()` 返回路径前缀（如 `"/api/orders"`），Harness 按最长前缀匹配路由请求。

---

## 5. Evaluator — 评估与响应

### 优先级链（修复问题1）

```
RateLimit → Backpressure → CircuitBreak → Degrade → Restart → CrashLoopStop
   (最轻，限速)                                              (最重，永久摘除)
```

多个 Evaluator 同时触发 → 取最重的 action，且进入 CircuitBreak 以上后不再接受更低级别 action。

### ① HealthChecker

```
每 interval_secs 秒调 service.health()
  → 不健康: unhealthy_count++
  → 连续 unhealthy_threshold 次 → 判定 DEAD → 按 on_failure 处理
  → 恢复后连续 healthy_threshold 次 → 恢复路由
```

### ② MetricsCollector

```rust
struct ServiceMetrics {
    total_requests: Counter,
    active_requests: Gauge,
    request_duration: Histogram,   // P50/P90/P99
    error_count: Counter,
    memory_bytes: Gauge,
}
// 全自动采集，暴露 /metrics (Prometheus)
```

### ③ TraceAnalyzer

```rust
// 每个请求自动创建 root span + 记录 duration
// 分析能力：
//   (a) 找出贡献 >50% 总延迟的慢 span
//   (b) 检测同一 Service 内重复的 span 类型（暗示循环调用）
//   (c) 生成延迟归因报告
// 不承诺语义分析（如 N+1 查询检测 — 那是 APM 的活）
```

### ④ ContractEnforcer

```rust
fn enforce(contract: &ServiceContract, metrics: &Metrics) -> Action {
    // 规则1: QPS 超限       → RateLimit
    // 规则2: 并发超限        → Backpressure
    // 规则3: 错误率超限      → CircuitBreak
    // 规则4: P99 持续超标    → Alert (不熔断)
    // 规则5: 内存单调增长30m  → Alert (疑似泄漏)
}
```

---

## 6. 横切关注点注入

### 原则

**业务代码零感知。** `handle()` 里没有 `tracing::span!()`、`metrics::counter!()`。

### 注入机制

Service Bus 是唯一注入点：`handle()` 的调用者。所有横切逻辑在 `handle()` 调用前后完成。

```rust
// Bus 内部（框架代码，你不需要写）:
async fn dispatch(&self, req: Request, contract: &ServiceContract) -> Response {
    let ctx = Context::new(/* trace_id, span, deadline */);
    let start = Instant::now();

    // pre: Evaluator
    self.evaluator.pre_check(contract).await?;

    // deadline 检查：请求到服务时已超时 → 直接拒绝
    if ctx.deadline <= Instant::now() {
        return Response::builder().status(504).body("upstream timeout".into()).unwrap();
    }

    // dispatch: 你的代码（带超时保护）
    let result = tokio::time::timeout_at(ctx.deadline, contract.service.handle(ctx)).await;

    // post: Evaluator
    let duration = start.elapsed();
    let result = match result {
        Ok(inner) => inner,
        Err(_elapsed) => Err(HarnessError::Timeout),
    };
    self.evaluator.post_check(contract, &result, duration);

    result
}
```

### Context 作为可选增强

| 你想做什么 | 代码 | 不写会怎样 |
|-----------|------|-----------|
| 创建子 span | `ctx.span("db.query")` | 所有时间归 root span |
| 加日志字段 | `ctx.log().with("key", val).info(...)` | 日志只有基础字段 |
| 加业务指标 | `ctx.metrics().counter("x").inc()` | 只有自动采集的指标 |

---

## 7. 高可用 & 稳定性守卫（五道防线）

```
① RateLimit    → 令牌桶，超 QPS 返回 429
② Backpressure → Semaphore，超并发排队或 503
③ CircuitBreak → 错误率超 → 断路，冷却后 half-open 试探
④ PanicIsolate → catch_unwind，单个 panic 不拖死其他 Service
⑤ GracefulExit → SIGTERM → 排空 → flush → 退出
```

### Crash Loop 保护

```
N 次重启 / T 秒窗口 超过阈值 → 放弃重启 → 永久 DEGRADED → 告警
```

---

## 8. Harness 全局配置（修复问题4）

```rust
pub struct HarnessConfig {
    pub service_name: &'static str,        // "my-app"
    pub log_level: &'static str,           // "info"
    pub otel_endpoint: &'static str,       // "http://jaeger:4317"
    pub metrics_port: u16,                 // 9090
    pub graceful_timeout_secs: u64,        // 30
    pub crash_loop_window_secs: u64,       // 60
    pub crash_loop_max_restarts: u32,      // 5
}

let harness = Harness::new(HarnessConfig {
    service_name: "my-app",
    otel_endpoint: "http://jaeger:4317",
    ..HarnessConfig::default()
});

harness
    .register(order_service, ServiceContract::new("order").qps(5000))
    .register(payment_service, ServiceContract::new("payment").p99(30))
    .serve("0.0.0.0:8080")
    .await;
```

---

## 9. 依赖的 Rust 生态

| 组件 | Crate | 用途 |
|------|-------|------|
| Runtime | `tokio` | 异步运行时 |
| Web 框架 | `axum` | HTTP 服务 + 路由 |
| 链路追踪 | `opentelemetry` + `tracing-opentelemetry` | OTLP 导出到 Jaeger |
| 指标 | `metrics` + `metrics-exporter-prometheus` | Prometheus scrape |
| 日志 | `tracing` + `tracing-subscriber` | 结构化日志 |
| 序列化 | `serde` + `serde_json` | Contract 序列化 |
| 异步 trait | `async-trait` | `Service::handle()` |
| 数据库 | `sqlx` (可选) | PostgreSQL/MySQL 连接池 |

---

## 10. 目录结构

```
harness/
├── Cargo.toml
├── src/
│   ├── lib.rs                    # pub export
│   ├── harness.rs                # Harness::new() → register() → serve()
│   ├── config.rs                 # HarnessConfig
│   ├── contract.rs               # ServiceContract + builder
│   ├── service.rs                # Service trait + Context
│   ├── bus.rs                    # ServiceBus: dispatch, span, context injection
│   ├── evaluator/
│   │   ├── mod.rs                # Evaluator 调度 + 优先级链
│   │   ├── health.rs             # HealthChecker
│   │   ├── metrics.rs            # MetricsCollector
│   │   ├── trace.rs              # TraceAnalyzer
│   │   └── enforcer.rs           # ContractEnforcer
│   ├── guard/
│   │   ├── mod.rs
│   │   ├── rate_limit.rs         # TokenBucket
│   │   ├── backpressure.rs       # Semaphore
│   │   ├── circuit_breaker.rs    # CircuitBreaker
│   │   ├── panic_isolate.rs      # catch_unwind
│   │   ├── graceful_shutdown.rs  # SIGTERM 处理
│   │   └── crash_loop.rs         # CrashLoopDetector
│   └── telemetry/
│       ├── mod.rs
│       ├── logging.rs            # tracing subscriber
│       ├── tracing.rs            # OpenTelemetry setup
│       └── metrics.rs            # Prometheus exporter
└── examples/
    └── basic.rs                  # 最小可运行示例
```
