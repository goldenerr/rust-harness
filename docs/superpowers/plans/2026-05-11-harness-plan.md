# Rust Harness 脚手架 — 实施计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 构建一个生产级 Rust 高并发 Harness 脚手架：Service 注册 → 自动注入日志/追踪/指标 → Evaluator 持续评估 → 五道防线守卫。

**Architecture:** 单进程 tokio + axum。`Service` trait 为业务接口，`ServiceContract` 为 SLA 契约，`Harness::new()` → `.register()` → `.serve()` 一键启动。Evaluator 独立于业务代码运行，ServiceBus 是唯一的横切注入点。

**Tech Stack:** tokio, axum, hyper, tracing, opentelemetry, metrics, async-trait, serde

**前提:** Rust toolchain 已安装（`rustc`, `cargo`）。若未安装，先执行 `curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y && source "$HOME/.cargo/env"`。

---

## 项目初始化

### Task 0: 创建项目骨架

**Files:**
- Create: `harness/Cargo.toml`
- Create: `harness/src/lib.rs`
- Create: `harness/src/main.rs` (入口，用于 example)
- Create: `harness/examples/basic.rs`

- [ ] **Step 1: 创建目录结构**

```bash
mkdir -p ~/.hermes/projects/harness/src/evaluator
mkdir -p ~/.hermes/projects/harness/src/guard
mkdir -p ~/.hermes/projects/harness/src/telemetry
mkdir -p ~/.hermes/projects/harness/examples
```

- [ ] **Step 2: 编写 Cargo.toml**

```toml
[package]
name = "harness"
version = "0.1.0"
edition = "2021"

[dependencies]
tokio = { version = "1", features = ["full"] }
axum = "0.8"
hyper = { version = "1", features = ["full"] }
http = "1"
tracing = "0.1"
tracing-subscriber = { version = "0.3", features = ["env-filter", "json"] }
tracing-opentelemetry = "0.28"
opentelemetry = "0.27"
opentelemetry_sdk = { version = "0.27", features = ["rt-tokio"] }
opentelemetry-otlp = { version = "0.27", features = ["http-proto"] }
metrics = "0.24"
metrics-exporter-prometheus = "0.16"
serde = { version = "1", features = ["derive"] }
serde_json = "1"
async-trait = "0.1"
uuid = { version = "1", features = ["v4"] }
chrono = "0.4"
dashmap = "6"
arc-swap = "1"
thiserror = "2"
tokio-util = "0.7"

[dev-dependencies]
tower = { version = "0.5", features = ["util"] }
```

- [ ] **Step 3: cargo check 验证依赖**

```bash
cd ~/.hermes/projects/harness && cargo check 2>&1
```
Expected: 下载依赖，编译通过（有 unused warnings 正常）。

- [ ] **Step 4: 编写 lib.rs 骨架**

```rust
pub mod config;
pub mod contract;
pub mod service;
pub mod bus;
pub mod evaluator;
pub mod guard;
pub mod telemetry;
mod harness;

pub use harness::Harness;
pub use config::HarnessConfig;
pub use contract::{ServiceContract, CapacityContract, QualityContract, HealthContract, ResilienceContract, CircuitConfig, RateLimitConfig, FailureAction};
pub use service::{Service, Context, HealthStatus, HarnessError, Response};
```

- [ ] **Step 5: cargo check 确认骨架编译**

```bash
cd ~/.hermes/projects/harness && cargo check 2>&1
```
Expected: 编译失败（模块文件为空）→ 正常，下一步逐个创建。

- [ ] **Step 6: Git init + 首次提交**

```bash
cd ~/.hermes/projects/harness && git init && git add -A && git commit -m "init: harness project skeleton"
```

---

## Phase 1: 核心类型定义

### Task 1: 契约类型 (ServiceContract)

**Files:**
- Create: `harness/src/contract.rs`
- Create: `harness/tests/contract_tests.rs`

- [ ] **Step 1: 编写测试**

```rust
// tests/contract_tests.rs
use harness::contract::*;

#[test]
fn test_default_contract() {
    let c = ServiceContract::new("test-svc");
    assert_eq!(c.name, "test-svc");
    assert_eq!(c.capacity.max_qps, 1000);
    assert_eq!(c.quality.p99_latency_ms, 100);
    assert_eq!(c.resilience.on_failure, FailureAction::Restart);
}

#[test]
fn test_contract_builder() {
    let c = ServiceContract::new("order")
        .qps(5000)
        .p99(50)
        .on_failure(FailureAction::Degrade);
    assert_eq!(c.capacity.max_qps, 5000);
    assert_eq!(c.quality.p99_latency_ms, 50);
    assert_eq!(c.resilience.on_failure, FailureAction::Degrade);
}

#[test]
fn test_circuit_config_default() {
    let cc = CircuitConfig::default();
    assert!(cc.failure_threshold > 0);
    assert!(cc.success_threshold > 0);
    assert!(cc.timeout_secs > 0);
}
```

- [ ] **Step 2: 运行测试确认失败**

```bash
cd ~/.hermes/projects/harness && cargo test 2>&1
```
Expected: FAIL — 模块未实现。

- [ ] **Step 3: 实现 contract.rs**

```rust
// src/contract.rs
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServiceContract {
    pub name: &'static str,
    pub capacity: CapacityContract,
    pub quality: QualityContract,
    pub health: HealthContract,
    pub resilience: ResilienceContract,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CapacityContract {
    pub max_qps: u32,
    pub max_concurrency: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QualityContract {
    pub p99_latency_ms: u64,
    pub error_rate_pct: f64,
    pub max_memory_mb: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HealthContract {
    pub interval_secs: u64,
    pub timeout_ms: u64,
    pub healthy_threshold: u8,
    pub unhealthy_threshold: u8,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResilienceContract {
    pub circuit_breaker: CircuitConfig,
    pub rate_limit: RateLimitConfig,
    pub on_failure: FailureAction,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum FailureAction {
    Panic,
    Degrade,
    Restart,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CircuitConfig {
    pub failure_threshold: u32,
    pub success_threshold: u32,
    pub timeout_secs: u64,
}

impl Default for CircuitConfig {
    fn default() -> Self {
        Self { failure_threshold: 5, success_threshold: 2, timeout_secs: 30 }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RateLimitConfig {
    pub max_requests_per_second: u32,
}

impl Default for RateLimitConfig {
    fn default() -> Self {
        Self { max_requests_per_second: 1000 }
    }
}

impl ServiceContract {
    pub fn new(name: &'static str) -> Self {
        ServiceContract {
            name,
            capacity: CapacityContract { max_qps: 1000, max_concurrency: 100 },
            quality: QualityContract { p99_latency_ms: 100, error_rate_pct: 1.0, max_memory_mb: 128 },
            health: HealthContract { interval_secs: 10, timeout_ms: 1000, healthy_threshold: 2, unhealthy_threshold: 3 },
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

- [ ] **Step 4: 运行测试**

```bash
cd ~/.hermes/projects/harness && cargo test 2>&1
```
Expected: 3 tests PASS.

- [ ] **Step 5: Commit**

```bash
cd ~/.hermes/projects/harness && git add -A && git commit -m "feat: ServiceContract type with builder pattern"
```

### Task 2: Service trait + Context

**Files:**
- Create: `harness/src/service.rs`
- Append: `harness/tests/contract_tests.rs` (add trait tests)

- [ ] **Step 1: 实现 service.rs**

```rust
// src/service.rs
use async_trait::async_trait;
use http::Response as HttpResponse;
use hyper::body::Body;
use std::time::Instant;
use crate::contract::ServiceContract;

pub type Response = HttpResponse<Body>;

#[derive(Debug, Clone)]
pub enum HealthStatus {
    Healthy,
    Degraded { reason: String },
    Unhealthy { reason: String },
}

#[derive(Debug)]
pub enum HarnessError {
    ServiceError { status: u16, message: String },
    Timeout,
    ServicePanic { service: &'static str, message: String },
}

/// 请求上下文 — Harness 自动注入，业务代码可选使用
pub struct Context {
    pub trace_id: String,
    pub req_id: String,
    pub service_name: &'static str,
    pub deadline: Instant,
    // 后续 Task 实现 LogHandle/MetricsHandle/SpanHandle 后补字段
}

impl Context {
    pub fn new(trace_id: String, req_id: String, service_name: &'static str, deadline: Instant) -> Self {
        Self { trace_id, req_id, service_name, deadline }
    }
}

#[async_trait]
pub trait Service: Send + Sync {
    fn contract() -> ServiceContract where Self: Sized;
    fn route() -> &'static str;
    async fn handle(&self, ctx: Context) -> Result<Response, HarnessError>;
    async fn health(&self) -> HealthStatus;
}
```

- [ ] **Step 2: cargo check**

```bash
cd ~/.hermes/projects/harness && cargo check 2>&1
```
Expected: 编译通过（如有 `unused import` 警告正常）。

- [ ] **Step 3: Commit**

```bash
cd ~/.hermes/projects/harness && git add -A && git commit -m "feat: Service trait + Context"
```

### Task 3: HarnessConfig

**Files:**
- Create: `harness/src/config.rs`

- [ ] **Step 1: 实现 config.rs**

```rust
// src/config.rs
pub struct HarnessConfig {
    pub service_name: &'static str,
    pub log_level: &'static str,
    pub otel_endpoint: &'static str,
    pub metrics_port: u16,
    pub graceful_timeout_secs: u64,
    pub crash_loop_window_secs: u64,
    pub crash_loop_max_restarts: u32,
}

impl Default for HarnessConfig {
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
```

- [ ] **Step 2: cargo check**

```bash
cd ~/.hermes/projects/harness && cargo check 2>&1
```
Expected: 编译通过。

- [ ] **Step 3: Commit**

```bash
cd ~/.hermes/projects/harness && git add -A && git commit -m "feat: HarnessConfig"
```

---

## Phase 2: 五道防线守卫

### Task 4: RateLimiter (令牌桶)

**Files:**
- Create: `harness/src/guard/rate_limit.rs`
- Create: `harness/src/guard/mod.rs`
- Create: `harness/tests/guard_tests.rs`

- [ ] **Step 1: 编写测试**

```rust
// tests/guard_tests.rs
use harness::guard::rate_limit::TokenBucket;

#[test]
fn test_token_bucket_acquire_and_exhaust() {
    let mut bucket = TokenBucket::new(10, 10.0);
    // 第一次获取10个
    for _ in 0..10 {
        assert!(bucket.try_acquire());
    }
    // 第11个应该失败
    assert!(!bucket.try_acquire());
}

#[test]
fn test_token_bucket_refill() {
    let mut bucket = TokenBucket::new(10, 100.0); // 100 tokens/sec
    // 耗尽
    for _ in 0..10 { bucket.try_acquire(); }
    assert!(!bucket.try_acquire());
    // 等一段后应该恢复
    std::thread::sleep(std::time::Duration::from_millis(50));
    assert!(bucket.try_acquire());
}
```

- [ ] **Step 2: 实现 rate_limit.rs**

```rust
// src/guard/rate_limit.rs
use std::time::Instant;

pub struct TokenBucket {
    tokens: f64,
    max_tokens: f64,
    rate: f64,            // tokens per second
    last_refill: Instant,
}

impl TokenBucket {
    pub fn new(max_tokens: u32, rate: f64) -> Self {
        Self {
            tokens: max_tokens as f64,
            max_tokens: max_tokens as f64,
            rate,
            last_refill: Instant::now(),
        }
    }

    fn refill(&mut self) {
        let now = Instant::now();
        let elapsed = (now - self.last_refill).as_secs_f64();
        self.tokens = (self.tokens + elapsed * self.rate).min(self.max_tokens);
        self.last_refill = now;
    }

    pub fn try_acquire(&mut self) -> bool {
        self.refill();
        if self.tokens >= 1.0 {
            self.tokens -= 1.0;
            true
        } else {
            false
        }
    }
}

// mod.rs
pub mod rate_limit;
```

- [ ] **Step 3: 运行测试**

```bash
cd ~/.hermes/projects/harness && cargo test token_bucket 2>&1
```
Expected: 2 tests PASS.

- [ ] **Step 4: Commit**

```bash
cd ~/.hermes/projects/harness && git add -A && git commit -m "feat: TokenBucket rate limiter"
```

### Task 5: CircuitBreaker (熔断器)

**Files:**
- Create: `harness/src/guard/circuit_breaker.rs`
- Modify: `harness/src/guard/mod.rs` (add `pub mod circuit_breaker;`)
- Append: `harness/tests/guard_tests.rs`

- [ ] **Step 1: 追加测试**

```rust
// 追加到 tests/guard_tests.rs
use harness::guard::circuit_breaker::{CircuitBreaker, CircuitState};
use harness::contract::CircuitConfig;

#[test]
fn test_circuit_breaker_trips_after_failures() {
    let config = CircuitConfig { failure_threshold: 3, success_threshold: 2, timeout_secs: 1 };
    let cb = CircuitBreaker::new(config);
    assert!(cb.allow_request());
    cb.record_failure();
    cb.record_failure();
    cb.record_failure();
    assert!(!cb.allow_request());
    assert_eq!(cb.state(), CircuitState::Open);
}

#[test]
fn test_circuit_breaker_half_open_after_timeout() {
    let config = CircuitConfig { failure_threshold: 3, success_threshold: 2, timeout_secs: 0 };
    let cb = CircuitBreaker::new(config);
    for _ in 0..3 { cb.record_failure(); }
    assert!(!cb.allow_request());
    std::thread::sleep(std::time::Duration::from_millis(10));
    assert!(cb.allow_request()); // half-open
    assert_eq!(cb.state(), CircuitState::HalfOpen);
}
```

- [ ] **Step 2: 实现 circuit_breaker.rs**

```rust
// src/guard/circuit_breaker.rs
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::time::Instant;
use crate::contract::CircuitConfig;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CircuitState {
    Closed = 0,
    Open = 1,
    HalfOpen = 2,
}

pub struct CircuitBreaker {
    state: AtomicU8,
    failure_count: AtomicU64,
    success_count: AtomicU64,
    last_failure: std::sync::Mutex<Instant>,
    config: CircuitConfig,
}

impl CircuitBreaker {
    pub fn new(config: CircuitConfig) -> Self {
        Self {
            state: AtomicU8::new(CircuitState::Closed as u8),
            failure_count: AtomicU64::new(0),
            success_count: AtomicU64::new(0),
            last_failure: std::sync::Mutex::new(Instant::now()),
            config,
        }
    }

    pub fn allow_request(&self) -> bool {
        match self.load_state() {
            CircuitState::Closed => true,
            CircuitState::Open => {
                let elapsed = self.last_failure.lock().unwrap().elapsed().as_secs();
                if elapsed >= self.config.timeout_secs {
                    self.state.store(CircuitState::HalfOpen as u8, Ordering::SeqCst);
                    true
                } else {
                    false
                }
            }
            CircuitState::HalfOpen => true,
        }
    }

    pub fn record_success(&self) {
        if matches!(self.load_state(), CircuitState::HalfOpen) {
            let count = self.success_count.fetch_add(1, Ordering::SeqCst) + 1;
            if count >= self.config.success_threshold as u64 {
                self.state.store(CircuitState::Closed as u8, Ordering::SeqCst);
                self.failure_count.store(0, Ordering::SeqCst);
                self.success_count.store(0, Ordering::SeqCst);
            }
        }
    }

    pub fn record_failure(&self) {
        let count = self.failure_count.fetch_add(1, Ordering::SeqCst) + 1;
        *self.last_failure.lock().unwrap() = Instant::now();
        if count >= self.config.failure_threshold as u64 {
            self.state.store(CircuitState::Open as u8, Ordering::SeqCst);
        }
    }

    pub fn state(&self) -> CircuitState { self.load_state() }

    fn load_state(&self) -> CircuitState {
        match self.state.load(Ordering::SeqCst) {
            0 => CircuitState::Closed,
            1 => CircuitState::Open,
            2 => CircuitState::HalfOpen,
            _ => CircuitState::Closed,
        }
    }
}
```

- [ ] **Step 3: 更新 guard/mod.rs**

```rust
// src/guard/mod.rs
pub mod rate_limit;
pub mod circuit_breaker;
```

- [ ] **Step 4: 运行测试**

```bash
cd ~/.hermes/projects/harness && cargo test circuit 2>&1
```
Expected: 2 tests PASS.

- [ ] **Step 5: Commit**

```bash
cd ~/.hermes/projects/harness && git add -A && git commit -m "feat: CircuitBreaker with Closed/Open/HalfOpen"
```

### Task 6: Backpressure + PanicIsolate + CrashLoop + GracefulShutdown

**Files:**
- Create: `harness/src/guard/backpressure.rs`
- Create: `harness/src/guard/panic_isolate.rs`
- Create: `harness/src/guard/crash_loop.rs`
- Create: `harness/src/guard/graceful_shutdown.rs`
- Modify: `harness/src/guard/mod.rs`

由于这4个 guard 逻辑较独立，逐个实现。

- [ ] **Step 1: backpressure.rs**

```rust
// src/guard/backpressure.rs
use std::sync::Arc;
use tokio::sync::Semaphore;

pub struct BackpressureGuard {
    semaphore: Arc<Semaphore>,
    timeout: std::time::Duration,
}

impl BackpressureGuard {
    pub fn new(max_concurrency: u32, acquire_timeout_ms: u64) -> Self {
        Self {
            semaphore: Arc::new(Semaphore::new(max_concurrency as usize)),
            timeout: std::time::Duration::from_millis(acquire_timeout_ms),
        }
    }

    pub async fn acquire(&self) -> Result<BackpressurePermit<'_>, BackpressureError> {
        tokio::time::timeout(self.timeout, self.semaphore.acquire())
            .await
            .map_err(|_| BackpressureError::Timeout)?
            .map_err(|_| BackpressureError::Closed)
    }

    pub fn available(&self) -> usize {
        self.semaphore.available_permits()
    }
}

pub struct BackpressurePermit<'a> {
    _permit: tokio::sync::SemaphorePermit<'a>,
}

#[derive(Debug)]
pub enum BackpressureError {
    Timeout,
    Closed,
}
```

- [ ] **Step 2: panic_isolate.rs**

```rust
// src/guard/panic_isolate.rs
use std::panic::{self, AssertUnwindSafe};
use std::future::Future;

pub async fn catch_panic<F, T>(future: F) -> Result<T, String>
where
    F: Future<Output = T>,
{
    let result = AssertUnwindSafe(future).catch_unwind().await;
    result.map_err(|e| {
        if let Some(s) = e.downcast_ref::<&str>() {
            s.to_string()
        } else if let Some(s) = e.downcast_ref::<String>() {
            s.clone()
        } else {
            "unknown panic".to_string()
        }
    })
}
```

- [ ] **Step 3: crash_loop.rs**

```rust
// src/guard/crash_loop.rs
use std::time::Instant;

pub struct CrashLoopDetector {
    window_secs: u64,
    max_restarts: u32,
    restarts: Vec<Instant>,
}

impl CrashLoopDetector {
    pub fn new(window_secs: u64, max_restarts: u32) -> Self {
        Self { window_secs, max_restarts, restarts: Vec::new() }
    }

    pub fn record_restart(&mut self) -> bool {
        let now = Instant::now();
        let window = std::time::Duration::from_secs(self.window_secs);
        self.restarts.retain(|t| now - *t < window);
        self.restarts.push(now);
        self.restarts.len() > self.max_restarts as usize
    }
}
```

- [ ] **Step 4: graceful_shutdown.rs**

```rust
// src/guard/graceful_shutdown.rs
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::signal;

pub struct GracefulShutdown {
    draining: Arc<AtomicBool>,
    graceful_timeout: Duration,
}

impl GracefulShutdown {
    pub fn new(graceful_timeout_secs: u64) -> Self {
        Self {
            draining: Arc::new(AtomicBool::new(false)),
            graceful_timeout: Duration::from_secs(graceful_timeout_secs),
        }
    }

    pub fn is_draining(&self) -> bool {
        self.draining.load(Ordering::SeqCst)
    }

    pub fn draining_flag(&self) -> Arc<AtomicBool> {
        self.draining.clone()
    }

    pub async fn wait_for_signal(self) {
        let _ = signal::ctrl_c().await;
        tracing::info!("received shutdown signal, draining...");
        self.draining.store(true, Ordering::SeqCst);
        // 等待排空
        tokio::time::sleep(self.graceful_timeout).await;
        tracing::info!("shutdown complete");
    }
}
```

- [ ] **Step 5: 更新 guard/mod.rs**

```rust
// src/guard/mod.rs
pub mod rate_limit;
pub mod circuit_breaker;
pub mod backpressure;
pub mod panic_isolate;
pub mod crash_loop;
pub mod graceful_shutdown;
```

- [ ] **Step 6: cargo check**

```bash
cd ~/.hermes/projects/harness && cargo check 2>&1
```
Expected: 编译通过。

- [ ] **Step 7: Commit**

```bash
cd ~/.hermes/projects/harness && git add -A && git commit -m "feat: Backpressure + PanicIsolate + CrashLoop + GracefulShutdown"
```

---

## Phase 3: 遥测（日志/追踪/指标）

### Task 7: Telemetry 初始化

**Files:**
- Create: `harness/src/telemetry/logging.rs`
- Create: `harness/src/telemetry/tracing.rs`
- Create: `harness/src/telemetry/metrics.rs`
- Create: `harness/src/telemetry/mod.rs`

- [ ] **Step 1: logging.rs**

```rust
// src/telemetry/logging.rs
use tracing_subscriber::{fmt, EnvFilter, layer::SubscriberExt};

pub fn init_logging(service_name: &str, log_level: &str) {
    let env_filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new(log_level));

    let subscriber = tracing_subscriber::registry()
        .with(env_filter)
        .with(fmt::Layer::new().json());

    tracing::subscriber::set_global_default(subscriber)
        .expect("failed to set global tracing subscriber");

    tracing::info!(service = service_name, "logging initialized");
}
```

- [ ] **Step 2: tracing.rs**

```rust
// src/telemetry/tracing.rs
use opentelemetry::trace::TracerProvider as _;
use opentelemetry_sdk::trace::SdkTracerProvider;
use opentelemetry_otlp::WithExportConfig;
use tracing_opentelemetry::OpenTelemetryLayer;
use tracing_subscriber::layer::SubscriberExt;

pub fn init_tracing(service_name: &str, otel_endpoint: &str) -> Option<opentelemetry_sdk::trace::TracerProvider> {
    if otel_endpoint.is_empty() {
        tracing::info!("no OTLP endpoint configured, skipping tracing export");
        return None;
    }

    let exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_http()
        .with_endpoint(otel_endpoint)
        .build()
        .expect("failed to build OTLP exporter");

    let provider = SdkTracerProvider::builder()
        .with_batch_exporter(exporter)
        .build();

    let tracer = provider.tracer(service_name.to_string());
    let _ = opentelemetry::global::set_tracer_provider(provider.clone());

    tracing::info!(endpoint = otel_endpoint, "OTLP tracing initialized");
    Some(provider)
}
```

- [ ] **Step 3: metrics.rs**

```rust
// src/telemetry/metrics.rs
use metrics_exporter_prometheus::PrometheusBuilder;
use std::net::SocketAddr;

pub fn init_metrics(port: u16) {
    let addr: SocketAddr = ([0, 0, 0, 0], port).into();
    PrometheusBuilder::new()
        .with_http_listener(addr)
        .install()
        .expect("failed to install Prometheus exporter");

    // 注册基础指标
    metrics::describe_counter!("harness_requests_total", "total requests per service");
    metrics::describe_gauge!("harness_requests_active", "active requests per service");
    metrics::describe_histogram!("harness_request_duration_seconds", "request duration histogram");

    tracing::info!(port, "Prometheus metrics exporter started");
}
```

- [ ] **Step 4: mod.rs**

```rust
// src/telemetry/mod.rs
pub mod logging;
pub mod tracing;
pub mod metrics;
```

- [ ] **Step 5: cargo check**

```bash
cd ~/.hermes/projects/harness && cargo check 2>&1
```
Expected: 编译通过（可能有 unused import 警告）。

- [ ] **Step 6: Commit**

```bash
cd ~/.hermes/projects/harness && git add -A && git commit -m "feat: telemetry (logging + OTLP tracing + Prometheus metrics)"
```

---

## Phase 4: Evaluator

### Task 8: Evaluator 核心 + 优先级链

**Files:**
- Create: `harness/src/evaluator/mod.rs`
- Create: `harness/src/evaluator/health.rs`
- Create: `harness/src/evaluator/metrics.rs`
- Create: `harness/src/evaluator/trace.rs`
- Create: `harness/src/evaluator/enforcer.rs`

- [ ] **Step 1: mod.rs (Evaluator 调度 + 优先级)**

```rust
// src/evaluator/mod.rs
pub mod health;
pub mod metrics;
pub mod trace;
pub mod enforcer;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum EvaluatorAction {
    None = 0,
    Alert = 1,
    RateLimit = 2,
    Backpressure = 3,
    CircuitBreak = 4,
    Degrade = 5,
    Restart = 6,
    CrashLoopStop = 7,
}

pub struct Evaluator {
    health: health::HealthChecker,
    metrics: metrics::MetricsCollector,
    enforcer: enforcer::ContractEnforcer,
}

impl Evaluator {
    pub fn new() -> Self {
        Self {
            health: health::HealthChecker::new(),
            metrics: metrics::MetricsCollector::new(),
            enforcer: enforcer::ContractEnforcer::new(),
        }
    }

    /// 请求前检查：限流 → 背压 → 熔断
    pub async fn pre_check(&self, contract: &crate::contract::ServiceContract) -> Result<(), EvaluatorAction> {
        // TODO: 后续 Task 接入 RateLimiter/Backpressure/CircuitBreaker
        Ok(())
    }

    /// 请求后记录
    pub fn post_check(&self, contract: &crate::contract::ServiceContract, duration: std::time::Duration, is_error: bool) {
        self.metrics.record(contract.name, duration, is_error);
    }

    pub fn metrics(&self) -> &metrics::MetricsCollector { &self.metrics }
}
```

- [ ] **Step 2: health.rs**

```rust
// src/evaluator/health.rs
pub struct HealthChecker { /* TODO Phase 2: background health loop */ }
impl HealthChecker { pub fn new() -> Self { Self {} } }
```

- [ ] **Step 3: metrics.rs**

```rust
// src/evaluator/metrics.rs
use dashmap::DashMap;
use std::time::Duration;

pub struct PerServiceMetrics {
    pub total_requests: std::sync::atomic::AtomicU64,
    pub error_count: std::sync::atomic::AtomicU64,
    pub total_latency_ns: std::sync::atomic::AtomicU64,
}

impl PerServiceMetrics {
    fn new() -> Self {
        Self {
            total_requests: std::sync::atomic::AtomicU64::new(0),
            error_count: std::sync::atomic::AtomicU64::new(0),
            total_latency_ns: std::sync::atomic::AtomicU64::new(0),
        }
    }
}

pub struct MetricsCollector {
    services: DashMap<String, PerServiceMetrics>,
}

impl MetricsCollector {
    pub fn new() -> Self { Self { services: DashMap::new() } }

    pub fn record(&self, service: &str, duration: Duration, is_error: bool) {
        let entry = self.services.entry(service.to_string()).or_insert_with(PerServiceMetrics::new);
        let metrics = entry.value();
        metrics.total_requests.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        metrics.total_latency_ns.fetch_add(duration.as_nanos() as u64, std::sync::atomic::Ordering::Relaxed);
        if is_error {
            metrics.error_count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        // 同时更新 Prometheus 指标
        metrics::counter!("harness_requests_total", "service" => service.to_string()).increment(1);
        metrics::histogram!("harness_request_duration_seconds", "service" => service.to_string())
            .record(duration.as_secs_f64());
    }

    pub fn error_rate(&self, service: &str) -> f64 {
        if let Some(m) = self.services.get(service) {
            let total = m.total_requests.load(std::sync::atomic::Ordering::Relaxed) as f64;
            if total > 0.0 {
                return m.error_count.load(std::sync::atomic::Ordering::Relaxed) as f64 / total;
            }
        }
        0.0
    }
}
```

- [ ] **Step 4: trace.rs + enforcer.rs (stub)**

```rust
// src/evaluator/trace.rs
pub struct TraceAnalyzer;
impl TraceAnalyzer { pub fn new() -> Self { Self {} } }

// src/evaluator/enforcer.rs
use super::EvaluatorAction;
use crate::contract::ServiceContract;

pub struct ContractEnforcer;
impl ContractEnforcer {
    pub fn new() -> Self { Self {} }
    pub fn check(&self, _contract: &ServiceContract, _error_rate: f64, _p99_ms: f64, _qps: f64) -> EvaluatorAction {
        EvaluatorAction::None
    }
}
```

- [ ] **Step 5: cargo check**

```bash
cd ~/.hermes/projects/harness && cargo check 2>&1
```
Expected: 编译通过。

- [ ] **Step 6: Commit**

```bash
cd ~/.hermes/projects/harness && git add -A && git commit -m "feat: Evaluator core with priority chain + MetricsCollector"
```

---

## Phase 5: ServiceBus + Harness 总装

### Task 9: ServiceBus

**Files:**
- Create: `harness/src/bus.rs`

- [ ] **Step 1: 实现 bus.rs**

```rust
// src/bus.rs
use std::sync::Arc;
use std::time::Instant;
use hyper::body::Body;
use crate::contract::ServiceContract;
use crate::service::{Service, Context, Response, HarnessError};
use crate::evaluator::Evaluator;
use crate::guard::panic_isolate;

pub struct ServiceBus {
    services: Vec<(&'static str, Arc<dyn Service>, ServiceContract)>,
    evaluator: Arc<Evaluator>,
}

impl ServiceBus {
    pub fn new(evaluator: Arc<Evaluator>) -> Self {
        Self { services: Vec::new(), evaluator }
    }

    pub fn register(&mut self, service: Arc<dyn Service>, contract: ServiceContract) {
        let route = service.route();
        let name = contract.name;
        self.services.push((route, service, contract));
        tracing::info!(name, route, "service registered");
    }

    pub async fn dispatch(
        &self,
        path: &str,
        body: hyper::body::Incoming,
    ) -> Response {
        // 路由匹配：最长前缀
        let Some((route, service, contract)) = self.services.iter()
            .filter(|(r, _, _)| path.starts_with(*r))
            .max_by_key(|(r, _, _)| r.len())
        else {
            return Response::builder()
                .status(404)
                .body(Body::from("not found"))
                .unwrap();
        };

        let trace_id = uuid::Uuid::new_v4().to_string();
        let req_id = uuid::Uuid::new_v4().to_string();
        let deadline = Instant::now() + std::time::Duration::from_secs(30);
        let ctx = Context::new(trace_id, req_id, contract.name, deadline);
        let start = Instant::now();

        // pre: Evaluator
        if let Err(_action) = self.evaluator.pre_check(contract).await {
            return Response::builder()
                .status(503)
                .body(Body::from("service unavailable"))
                .unwrap();
        }

        // deadline check
        if ctx.deadline <= Instant::now() {
            return Response::builder()
                .status(504)
                .body(Body::from("upstream timeout"))
                .unwrap();
        }

        // dispatch with timeout
        let result = tokio::time::timeout_at(
            tokio::time::Instant::from_std(ctx.deadline),
            panic_isolate::catch_panic(service.handle(ctx)),
        ).await;

        let duration = start.elapsed();
        let is_error = match &result {
            Ok(Ok(Ok(_))) => false,
            _ => true,
        };
        self.evaluator.post_check(contract, duration, is_error);

        match result {
            Ok(Ok(Ok(resp))) => resp,
            Ok(Ok(Err(_))) | Ok(Err(_)) => Response::builder()
                .status(500)
                .body(Body::from("internal error"))
                .unwrap(),
            Err(_) => Response::builder()
                .status(504)
                .body(Body::from("timeout"))
                .unwrap(),
        }
    }
}
```

- [ ] **Step 2: cargo check**

```bash
cd ~/.hermes/projects/harness && cargo check 2>&1
```
Expected: 可能编译失败（类型不匹配）。如有编译错误，修复后再跑。

- [ ] **Step 3: Commit**

```bash
cd ~/.hermes/projects/harness && git add -A && git commit -m "feat: ServiceBus with routing + dispatch + evaluator hooks"
```

### Task 10: Harness 主程序

**Files:**
- Create: `harness/src/harness.rs`

- [ ] **Step 1: 实现 harness.rs**

```rust
// src/harness.rs
use std::sync::Arc;
use std::net::SocketAddr;
use axum::{Router, routing::any, extract::{Path, BodyStream}};
use crate::config::HarnessConfig;
use crate::contract::ServiceContract;
use crate::service::Service;
use crate::bus::ServiceBus;
use crate::evaluator::Evaluator;
use crate::telemetry;

pub struct Harness {
    config: HarnessConfig,
    bus: ServiceBus,
    evaluator: Arc<Evaluator>,
}

impl Harness {
    pub fn new(config: HarnessConfig) -> Self {
        telemetry::logging::init_logging(config.service_name, config.log_level);
        telemetry::tracing::init_tracing(config.service_name, config.otel_endpoint);
        telemetry::metrics::init_metrics(config.metrics_port);

        let evaluator = Arc::new(Evaluator::new());
        let bus = ServiceBus::new(evaluator.clone());

        Self { config, bus, evaluator }
    }

    pub fn register(mut self, service: impl Service + 'static, contract: ServiceContract) -> Self {
        self.bus.register(Arc::new(service), contract);
        self
    }

    pub async fn serve(self, addr: &str) {
        let bus = Arc::new(self.bus);

        let app = Router::new()
            .route("/{*path}", any({
                let bus = bus.clone();
                move |Path(path): Path<String>, body: hyper::body::Incoming| {
                    let bus = bus.clone();
                    async move {
                        let resp = bus.dispatch(&format!("/{}", path), body).await;
                        resp
                    }
                }
            }));

        let addr: SocketAddr = addr.parse().expect("invalid bind address");
        tracing::info!("harness starting on {}", addr);

        let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
        axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = tokio::signal::ctrl_c().await;
                tracing::info!("shutting down...");
            })
            .await
            .unwrap();
    }
}
```

- [ ] **Step 2: cargo check**

```bash
cd ~/.hermes/projects/harness && cargo check 2>&1
```
Expected: 编译错误 → 逐步修复。常见问题：
- `axum::routing::any` API 可能需要调整
- `hyper::body::Incoming` 可能在 extractor 里不可用
- 路由可能需要 `{*path}` 或不同的 handler 签名

逐个修复编译错误，每修复一个 `cargo check` 确认。

- [ ] **Step 3: 修复所有编译错误后，Commit**

```bash
cd ~/.hermes/projects/harness && git add -A && git commit -m "feat: Harness main with axum serve + graceful shutdown"
```

---

## Phase 6: Examples + 端到端测试

### Task 11: 最小可运行示例

**Files:**
- Create: `harness/examples/basic.rs`

- [ ] **Step 1: 编写 basic.rs**

```rust
// examples/basic.rs
use async_trait::async_trait;
use harness::*;

struct HelloService;

#[async_trait]
impl Service for HelloService {
    fn contract() -> ServiceContract { ServiceContract::new("hello").qps(100) }
    fn route() -> &'static str { "/api/hello" }

    async fn handle(&self, ctx: Context) -> Result<Response, HarnessError> {
        let body = format!("Hello from {}! trace_id={}", ctx.service_name, ctx.trace_id);
        Ok(Response::builder()
            .status(200)
            .header("content-type", "text/plain")
            .body(hyper::body::Body::from(body))
            .unwrap())
    }

    async fn health(&self) -> HealthStatus { HealthStatus::Healthy }
}

#[tokio::main]
async fn main() {
    let config = HarnessConfig {
        service_name: "hello-world",
        otel_endpoint: "",  // 不导出 tracing
        ..HarnessConfig::default()
    };

    Harness::new(config)
        .register(HelloService, ServiceContract::new("hello"))
        .serve("127.0.0.1:3000")
        .await;
}
```

- [ ] **Step 2: 编译 example**

```bash
cd ~/.hermes/projects/harness && cargo build --example basic 2>&1
```
Expected: 编译成功。

- [ ] **Step 3: 启动并测试**

```bash
# Terminal 1: 启动
cd ~/.hermes/projects/harness && cargo run --example basic &
sleep 2

# Terminal 2: 测试
curl -v http://127.0.0.1:3000/api/hello 2>&1
# Expected: 200 OK + "Hello from hello!"

curl http://127.0.0.1:9090/metrics 2>&1 | head -10
# Expected: Prometheus metrics

kill %1
```

- [ ] **Step 4: Commit**

```bash
cd ~/.hermes/projects/harness && git add -A && git commit -m "feat: basic hello-world example"
```

---

## Phase 7: 完善

### Task 12: 健康检查后台循环 + ContractEnforcer 完整实现

接入 Phase 4 的 stub → 实际功能。

### Task 13: 把 guard 接入 Bus 的 pre_check

RateLimiter / Backpressure / CircuitBreaker 在 Bus.dispatch 的 pre_check 阶段生效。

### Task 14: 完整测试 (单元 + 集成)

覆盖：契约序列化、令牌桶并发、熔断器状态机、Bus 路由、Evaluator 优先级。

---

## 实施顺序

```
Phase 0: Task 0  (项目骨架)
Phase 1: Tasks 1-3 (核心类型)
Phase 2: Tasks 4-6 (五道防线)
Phase 3: Task 7  (遥测)
Phase 4: Task 8  (Evaluator)
Phase 5: Tasks 9-10 (Bus + Harness 总装)
Phase 6: Task 11 (Example 验证)
Phase 7: Tasks 12-14 (完善)
```

每个 Task 独立可测试，提交粒度细。Phase 1-5 完成后 `basic.rs` 即可运行，Phase 7 是完善层。
