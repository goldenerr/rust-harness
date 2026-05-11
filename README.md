# 🏗️ Harness — Rust 高并发服务脚手架

> Inspired by the Anthropic "Building Effective Agents" architecture:  
> **Planner → Generator → Evaluator**,  
> delivered as a single import: `Harness::new()` → `.register()` → `.serve()`

Zero-invasion cross-cutting concerns: logging, tracing, metrics, rate limiting,
circuit breaking, backpressure, health checks, and contract enforcement —
all wired in automatically. Your business code stays clean.

---

## Quick Start

```rust
use harness::*;
use async_trait::async_trait;

struct HelloService;

#[async_trait]
impl Service for HelloService {
    async fn handle(&self, ctx: ServiceContext) -> Result<Response, HarnessError> {
        let body = format!("Hello from {}! trace_id={}", ctx.service_name, ctx.trace_id);
        let mut resp = Response::new(body);
        *resp.status_mut() = http::StatusCode::OK;
        Ok(resp)
    }

    async fn health(&self) -> HealthStatus { HealthStatus::Healthy }
}

#[tokio::main]
async fn main() {
    Harness::new(HarnessConfig::default())
        .register(HelloService, ServiceContract::new("hello"), "/api/hello")
        .await
        .serve("127.0.0.1:3000")
        .await;
}
```

```bash
$ curl http://localhost:3000/api/hello
Hello from hello! trace_id=35fd3757-85a6-45e8-b549-c0bb8a4264df

$ curl http://localhost:9090/metrics
harness_requests_total{service="hello"} 1
```

---

## Architecture

```
┌─────────────────────────────────────────────────────────┐
│                       Harness                            │
│                                                         │
│  ┌──────────┐   ┌───────────────┐   ┌───────────────┐  │
│  │  Axum    │──▶│  ServiceBus   │──▶│  Evaluator    │  │
│  │  Router  │   │               │   │               │  │
│  │          │   │  route match  │   │  pre_check:   │  │
│  │  /*path  │   │  trace_id     │   │  ┌─────────┐  │  │
│  │  catch   │   │  deadline     │   │  │RateLimit│  │  │
│  │  all     │   │  dispatch     │   │  ├─────────┤  │  │
│  └──────────┘   │  post_check   │   │  │Circuit  │  │  │
│                 └───────────────┘   │  │Breaker  │  │  │
│                                     │  ├─────────┤  │  │
│  ┌──────────────────────────────┐   │  │Backpres │  │  │
│  │   Background Tasks           │   │  └─────────┘  │  │
│  │                              │   │               │  │
│  │  🔄 HealthChecker (10s)     │   │  post_check:  │  │
│  │  📏 ContractEnforcer (30s)  │   │  metrics +    │  │
│  └──────────────────────────────┘   │  cb state     │  │
│                                     └───────────────┘  │
│  ┌────────────────────────────────────────────────────┐ │
│  │  Five Lines of Defense                             │ │
│  │  TokenBucket · CircuitBreaker · Backpressure       │ │
│  │  PanicIsolate · CrashLoopDetector                  │ │
│  └────────────────────────────────────────────────────┘ │
│  ┌────────────────────────────────────────────────────┐ │
│  │  Telemetry                                         │ │
│  │  JSON logs · OTLP tracing · Prometheus :9090       │ │
│  └────────────────────────────────────────────────────┘ │
└─────────────────────────────────────────────────────────┘
```

### Request Flow

```
Request
  │
  ▼
ServiceBus.dispatch(path)
  │
  ├─ route match (longest prefix)
  ├─ trace_id + req_id generation
  │
  ▼
Evaluator.pre_check()
  ├─ 1. RateLimit  (TokenBucket)  ──▶ 503 "rate limited"
  ├─ 2. CircuitBreaker            ──▶ 503 "circuit open"
  ├─ 3. Backpressure              ──▶ 503 "overloaded"
  │
  ▼
Service.handle(ctx)  ◀── YOUR CODE HERE
  │
  ▼
Evaluator.post_check()
  ├─ metrics.record()
  ├─ circuit_breaker.record_success/failure()
```

---

## ServiceContract — SLA Builder

Set expectations, Harness enforces them:

```rust
ServiceContract::new("order-service")
    .qps(5000)                    // max requests/sec
    .p99(50)                      // p99 latency in ms
    .on_failure(FailureAction::Degrade)  // Panic | Degrade | Restart
```

| Field | Default | Description |
|-------|---------|-------------|
| `capacity.max_qps` | 1000 | Token bucket refill rate |
| `capacity.max_concurrency` | 100 | Backpressure semaphore size |
| `quality.p99_latency_ms` | 100 | P99 latency SLA (enforcer checks) |
| `quality.error_rate_pct` | 1.0 | Max error rate % (enforcer checks) |
| `resilience.circuit_breaker.failure_threshold` | 5 | Failures to trip |
| `resilience.circuit_breaker.success_threshold` | 2 | Successes to reset |
| `resilience.circuit_breaker.timeout_secs` | 30 | Half-open probe delay |
| `resilience.on_failure` | Restart | Crash behavior |

---

## Five Lines of Defense

| Guard | Mechanism | When Activated |
|-------|-----------|----------------|
| **TokenBucket** | Rate limiting | QPS exceeds `capacity.max_qps` |
| **CircuitBreaker** | Failure isolation | Error > `failure_threshold` |
| **Backpressure** | Concurrency cap | In-flight > `max_concurrency` |
| **PanicIsolate** | Catch unwind per request | Service panics |
| **CrashLoopDetector** | Stop after N restarts | > `max_restarts` in window |

---

## Telemetry

```bash
# Prometheus metrics (on port 9090 by default)
$ curl http://localhost:9090/metrics
harness_requests_total{service="hello"} 42
harness_request_duration_seconds{service="hello",quantile="0.5"} 0.003
harness_request_duration_seconds{service="hello",quantile="0.99"} 0.012

# JSON structured logs
{"timestamp":"...","level":"INFO","fields":{"service":"hello","route":"/api/hello"},"message":"service registered"}

# OTLP tracing
# Set HarnessConfig.otel_endpoint to send traces to Jaeger/Tempo/Datadog
```

---

## Benchmarks

All tests on single-threaded tokio runtime, ServiceBus direct dispatch:

| Scenario | Result | Throughput |
|----------|--------|------------|
| Rate-limit (QPS=10) | 10 accepted / 40 rejected | 123k req/s |
| Circuit breaker trip | 5 failures → trip | — |
| High throughput (QPS=10k) | 1000/1000 accepted | 87k req/s |
| Mixed workload | 50/50 success, 0% error | 78k req/s |

**Guard overhead: < 0.01ms per request** — the evaluator chain is lock-free
where possible (AtomicU64 counters, DashMap for guards) and the synchronous
pre_check path completes in nanoseconds for the happy case.

---

## Project Structure

```
src/
├── harness.rs          # Harness — top-level orchestrator
├── bus.rs              # ServiceBus — routing + dispatch
├── contract.rs         # ServiceContract — SLA types + builder
├── service.rs          # Service trait + Context
├── config.rs           # HarnessConfig
├── evaluator/
│   ├── mod.rs          # Evaluator — pre_check + post_check + contract storage
│   ├── metrics.rs      # MetricsCollector — per-service counters
│   ├── health.rs       # HealthChecker — background health loop
│   ├── enforcer.rs     # ContractEnforcer — violation detection
│   └── trace.rs        # TraceAnalyzer (stub, future)
├── guard/
│   ├── rate_limit.rs   # TokenBucket
│   ├── circuit_breaker.rs  # CircuitBreaker state machine
│   ├── backpressure.rs # BackpressureGuard (tokio Semaphore)
│   ├── panic_isolate.rs    # catch_unwind wrapper
│   ├── crash_loop.rs   # CrashLoopDetector
│   └── graceful_shutdown.rs
└── telemetry/
    ├── logging.rs      # tracing-subscriber JSON
    ├── tracing.rs      # OTLP export
    └── metrics.rs      # Prometheus exporter

tests/
├── contract_tests.rs   # 3 tests — contract defaults + builder
├── guard_tests.rs      # 5 tests — token bucket + circuit breaker + crash loop
├── evaluator_tests.rs  # 10 tests — enforcer + health + pre_check + bus integration
└── stress_tests.rs     # 4 tests — concurrent rate limit + circuit breaker + throughput

examples/
└── basic.rs            # Hello World — 3 lines to running harness
```

---

## Design Principles

### 1. Zero-Invasion Cross-Cutting
Business code implements `Service::handle()` — nothing else. Logging, tracing,
metrics, rate limiting, circuit breaking, health checks, and contract enforcement
are all handled by the Harness outside your code.

### 2. Safe Defaults, Explicit Overrides
`ServiceContract::new("name")` provides conservative defaults (1000 QPS, 100ms p99).
Use the builder pattern to tighten or loosen per service.

### 3. Evaluator Owns the Feedback Loop
Inspired by the Anthropic architecture: the Evaluator is a separate component
that continuously assesses Generator (Service) behavior through metrics,
contract checks, and health probes — not inline validation.

### 4. Single Binary, No Boilerplate
No YAML config required. No service discovery. No sidecar. One `Harness::new()` call
with the services you register, running in one tokio runtime.

### 5. Failure Isolation Per Request
Panic in one request handler never brings down the server. Circuit breaker
opens per service. Rate limiter isolates noisy neighbors.

---

## Roadmap

| Phase | Feature | Status |
|-------|---------|--------|
| ✅ Phase 1 | ServiceContract + Service trait | Done |
| ✅ Phase 2 | Five lines of defense | Done |
| ✅ Phase 3 | Telemetry (logs/traces/metrics) | Done |
| ✅ Phase 4 | Evaluator guard chain | Done |
| ✅ Phase 5 | ServiceBus + Harness | Done |
| ✅ Phase 6 | Hello World example | Done |
| ✅ Phase 7 | HealthChecker + ContractEnforcer | Done |
| ⬜ Phase 8 | Proc-macro DSL (`#[service]`) | Planned |
| ⬜ Phase 9 | Config file support (YAML/TOML) | Planned |
| ⬜ Phase 10 | gRPC support | Planned |

---

## License

MIT
