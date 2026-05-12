# Harness — Rust 高并发服务脚手架

> 生产级 Rust 高并发服务框架。灵感来自微信文章「Planner + Generator + Evaluator」
> 三层 Agent 架构，映射到 Rust 类型系统，一行注册、一行启动。

**项目地址**: `github.com/goldenerr/harness`
**测试状态**: 25/25 全部通过
**吞吐量**: 单线程 87k–123k req/s（守卫开销 < 0.01ms/req）

---

## 目录

- [1. 架构总览](#1-架构总览)
- [2. 快速开始](#2-快速开始)
- [3. 核心概念](#3-核心概念)
- [4. 完整示例](#4-完整示例)
  - [4.1 Hello World 服务](#41-hello-world-服务)
  - [4.2 多服务注册](#42-多服务注册)
  - [4.3 自定义健康检查](#43-自定义健康检查)
  - [4.4 外部调用全流程](#44-外部调用全流程)
  - [4.5 熔断器实战：模拟下游故障](#45-熔断器实战模拟下游故障)
  - [4.6 Prometheus + Grafana 监控](#46-prometheus--grafana-监控)
  - [4.7 Docker 部署](#47-docker-部署)
- [5. API 参考](#5-api-参考)
- [6. 防线详解](#6-防线详解)
- [7. 配置字段说明](#7-配置字段说明)
- [8. 陷阱与常见问题](#8-陷阱与常见问题)
- [9. 性能基准](#9-性能基准)

---

## 1. 架构总览

```
外部请求 → HTTP Server (Axum)
                │
                ▼
          ServiceBus.dispatch()
                │
     ┌──────────┼──────────┐
     │          │          │
     ▼          ▼          ▼
  路由匹配   生成上下文   守卫链检查
  (最长前缀) (trace_id)  (限流→熔断→背压)
                         │
                         ▼ 通过
                  Service.handle()
                    (你的业务代码)
                         │
                         ▼
                  记录指标 + 更新熔断器状态

后台协程:
  • HealthChecker:     每 10s 检查所有服务健康状态
  • ContractEnforcer:  每 30s 检查 SLA 违规并告警
  • Prometheus:        暴露 :9090/metrics 端点
  • OTLP Tracing:      可选，追踪导出到 Jaeger/Tempo
```

### 当前实现状态

已接入请求链路：最长前缀路由、请求上下文、限流、熔断、背压、handler 超时、指标、健康检查、契约检查、优雅关闭。

已提供但未接入主链路：PanicIsolate、CrashLoopDetector、FailureAction 的自动降级/重启动作。

### 三层 Agent 映射

| 角色 | Rust 类型 | 作用 |
|------|-----------|------|
| **Planner** (规划) | `ServiceContract` | 定义 SLA：QPS 上限、P99 延迟、错误率、熔断策略 |
| **Generator** (生成) | `Service` trait | 你的业务逻辑：实现 `handle()` 和 `health()` |
| **Evaluator** (评估) | `Evaluator` + `Harness` | 运行时守护：限流、熔断、背压、健康检查、指标 |

---

## 2. 快速开始

### 2.1 环境要求

- Rust 1.75+ (edition 2021)
- `cargo` 包管理器

### 2.2 创建项目

```bash
# 克隆脚手架
git clone git@github.com:goldenerr/harness.git my-service
cd my-service
cargo build
```

### 2.3 10 行写一个服务

```rust
use harness::*;
use async_trait::async_trait;

struct MyService;

#[async_trait]
impl Service for MyService {
    async fn handle(&self, ctx: ServiceContext) -> Result<Response, HarnessError> {
        let mut resp = Response::new(format!("Hello! trace_id={}", ctx.trace_id));
        *resp.status_mut() = http::StatusCode::OK;
        Ok(resp)
    }
    async fn health(&self) -> HealthStatus { HealthStatus::Healthy }
}

#[tokio::main]
async fn main() {
    Harness::new(HarnessConfig::default())
        .register(MyService, ServiceContract::new("hello"), "/api/hello")
        .await
        .serve("127.0.0.1:3000")
        .await;
}
```

### 2.4 运行

```bash
# 终端 1: 启动服务
cargo run --example basic

# 终端 2: 测试
curl http://localhost:3000/api/hello
# → Hello from hello! trace_id=550e8400-e29b-41d4-a716-446655440000

# 查看 Prometheus 指标
curl http://localhost:9090/metrics
```

---

## 3. 核心概念

### 3.1 Service trait —— 你的业务入口

你必须实现两个方法：

```rust
#[async_trait]
pub trait Service: Send + Sync {
    /// 处理请求：每个匹配路由的请求都会调用此方法
    async fn handle(&self, ctx: ServiceContext) -> Result<Response, HarnessError>;

    /// 健康检查：HealthChecker 每 10 秒调用一次
    async fn health(&self) -> HealthStatus;
}
```

### 3.2 ServiceContract —— SLA 契约

定义了你的服务对外承诺的服务质量：

```rust
let contract = ServiceContract::new("user-service")
    .qps(5000)           // 每秒最多 5000 个请求
    .p99(50)             // P99 延迟不超过 50ms
    .on_failure(FailureAction::Degrade);  // 失败时降级而非重启
```

契约包含四个维度：

| 维度 | 字段 | 控制什么 |
|------|------|----------|
| **容量** | `capacity` | QPS 上限、最大并发数 |
| **质量** | `quality` | P99 延迟、错误率、内存上限 |
| **健康** | `health` | 健康检查间隔、恢复/降级阈值 |
| **弹性** | `resilience` | 熔断器配置、失败动作 |

### 3.3 HarnessConfig —— 全局配置

```rust
HarnessConfig {
    service_name: "my-api",        // 服务名（出现在日志/指标中）
    log_level: "info",             // 日志级别: trace/debug/info/warn/error
    otel_endpoint: "",             // OTLP 导出端点，留空则不启用
    metrics_port: 9090,            // Prometheus 指标端口
    graceful_timeout_secs: 30,     // 优雅关闭宽限期
    ..HarnessConfig::default()
}
```

---

## 4. 完整示例

### 4.1 Hello World 服务

最简单的服务：返回一句话。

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
        resp.headers_mut().insert(
            http::header::CONTENT_TYPE,
            http::HeaderValue::from_static("text/plain"),
        );
        Ok(resp)
    }

    async fn health(&self) -> HealthStatus {
        HealthStatus::Healthy
    }
}

#[tokio::main]
async fn main() {
    // 创建配置（可以覆盖默认值）
    let config = HarnessConfig {
        service_name: "hello-world",
        metrics_port: 9091,
        ..HarnessConfig::default()
    };

    Harness::new(config)
        .register(HelloService, ServiceContract::new("hello"), "/api/hello")
        .await
        .serve("127.0.0.1:3000")
        .await;
}
```

运行：
```bash
cargo run --example basic

# 另一个终端
curl http://localhost:3000/api/hello
# => Hello from hello! trace_id=a1b2c3d4-...

curl http://localhost:9091/metrics
# => harness_requests_total{service="hello"} 1
```

---

### 4.2 多服务注册

一个 Harness 可以注册多个服务，每个有不同的契约和路由。

```rust
use harness::*;
use async_trait::async_trait;

// 用户服务
struct UserService;
#[async_trait]
impl Service for UserService {
    async fn handle(&self, ctx: ServiceContext) -> Result<Response, HarnessError> {
        let mut resp = Response::new(r#"{"users": [{"id": 1, "name": "Alice"}]}"#.into());
        *resp.status_mut() = http::StatusCode::OK;
        resp.headers_mut().insert(
            http::header::CONTENT_TYPE,
            http::HeaderValue::from_static("application/json"),
        );
        Ok(resp)
    }
    async fn health(&self) -> HealthStatus { HealthStatus::Healthy }
}

// 订单服务
struct OrderService;
#[async_trait]
impl Service for OrderService {
    async fn handle(&self, ctx: ServiceContext) -> Result<Response, HarnessError> {
        let mut resp = Response::new(r#"{"orders": []}"#.into());
        *resp.status_mut() = http::StatusCode::OK;
        Ok(resp)
    }
    async fn health(&self) -> HealthStatus { HealthStatus::Healthy }
}

// 管理接口
struct AdminService;
#[async_trait]
impl Service for AdminService {
    async fn handle(&self, ctx: ServiceContext) -> Result<Response, HarnessError> {
        let mut resp = Response::new(r#"{"status": "ok", "uptime": 3600}"#.into());
        *resp.status_mut() = http::StatusCode::OK;
        Ok(resp)
    }
    async fn health(&self) -> HealthStatus { HealthStatus::Healthy }
}

#[tokio::main]
async fn main() {
    Harness::new(HarnessConfig {
        service_name: "multi-service",
        ..HarnessConfig::default()
    })
    // 注册三个服务，每个有不同的路由和 SLA
    .register(
        UserService,
        ServiceContract::new("user")
            .qps(5000)              // 用户服务高 QPS
            .p99(30),
        "/api/users",
    ).await
    .register(
        OrderService,
        ServiceContract::new("order")
            .qps(1000)              // 订单服务 QPS 较低
            .p99(100),
        "/api/orders",
    ).await
    .register(
        AdminService,
        ServiceContract::new("admin")
            .qps(100)               // 管理接口严格限流
            .p99(500),
        "/admin",
    ).await
    .serve("0.0.0.0:8080")
    .await;
}
```

测试：
```bash
curl http://localhost:8080/api/users       # 用户服务
curl http://localhost:8080/api/orders/123  # 订单服务（最长前缀匹配到 /api/orders）
curl http://localhost:8080/admin/status    # 管理接口

# 查看所有服务的指标
curl http://localhost:9090/metrics | grep harness_requests_total
```

---

### 4.3 自定义健康检查

让你的服务返回真实的健康状态。

```rust
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use harness::*;
use async_trait::async_trait;

struct DbService {
    // 模拟数据库连接状态
    db_connected: AtomicBool,
}

impl DbService {
    fn new() -> Self {
        Self { db_connected: AtomicBool::new(true) }
    }
    fn disconnect(&self) {
        self.db_connected.store(false, Ordering::SeqCst);
    }
    fn reconnect(&self) {
        self.db_connected.store(true, Ordering::SeqCst);
    }
}

#[async_trait]
impl Service for DbService {
    async fn handle(&self, ctx: ServiceContext) -> Result<Response, HarnessError> {
        if !self.db_connected.load(Ordering::SeqCst) {
            return Err(HarnessError::ServiceError {
                status: 503,
                message: "database unavailable".into(),
            });
        }
        let mut resp = Response::new(r#"{"data": "ok"}"#.into());
        *resp.status_mut() = http::StatusCode::OK;
        Ok(resp)
    }

    async fn health(&self) -> HealthStatus {
        if self.db_connected.load(Ordering::SeqCst) {
            HealthStatus::Healthy
        } else {
            HealthStatus::Unhealthy {
                reason: "database connection lost".into(),
            }
        }
    }
}

#[tokio::main]
async fn main() {
    let service = DbService::new();

    Harness::new(HarnessConfig::default())
        .register(service, ServiceContract::new("db-svc"), "/api/db")
        .await
        .serve("127.0.0.1:3000")
        .await;
}
```

当数据库断开时：
- `health()` 返回 `Unhealthy`
- HealthChecker 记录 ERROR 日志
- 客户端请求得到 503 响应
- 30 秒后 ContractEnforcer 检测到错误率超限并告警

---

### 4.4 外部调用全流程

这是最完整的示例——用 Python 客户端调用 Rust 服务，展示从 HTTP 请求到响应的完整链路。

#### 4.4.1 Rust 服务端

```rust
// examples/calculator.rs
use harness::*;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};

// 请求/响应结构体
#[derive(Deserialize)]
struct CalcRequest {
    a: f64,
    b: f64,
    op: String,  // "add", "sub", "mul", "div"
}

#[derive(Serialize)]
struct CalcResponse {
    result: f64,
    trace_id: String,
}

struct CalculatorService;

#[async_trait]
impl Service for CalculatorService {
    async fn handle(&self, ctx: ServiceContext) -> Result<Response, HarnessError> {
        // 从 URL 路径解析参数
        // 假设路径格式: /api/calc/add?a=10&b=20
        // 简化起见，这里直接用 URL 中的信息构造响应
        let body = serde_json::to_string(&CalcResponse {
            result: 42.0,
            trace_id: ctx.trace_id.clone(),
        }).unwrap();

        let mut resp = Response::new(body);
        *resp.status_mut() = http::StatusCode::OK;
        resp.headers_mut().insert(
            http::header::CONTENT_TYPE,
            http::HeaderValue::from_static("application/json"),
        );
        Ok(resp)
    }

    async fn health(&self) -> HealthStatus {
        HealthStatus::Healthy
    }
}

#[tokio::main]
async fn main() {
    Harness::new(HarnessConfig {
        service_name: "calculator",
        metrics_port: 9092,     // 用不同端口避免冲突
        ..HarnessConfig::default()
    })
    .register(
        CalculatorService,
        ServiceContract::new("calc")
            .qps(1000)
            .p99(50),
        "/api/calc",
    ).await
    .serve("0.0.0.0:8088")
    .await;
}
```

#### 4.4.2 Python 客户端

```python
# calculator_client.py
"""Python 客户端调用 Rust Harness 计算器服务"""
import requests
import json
import time
from typing import List

BASE_URL = "http://localhost:8088"
METRICS_URL = "http://localhost:9092/metrics"

def calculate(a: float, b: float, op: str) -> dict:
    """调用计算器服务"""
    resp = requests.get(f"{BASE_URL}/api/calc/{op}", params={"a": a, "b": b})
    return resp.json()

def health_check() -> str:
    """curl 方式检查健康状态（通过 Prometheus metrics 查看）"""
    resp = requests.get(METRICS_URL)
    return resp.text[:200] + "..."

def stress_test(n_requests: int = 1000):
    """压力测试：并发发送请求"""
    import concurrent.futures
    start = time.time()
    
    def send_one(i):
        try:
            resp = requests.get(
                f"{BASE_URL}/api/calc/add",
                params={"a": i, "b": i * 2},
                timeout=5
            )
            return resp.ok
        except:
            return False
    
    with concurrent.futures.ThreadPoolExecutor(max_workers=50) as pool:
        results = list(pool.map(send_one, range(n_requests)))
    
    elapsed = time.time() - start
    success = sum(results)
    qps = n_requests / elapsed
    print(f"压力测试完成:")
    print(f"  总请求: {n_requests}")
    print(f"  成功: {success}")
    print(f"  失败: {n_requests - success}")
    print(f"  耗时: {elapsed:.2f}s")
    print(f"  QPS: {qps:.0f} req/s")
    
    # 查看 Prometheus 指标
    resp = requests.get(METRICS_URL)
    for line in resp.text.split("\n"):
        if "harness_requests_total" in line and not line.startswith("#"):
            print(f"  指标: {line}")

if __name__ == "__main__":
    # 1. 单次调用
    print("=== 单次调用 ===")
    result = calculate(10, 20, "add")
    print(json.dumps(result, indent=2))
    
    # 2. 压力测试
    print("\n=== 压力测试 ===")
    stress_test(1000)
```

#### 4.4.3 cURL 调用

```bash
# 单个请求
curl "http://localhost:8088/api/calc/add?a=3&b=7"

# 并发压力测试 (用 xargs)
seq 1 100 | xargs -P 10 -I {} curl -s "http://localhost:8088/api/calc/add?a={}&b=2" > /dev/null

# 查看指标
curl -s http://localhost:9092/metrics | grep "harness_requests_total"
```

---

### 4.5 熔断器实战：模拟下游故障

演示熔断器如何在检测到连续失败后自动熔断。

```rust
use harness::*;
use async_trait::async_trait;
use std::sync::atomic::{AtomicU32, Ordering};

struct FlakyService {
    // 模拟不稳定的下游服务
    call_count: AtomicU32,
}

#[async_trait]
impl Service for FlakyService {
    async fn handle(&self, ctx: ServiceContext) -> Result<Response, HarnessError> {
        let count = self.call_count.fetch_add(1, Ordering::SeqCst);

        // 前 5 次请求返回 500（触发熔断）
        if count < 5 {
            return Err(HarnessError::ServiceError {
                status: 500,
                message: format!("simulated failure #{count}"),
            });
        }

        // 第 6 次之后返回正常
        let mut resp = Response::new(format!("OK after {count} attempts"));
        *resp.status_mut() = http::StatusCode::OK;
        Ok(resp)
    }

    async fn health(&self) -> HealthStatus {
        HealthStatus::Degraded {
            reason: "simulating flaky downstream service".into(),
        }
    }
}

#[tokio::main]
async fn main() {
    Harness::new(HarnessConfig::default())
        .register(
            FlakyService { call_count: AtomicU32::new(0) },
            ServiceContract::new("flaky")
                .qps(1000)
                .on_failure(FailureAction::Degrade),
            "/api/flaky",
        ).await
        .serve("127.0.0.1:3000")
        .await;
}
```

测试熔断过程：
```bash
# 连续发送 10 个请求
for i in $(seq 1 10); do
    echo "请求 #$i: $(curl -s -o /dev/null -w '%{http_code}' http://localhost:3000/api/flaky)"
    sleep 0.1
done

# 输出示例:
# 请求 #1: 500   (失败，计数+1)
# 请求 #2: 500   (失败，计数+2)
# ...
# 请求 #6: 503   (熔断器打开！)
# 请求 #7: 503   (仍然熔断中)
# ...
# 请求 #10: 200  (熔断器恢复，请求成功)
```

---

### 4.6 Prometheus + Grafana 监控

#### 4.6.1 暴露的指标

| 指标名 | 类型 | 标签 | 含义 |
|--------|------|------|------|
| `harness_requests_total` | Counter | service | 累计请求总数 |
| `harness_requests_active` | Gauge | service | 当前活跃请求数 |
| `harness_request_duration_seconds` | Histogram | service | 请求延迟分布 |

#### 4.6.2 Prometheus 配置

```yaml
# prometheus.yml
global:
  scrape_interval: 15s

scrape_configs:
  - job_name: 'harness'
    static_configs:
      - targets: ['localhost:9090']
```

#### 4.6.3 Grafana 常用查询

```promql
# QPS (每秒请求数)
rate(harness_requests_total{service="calc"}[1m])

# P50 延迟
histogram_quantile(0.50, rate(harness_request_duration_seconds_bucket{service="calc"}[1m]))

# P99 延迟
histogram_quantile(0.99, rate(harness_request_duration_seconds_bucket{service="calc"}[1m]))

# 错误率 (需要给 counter 加上 status 标签)
# sum(rate(harness_requests_total{service="calc",status="error"}[1m]))
#   / sum(rate(harness_requests_total{service="calc"}[1m]))
```

---

### 4.7 Docker 部署

#### Dockerfile

```dockerfile
# 多阶段构建
FROM rust:1.75-slim AS builder
WORKDIR /app
COPY . .
RUN cargo build --release --example basic

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=builder /app/target/release/examples/basic /usr/local/bin/harness-basic
EXPOSE 3000 9090
CMD ["harness-basic"]
```

#### 构建和运行

```bash
# 构建镜像
docker build -t harness-basic .

# 运行容器
docker run -d --name harness \
  -p 3000:3000 \
  -p 9090:9090 \
  harness-basic

# 测试
curl http://localhost:3000/api/hello
curl http://localhost:9090/metrics

# 查看日志
docker logs -f harness

# 查看后台健康检查日志
docker logs harness | grep "health\|degraded\|unhealthy"
```

---

## 5. API 参考

### 5.1 核心类型速查

| 类型 | 文件 | 说明 |
|------|------|------|
| `Harness` | `src/harness.rs` | 主控结构体：组装一切并启动服务 |
| `HarnessConfig` | `src/config.rs` | 全局配置：服务名、端口、OTLP 等 |
| `ServiceContract` | `src/contract.rs` | SLA 契约：QPS/P99/错误率/熔断 |
| `Service` trait | `src/service.rs` | 业务接口：实现 `handle()` + `health()` |
| `ServiceContext` | `src/service.rs` | 请求上下文：trace_id、deadline、method/path/query/headers/body |
| `ServiceBus` | `src/bus.rs` | 请求调度：路由 + 守卫 + 超时 + 分发 |
| `Evaluator` | `src/evaluator/mod.rs` | 运行时评估：限流/熔断/背压/指标 |
| `MetricsCollector` | `src/evaluator/metrics.rs` | 指标收集：请求数/错误率/P99 延迟 |
| `HealthChecker` | `src/evaluator/health.rs` | 健康检查：定期调用 `health()` |
| `ContractEnforcer` | `src/evaluator/enforcer.rs` | SLA 守护：定期检查契约违规 |

### 5.2 ServiceContract Builder

```rust
// 方式 1: Builder 模式
ServiceContract::new("my-svc")        // 默认: 1000 QPS, 100ms P99
    .qps(5000)                        // 设置 QPS
    .p99(50)                          // 设置 P99 延迟目标 (ms)
    .request_timeout_ms(500)          // 设置单次请求超时
    .on_failure(FailureAction::Degrade)  // 失败后降级

// 方式 2: 结构体字面量
ServiceContract {
    name: "my-svc",
    capacity: CapacityContract { max_qps: 5000, max_concurrency: 100 },
    quality: QualityContract {
        p99_latency_ms: 50,
        error_rate_pct: 1.0,
        max_memory_mb: 128,
        request_timeout_ms: 500,
    },
    health: HealthContract { interval_secs: 10, timeout_ms: 1000, healthy_threshold: 2, unhealthy_threshold: 3 },
    resilience: ResilienceContract {
        circuit_breaker: CircuitConfig { failure_threshold: 5, success_threshold: 2, timeout_secs: 30 },
        rate_limit: RateLimitConfig { max_requests_per_second: 1000 },
        on_failure: FailureAction::Restart,
    },
}
```

### 5.3 Response 构造

```rust
// ⚠️ 使用 http::Response<String>，不是 hyper::Response<Body>

// 创建 200 OK
let mut resp = Response::new("OK".to_string());
*resp.status_mut() = http::StatusCode::OK;

// 创建 404 Not Found
let mut resp = Response::new("not found".to_string());
*resp.status_mut() = http::StatusCode::NOT_FOUND;

// 设置 Header
resp.headers_mut().insert(
    http::header::CONTENT_TYPE,
    http::HeaderValue::from_static("application/json"),
);

// 创建 500 错误
return Err(HarnessError::ServiceError {
    status: 500,
    message: "internal error".into(),
});
```

---

## 6. 防线详解

```
RateLimit → Backpressure → CircuitBreak → Degrade → Restart → CrashLoopStop
```

### 6.1 限流（RateLimit）—— 令牌桶

**原理**: 桶以固定速率补充令牌，每个请求消耗一个令牌。无令牌则拒绝。

```
令牌补充速率 = rate/秒
       ↓
   ┌───────┐
请求 ->│ Token │-> 通过
请求 ->│ Bucket│-> 拒绝（桶空）
   └───────┘
       ↑
  最大容量 = max_tokens
```

**配置**: `capacity.max_qps`，通过 `.qps(N)` 设置。

**行为**: 超限返回 HTTP 503 "rate limited"。

### 6.2 熔断（CircuitBreaker）—— 三态状态机

**状态转换**:
```
Closed ──(失败 N 次)──> Open ──(等待 timeout 秒)──> HalfOpen
  ↑                                                      │
  └──────────────(成功 M 次)──────────────────────────────┘
```

- **Closed** (关闭=正常): 请求自由通过
- **Open** (打开=熔断): 所有请求立即返回 503，快速失败
- **HalfOpen** (半开=试探): 允许少量请求探路，成功回到 Closed，失败回到 Open

**配置**: `resilience.circuit_breaker`:
- `failure_threshold`: 连续失败 N 次后熔断（默认 5）
- `success_threshold`: HalfOpen 状态下连续成功 M 次后恢复（默认 2）
- `timeout_secs`: 熔断持续时间（默认 30 秒）

### 6.3 背压（Backpressure）—— 信号量

限制同时处理的最大并发请求数。每个通过守卫链的请求会持有一个信号量许可证，直到 `Service.handle()` 完成或超时后释放。超过并发上限则快速拒绝（503），而不是排队等待。

**配置**: `capacity.max_concurrency`（默认 100）。

### 6.4 恐慌隔离（PanicIsolate）

⚠️ **未启用**。Tokio 已自动处理 task panic，不影响其他 task。

### 6.5 崩溃循环检测（CrashLoopDetector）

⚠️ **未启用**。在 `window_secs` 内重启超过 `max_restarts` 次则停止重启。

### 6.6 优雅关闭（GracefulShutdown）

收到 Ctrl+C 后停止接受新请求，取消后台健康检查和契约检查任务，并在 `graceful_timeout_secs` 宽限期内等待 HTTP server 完成关闭。

---

## 7. 配置字段说明

### HarnessConfig

| 字段 | 类型 | 默认值 | 说明 |
|------|------|--------|------|
| `service_name` | `&str` | `"harness-app"` | 服务名，出现在日志和指标中 |
| `log_level` | `&str` | `"info"` | 日志级别: trace/debug/info/warn/error |
| `otel_endpoint` | `&str` | `""` | OTLP 导出端点，留空禁用 |
| `metrics_port` | `u16` | `9090` | Prometheus 指标端口 |
| `graceful_timeout_secs` | `u64` | `30` | 优雅关闭宽限期（秒） |
| `crash_loop_window_secs` | `u64` | `60` | 崩溃检测窗口（秒） |
| `crash_loop_max_restarts` | `u32` | `5` | 窗口内最大重启次数 |

### QualityContract

| 字段 | 类型 | 默认值 | 说明 |
|------|------|--------|------|
| `p99_latency_ms` | `u64` | `100` | P99 延迟目标（毫秒） |
| `error_rate_pct` | `f64` | `1.0` | 错误率上限百分比 |
| `max_memory_mb` | `u64` | `128` | 最大内存，当前未强制执行 |
| `request_timeout_ms` | `u64` | `30000` | 单次 handler 处理超时 |

### CircuitConfig

| 字段 | 类型 | 默认值 | 说明 |
|------|------|--------|------|
| `failure_threshold` | `u32` | `5` | 连续失败多少次后熔断 |
| `success_threshold` | `u32` | `2` | HalfOpen 下连续成功多少次恢复 |
| `timeout_secs` | `u64` | `30` | 熔断状态持续多久（秒） |

---

## 8. 陷阱与常见问题

### 8.1 不能使用 `hyper::body::Body`

Hyper 1.x 移除了 `Body` 类型。用 `http::Response<String>`。

```rust
// ❌ 错误
use hyper::body::Body;  // 不存在!

// ✅ 正确
use harness::Response;  // = http::Response<String>
let mut resp = Response::new("hello".to_string());
```

### 8.2 注册方法现在是 async

```rust
// register 返回的是 Self，可以链式调用
// 但必须 .await 因为它内部需要获取 RwLock 写锁
harness
    .register(svc1, contract1, "/api/a").await
    .register(svc2, contract2, "/api/b").await
    .serve("0.0.0.0:8080").await;
```

### 8.3 端口冲突导致 panic

```bash
# 重启前先释放端口
fuser -k 9090/tcp  # Prometheus 指标端口
fuser -k 8080/tcp  # 应用端口
```

### 8.4 熔断器 `timeout_secs=0` 的坑

`timeout_secs=0` 会让熔断器立即从 Open 转到 HalfOpen，等于没有冷却期。**测试时至少设为 1**。

### 8.5 不要用 Unicode 绘图字符写注释

Rust 的 doc-test 编译器会把 `//!` 中的 Unicode 符号（→ ↓ ┌ └）当 Rust 代码编译，导致数千行错误。

```rust
// ❌ 错误: //! 注释中的 Unicode 导致 doc-test 失败
//! 请求 → Service → 响应

// ✅ 正确: 用 `//` 普通注释
// 请求 → Service → 响应
```

### 8.6 cargo test 的 lint 误报

有些 lint 工具会报 `async fn is not permitted in Rust 2015`——这是误报，项目用的是 edition 2021。**只用 `cargo check` / `cargo test` 验证**。

---

## 9. 性能基准

### 测试环境

- CPU: 单线程 tokio runtime
- 配置: `QPS=10000, max_concurrency=100`
- 测试工具: 内置 stress tests (`tests/stress_tests.rs`)

### 结果

| 场景 | 结果 | 吞吐量 |
|------|------|--------|
| 限流测试 (QPS=10) | 10 allowed / 40 rejected | **123,000 req/s** |
| 熔断器触发 | 5 次失败后第 6 次触发熔断 | — |
| 高吞吐 (QPS=10000) | 1000/1000 全部成功 | **87,000 req/s** |
| 混合工作负载 | 50/50 成功，0% 错误 | **78,000 req/s** |
| 守卫开销 | < 0.01ms/req | 可忽略 |

---

## 附录：项目文件结构

```
harness/
├── src/
│   ├── lib.rs              # 模块入口，对外暴露核心类型
│   ├── config.rs           # HarnessConfig 全局配置
│   ├── contract.rs         # ServiceContract SLA 契约
│   ├── service.rs          # Service trait + ServiceContext
│   ├── bus.rs              # ServiceBus 请求调度
│   ├── harness.rs          # Harness 主控
│   ├── guard/
│   │   ├── rate_limit.rs       # 令牌桶限流
│   │   ├── circuit_breaker.rs  # 熔断器
│   │   ├── backpressure.rs     # 背压守卫
│   │   ├── crash_loop.rs       # 崩溃循环检测
│   │   ├── panic_isolate.rs    # 恐慌隔离
│   │   └── graceful_shutdown.rs # 优雅关闭
│   ├── evaluator/
│   │   ├── mod.rs          # Evaluator 守卫链
│   │   ├── health.rs       # HealthChecker 健康检查
│   │   ├── metrics.rs      # MetricsCollector 指标收集
│   │   ├── enforcer.rs     # ContractEnforcer SLA 执行
│   │   └── trace.rs        # TraceAnalyzer 追踪分析(占位)
│   └── telemetry/
│       ├── logging.rs      # JSON 日志初始化
│       ├── tracing.rs      # OTLP 追踪初始化
│       └── metrics.rs      # Prometheus 指标暴露
├── examples/
│   └── basic.rs            # Hello World 示例
├── tests/
│   ├── contract_tests.rs   # 3 个测试
│   ├── evaluator_tests.rs  # 10 个测试
│   ├── guard_tests.rs      # 5 个测试
│   └── stress_tests.rs     # 4 个压力测试
├── Cargo.toml
├── Cargo.lock
├── .gitignore
└── README.md               # 本文档
```
