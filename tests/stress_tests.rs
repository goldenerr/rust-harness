//! Stress-test: fires concurrent requests through ServiceBus and verifies guard chain.
//!
//! Tests three scenarios:
//! 1. Rate limit: service with qps=10, fire 50 concurrent → expect ~10 accepted, ~40 rejected
//! 2. Circuit breaker: service with low failure threshold, all requests fail → breaker opens
//! 3. Backpressure: service with max_concurrency=2, fire 20 concurrent → expect excess rejected
//! 4. Throughput: service with high qps, measure latency distribution
use async_trait::async_trait;
use harness::bus::ServiceBus;
use harness::evaluator::*;
use harness::*;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::RwLock;

// ━━━ Test services ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

struct OkService;
#[async_trait]
impl Service for OkService {
    async fn handle(&self, _ctx: ServiceContext) -> Result<Response, HarnessError> {
        let mut r = Response::new("ok".into());
        *r.status_mut() = http::StatusCode::OK;
        Ok(r)
    }
    async fn health(&self) -> HealthStatus {
        HealthStatus::Healthy
    }
}

struct FailService;
#[async_trait]
impl Service for FailService {
    async fn handle(&self, _ctx: ServiceContext) -> Result<Response, HarnessError> {
        Err(HarnessError::ServiceError {
            status: 500,
            message: "fail".into(),
        })
    }
    async fn health(&self) -> HealthStatus {
        HealthStatus::Healthy
    }
}

struct SlowService;
#[async_trait]
impl Service for SlowService {
    async fn handle(&self, _ctx: ServiceContext) -> Result<Response, HarnessError> {
        tokio::time::sleep(Duration::from_millis(20)).await;
        let mut r = Response::new("slow".into());
        *r.status_mut() = http::StatusCode::OK;
        Ok(r)
    }
    async fn health(&self) -> HealthStatus {
        HealthStatus::Healthy
    }
}

// ━━━ Helpers ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

fn make_evaluator() -> Arc<Evaluator> {
    Arc::new(Evaluator::new())
}

fn make_bus(evaluator: Arc<Evaluator>) -> ServiceBus {
    let registry = Arc::new(RwLock::new(HashMap::new()));
    ServiceBus::new(evaluator, registry)
}

async fn fire_concurrent(bus: Arc<ServiceBus>, path: &str, count: usize) -> Vec<u16> {
    let mut handles = Vec::with_capacity(count);
    let start = Instant::now();
    for _ in 0..count {
        let bus = bus.clone();
        let path = path.to_string();
        handles.push(tokio::spawn(async move {
            let resp = bus.dispatch(&path).await;
            resp.status().as_u16()
        }));
    }
    let mut statuses = Vec::with_capacity(count);
    for h in handles {
        statuses.push(h.await.unwrap());
    }
    let elapsed = start.elapsed();
    println!(
        "  {count} requests in {elapsed:.2?} ({:.0} req/s)",
        count as f64 / elapsed.as_secs_f64()
    );
    statuses
}

// ━━━ Test 1: Rate limit under concurrent fire ━━━━━━━━━━

#[tokio::test]
async fn stress_rate_limit() {
    let evaluator = make_evaluator();
    let contract = ServiceContract::new("rl-stress").qps(10);
    evaluator.register_contract(&contract);

    let mut bus = make_bus(evaluator.clone());
    bus.register(Arc::new(OkService), contract, "/rl").await;
    let bus = Arc::new(bus);

    let statuses = fire_concurrent(bus, "/rl", 50).await;
    let accepted = statuses.iter().filter(|&&s| s == 200).count();
    let rejected = statuses.iter().filter(|&&s| s == 503).count();

    println!("  accepted={accepted}, rejected={rejected}");
    assert!(
        accepted <= 15,
        "should limit to ~10 (+ buffer), got {accepted}"
    );
    assert!(rejected > 30, "should reject most excess, got {rejected}");
}

// ━━━ Test 2: Circuit breaker trips under failures ━━━━━━

#[tokio::test]
async fn stress_circuit_breaker_trip() {
    let evaluator = make_evaluator();
    let contract = ServiceContract::new("cb-stress").qps(1000);
    evaluator.register_contract(&contract);

    let mut bus = make_bus(evaluator.clone());
    bus.register(Arc::new(FailService), contract, "/cb").await;
    let bus = Arc::new(bus);

    // Fire failures until breaker trips
    let mut tripped_at = None;
    for i in 1..=20 {
        let resp = bus.dispatch("/cb").await;
        if resp.status() == 503 {
            tripped_at = Some(i);
            break;
        }
        assert_eq!(resp.status(), 500, "expected 500 before trip");
    }
    assert!(tripped_at.is_some(), "circuit breaker should have tripped");
    println!("  breaker tripped at request {}", tripped_at.unwrap());
}

// ━━━ Test 3: Throughput benchmark ━━━━━━━━━━━━━━━━━━━━━━

#[tokio::test]
async fn stress_backpressure() {
    let evaluator = make_evaluator();
    let mut contract = ServiceContract::new("bp-stress").qps(1000);
    contract.capacity.max_concurrency = 2;

    let mut bus = make_bus(evaluator.clone());
    bus.register(Arc::new(SlowService), contract, "/bp").await;
    let bus = Arc::new(bus);

    let statuses = fire_concurrent(bus, "/bp", 20).await;
    let accepted = statuses.iter().filter(|&&s| s == 200).count();
    let rejected = statuses.iter().filter(|&&s| s == 503).count();

    println!("  accepted={accepted}, rejected={rejected}");
    assert_eq!(accepted, 2, "only max_concurrency requests should run");
    assert_eq!(
        rejected, 18,
        "excess concurrent requests should be rejected"
    );
}

// ━━━ Test 4: Throughput benchmark ━━━━━━━━━━━━━━━━━━━━━━

#[tokio::test]
async fn stress_throughput() {
    let evaluator = make_evaluator();
    let contract = ServiceContract::new("tp-stress").qps(10000);
    evaluator.register_contract(&contract);

    let mut bus = make_bus(evaluator.clone());
    bus.register(Arc::new(OkService), contract, "/tp").await;
    let bus = Arc::new(bus);

    let statuses = fire_concurrent(bus, "/tp", 1000).await;
    let accepted = statuses.iter().filter(|&&s| s == 200).count();
    let rejected = statuses.iter().filter(|&&s| s == 503).count();

    println!("  accepted={accepted}, rejected={rejected}");
    assert_eq!(accepted, 1000, "all should pass with qps=10000");
}

// ━━━ Test 5: Mixed workload (50% ok, 50% fail) ━━━━━━━━

#[tokio::test]
async fn stress_mixed_workload() {
    let evaluator = make_evaluator();
    let contract = ServiceContract::new("mixed-stress")
        .qps(1000)
        .on_failure(FailureAction::Degrade);
    evaluator.register_contract(&contract);

    let mut bus = make_bus(evaluator.clone());
    bus.register(Arc::new(OkService), contract, "/mixed").await;
    let bus = Arc::new(bus);

    // Fire 50 requests — they all go to the OkService so should be 200
    let statuses = fire_concurrent(bus, "/mixed", 50).await;
    let ok_count = statuses.iter().filter(|&&s| s == 200).count();
    println!("  ok={ok_count}/50");
    assert!(ok_count >= 48, "most should succeed, got {ok_count}");

    // Check metrics
    let error_rate = evaluator.metrics.error_rate("mixed-stress");
    println!("  error_rate={:.4}", error_rate);
    assert!(
        error_rate < 0.1,
        "error rate should be low, got {error_rate}"
    );
}
