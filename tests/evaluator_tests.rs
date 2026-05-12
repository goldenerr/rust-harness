use harness::contract::*;
use harness::evaluator::enforcer::{ContractEnforcer, Violation};
use harness::evaluator::metrics::MetricsCollector;
use harness::evaluator::*;
use std::sync::Arc;
use std::time::Duration;

// ━━━ ContractEnforcer ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

#[test]
fn test_enforcer_error_rate_violation() {
    let metrics = MetricsCollector::new();
    // Record 10 errors out of 20 requests → 50% error rate
    for _ in 0..20 {
        metrics.record("svc", Duration::from_millis(10), true);
    }
    let contract = ServiceContract::new("svc"); // error_rate_pct = 1.0
    let violations = ContractEnforcer::check(&contract, &metrics);
    assert!(!violations.is_empty(), "should detect error rate violation");
    assert!(violations
        .iter()
        .any(|v| matches!(v, Violation::ErrorRate { .. })));
}

#[test]
fn test_enforcer_no_violation_when_healthy() {
    let metrics = MetricsCollector::new();
    for _ in 0..100 {
        metrics.record("svc", Duration::from_millis(5), false);
    }
    let contract = ServiceContract::new("svc");
    let violations = ContractEnforcer::check(&contract, &metrics);
    assert!(violations.is_empty(), "no violations expected");
}

#[test]
fn test_enforcer_p99_latency_violation() {
    let metrics = MetricsCollector::new();
    // Record high latency requests
    for _ in 0..200 {
        metrics.record("svc", Duration::from_millis(200), false);
    }
    let contract = ServiceContract::new("svc"); // p99_latency_ms = 100
    let violations = ContractEnforcer::check(&contract, &metrics);
    // max_latency ≈ 200ms, p99 ≈ 180ms > 100ms limit
    assert!(
        violations
            .iter()
            .any(|v| matches!(v, Violation::P99Latency { .. })),
        "should detect p99 violation: {:?}",
        violations
    );
}

// ━━━ Evaluator pre_check guards ━━━━━━━━━━━━━━━━━━━━━━━━

#[tokio::test]
async fn test_pre_check_rate_limits() {
    let evaluator = Evaluator::new();
    let contract = ServiceContract::new("rl-test").qps(5); // only 5 req/sec

    evaluator.register_contract(&contract);

    // First 5 should pass
    for _ in 0..5 {
        assert!(evaluator.pre_check(&contract).await.is_ok());
    }
    // 6th should be rate limited
    let result = evaluator.pre_check(&contract).await;
    assert_eq!(result, Err(EvaluatorAction::RateLimit));
}

#[tokio::test]
async fn test_pre_check_circuit_breaker_trips() {
    let evaluator = Evaluator::new();
    let contract = ServiceContract::new("cb-test");
    evaluator.register_contract(&contract);

    // Record failures to trip the breaker
    let cb_config = &contract.resilience.circuit_breaker;
    for _ in 0..cb_config.failure_threshold {
        evaluator.post_check(&contract, Duration::from_millis(10), true);
    }

    // Should be blocked now
    let result = evaluator.pre_check(&contract).await;
    assert_eq!(result, Err(EvaluatorAction::CircuitBreak));
}

// ━━━ HealthChecker ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

#[tokio::test]
async fn test_health_checker_tracks_state() {
    use async_trait::async_trait;
    use harness::evaluator::health::HealthChecker;
    use harness::service::{HarnessError, HealthStatus, Response, Service, ServiceContext};

    struct AlwaysHealthy;
    #[async_trait]
    impl Service for AlwaysHealthy {
        async fn handle(&self, _ctx: ServiceContext) -> Result<Response, HarnessError> {
            unimplemented!()
        }
        async fn health(&self) -> HealthStatus {
            HealthStatus::Healthy
        }
    }

    let hc = Arc::new(HealthChecker::new(Duration::from_millis(50)));
    let registry = hc.registry();
    registry
        .write()
        .await
        .insert("test-svc".into(), Arc::new(AlwaysHealthy));

    let hc_clone = hc.clone();
    let handle = tokio::spawn(async move { hc_clone.run().await });

    // Wait for at least one health check cycle
    tokio::time::sleep(Duration::from_millis(100)).await;

    let states = hc.states().read().await;
    assert_eq!(states.get("test-svc"), Some(&health::HealthState::Healthy));

    handle.abort();
}

// ━━━ MetricsCollector ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

#[test]
fn test_metrics_error_rate_zero_when_no_requests() {
    let m = MetricsCollector::new();
    assert_eq!(m.error_rate("nonexistent"), 0.0);
}

#[test]
fn test_metrics_total_requests() {
    let m = MetricsCollector::new();
    m.record("svc", Duration::from_millis(5), false);
    m.record("svc", Duration::from_millis(10), false);
    assert_eq!(m.total_requests("svc"), 2);
}

#[test]
fn test_metrics_p99_latency() {
    let m = MetricsCollector::new();
    m.record("svc", Duration::from_millis(150), false);
    m.record("svc", Duration::from_millis(50), false);
    let p99 = m.p99_latency("svc");
    assert!(p99.is_some());
    // max is ~150ms, p99 ≈ 135ms
    assert!(p99.unwrap() > 100_000_000); // > 100ms in ns
}

// ━━━ ServiceBus integration ━━━━━━━━━━━━━━━━━━━━━━━━━━━━

#[tokio::test]
async fn test_bus_rate_limit_rejects() {
    use harness::bus::ServiceBus;
    use std::collections::HashMap;
    use tokio::sync::RwLock;

    let evaluator = Arc::new(Evaluator::new());
    let registry = Arc::new(RwLock::new(HashMap::new()));
    let mut bus = ServiceBus::new(evaluator, registry);

    let contract = ServiceContract::new("rl-bus").qps(2);
    // Register a dummy service
    struct DummySvc;
    #[async_trait::async_trait]
    impl harness::service::Service for DummySvc {
        async fn handle(
            &self,
            _ctx: harness::service::ServiceContext,
        ) -> Result<harness::service::Response, harness::service::HarnessError> {
            let mut r = harness::service::Response::new("ok".into());
            *r.status_mut() = http::StatusCode::OK;
            Ok(r)
        }
        async fn health(&self) -> harness::service::HealthStatus {
            harness::service::HealthStatus::Healthy
        }
    }

    bus.register(Arc::new(DummySvc), contract, "/rl").await;

    // First 2 should succeed
    let r1 = bus.dispatch("/rl").await;
    assert_eq!(r1.status(), 200);
    let r2 = bus.dispatch("/rl").await;
    assert_eq!(r2.status(), 200);

    // 3rd should be rate limited
    let r3 = bus.dispatch("/rl").await;
    assert_eq!(r3.status(), 503);
}

#[tokio::test]
async fn test_bus_uses_contract_request_timeout() {
    use harness::bus::ServiceBus;
    use std::collections::HashMap;
    use tokio::sync::RwLock;

    let evaluator = Arc::new(Evaluator::new());
    let registry = Arc::new(RwLock::new(HashMap::new()));
    let mut bus = ServiceBus::new(evaluator, registry);

    struct SlowSvc;
    #[async_trait::async_trait]
    impl harness::service::Service for SlowSvc {
        async fn handle(
            &self,
            _ctx: harness::service::ServiceContext,
        ) -> Result<harness::service::Response, harness::service::HarnessError> {
            tokio::time::sleep(Duration::from_millis(50)).await;
            Ok(harness::service::Response::new("late".into()))
        }

        async fn health(&self) -> harness::service::HealthStatus {
            harness::service::HealthStatus::Healthy
        }
    }

    let contract = ServiceContract::new("timeout-bus")
        .qps(100)
        .request_timeout_ms(5);
    bus.register(Arc::new(SlowSvc), contract, "/timeout").await;

    let resp = bus.dispatch("/timeout").await;
    assert_eq!(resp.status(), 504);
}

#[tokio::test]
async fn test_bus_passes_http_request_context() {
    use harness::bus::ServiceBus;
    use std::collections::HashMap;
    use tokio::sync::RwLock;

    let evaluator = Arc::new(Evaluator::new());
    let registry = Arc::new(RwLock::new(HashMap::new()));
    let mut bus = ServiceBus::new(evaluator, registry);

    struct EchoRequestSvc;
    #[async_trait::async_trait]
    impl harness::service::Service for EchoRequestSvc {
        async fn handle(
            &self,
            ctx: harness::service::ServiceContext,
        ) -> Result<harness::service::Response, harness::service::HarnessError> {
            assert_eq!(ctx.method, http::Method::POST);
            assert_eq!(ctx.path, "/echo");
            assert_eq!(ctx.query.as_deref(), Some("name=codex"));
            assert_eq!(ctx.headers.get("x-test").unwrap(), "yes");
            assert_eq!(ctx.body, b"hello".to_vec());
            Ok(harness::service::Response::new("ok".into()))
        }

        async fn health(&self) -> harness::service::HealthStatus {
            harness::service::HealthStatus::Healthy
        }
    }

    bus.register(
        Arc::new(EchoRequestSvc),
        ServiceContract::new("echo").qps(100),
        "/echo",
    )
    .await;

    let mut headers = http::HeaderMap::new();
    headers.insert("x-test", http::HeaderValue::from_static("yes"));
    let resp = bus
        .dispatch_http(
            http::Method::POST,
            "/echo".to_string(),
            Some("name=codex".to_string()),
            headers,
            b"hello".to_vec(),
        )
        .await;
    assert_eq!(resp.status(), 200);
}
