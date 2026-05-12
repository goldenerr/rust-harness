use harness::contract::*;

#[test]
fn test_default_contract() {
    let c = ServiceContract::new("test-svc");
    assert_eq!(c.name, "test-svc");
    assert_eq!(c.capacity.max_qps, 1000);
    assert_eq!(c.quality.p99_latency_ms, 100);
    assert_eq!(c.quality.request_timeout_ms, 30_000);
    assert_eq!(c.resilience.on_failure, FailureAction::Restart);
}

#[test]
fn test_contract_builder() {
    let c = ServiceContract::new("order")
        .qps(5000)
        .p99(50)
        .request_timeout_ms(250)
        .on_failure(FailureAction::Degrade);
    assert_eq!(c.capacity.max_qps, 5000);
    assert_eq!(c.quality.p99_latency_ms, 50);
    assert_eq!(c.quality.request_timeout_ms, 250);
    assert_eq!(c.resilience.on_failure, FailureAction::Degrade);
}

#[test]
fn test_circuit_config_default() {
    let cc = CircuitConfig::default();
    assert!(cc.failure_threshold > 0);
    assert!(cc.success_threshold > 0);
    assert!(cc.timeout_secs > 0);
}
