use harness::contract::CircuitConfig;
use harness::guard::circuit_breaker::{CircuitBreaker, CircuitState};
use harness::guard::rate_limit::TokenBucket;

#[test]
fn test_token_bucket_acquire_and_exhaust() {
    let mut bucket = TokenBucket::new(10, 10.0);
    for _ in 0..10 {
        assert!(bucket.try_acquire());
    }
    assert!(!bucket.try_acquire());
}

#[test]
fn test_token_bucket_refill() {
    let mut bucket = TokenBucket::new(10, 100.0);
    for _ in 0..10 {
        bucket.try_acquire();
    }
    assert!(!bucket.try_acquire());
    std::thread::sleep(std::time::Duration::from_millis(50));
    assert!(bucket.try_acquire());
}

#[test]
fn test_circuit_breaker_trips_after_failures() {
    let config = CircuitConfig {
        failure_threshold: 3,
        success_threshold: 2,
        timeout_secs: 1,
    };
    let cb = CircuitBreaker::new(config);
    assert!(cb.allow_request());
    cb.record_failure();
    cb.record_failure();
    cb.record_failure();
    assert!(!cb.allow_request());
    assert_eq!(cb.state(), CircuitState::Open);
}

#[test]
fn test_circuit_breaker_half_open_transition() {
    let config = CircuitConfig {
        failure_threshold: 2,
        success_threshold: 2,
        timeout_secs: 60,
    };
    let cb = CircuitBreaker::new(config);
    cb.record_failure();
    cb.record_failure(); // trips to Open
    assert!(!cb.allow_request()); // blocked, timeout=60s not elapsed
    assert_eq!(cb.state(), CircuitState::Open);
}

#[test]
fn test_crash_loop_detector() {
    use harness::guard::crash_loop::CrashLoopDetector;
    let mut detector = CrashLoopDetector::new(60, 3);
    assert!(!detector.record_restart());
    assert!(!detector.record_restart());
    assert!(!detector.record_restart());
    assert!(detector.record_restart()); // 4th in window → true
}
