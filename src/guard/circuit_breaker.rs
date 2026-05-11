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
