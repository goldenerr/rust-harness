use std::sync::Arc;
use tokio::sync::Semaphore;

pub struct BackpressureGuard {
    semaphore: Arc<Semaphore>,
    timeout: std::time::Duration,
}

pub struct BackpressurePermit<'a> {
    _permit: tokio::sync::SemaphorePermit<'a>,
}

#[derive(Debug)]
pub enum BackpressureError {
    Timeout,
    Closed,
}

impl BackpressureGuard {
    pub fn new(max_concurrency: u32, acquire_timeout_ms: u64) -> Self {
        Self {
            semaphore: Arc::new(Semaphore::new(max_concurrency as usize)),
            timeout: std::time::Duration::from_millis(acquire_timeout_ms),
        }
    }

    pub async fn acquire(&self) -> Result<BackpressurePermit<'_>, BackpressureError> {
        match tokio::time::timeout(self.timeout, self.semaphore.acquire()).await {
            Ok(Ok(permit)) => Ok(BackpressurePermit { _permit: permit }),
            Ok(Err(_)) => Err(BackpressureError::Closed),
            Err(_) => Err(BackpressureError::Timeout),
        }
    }

    pub fn available(&self) -> usize {
        self.semaphore.available_permits()
    }
}
