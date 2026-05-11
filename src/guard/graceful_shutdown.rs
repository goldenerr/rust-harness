use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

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
        let _ = tokio::signal::ctrl_c().await;
        tracing::info!("received shutdown signal, draining...");
        self.draining.store(true, Ordering::SeqCst);
        tokio::time::sleep(self.graceful_timeout).await;
        tracing::info!("shutdown complete");
    }
}
