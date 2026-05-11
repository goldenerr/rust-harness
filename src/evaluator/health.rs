use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::RwLock;
use tokio::time;
use crate::service::{Service, HealthStatus};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HealthState { Healthy, Degraded, Unhealthy }

pub struct HealthChecker {
    services: Arc<RwLock<HashMap<String, Arc<dyn Service>>>>,
    interval: Duration,
    states: Arc<RwLock<HashMap<String, HealthState>>>,
}

impl HealthChecker {
    pub fn new(interval: Duration) -> Self {
        Self {
            services: Arc::new(RwLock::new(HashMap::new())),
            interval,
            states: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub fn registry(&self) -> Arc<RwLock<HashMap<String, Arc<dyn Service>>>> {
        self.services.clone()
    }

    /// Returns current health states for all services (for testing / inspection).
    pub fn states(&self) -> &Arc<RwLock<HashMap<String, HealthState>>> {
        &self.states
    }

    pub async fn run(self: Arc<Self>) {
        let mut tick = time::interval(self.interval);
        loop {
            tick.tick().await;
            let services = self.services.read().await;
            let mut states = self.states.write().await;
            for (name, svc) in services.iter() {
                let status = svc.health().await;
                let new_state = match status {
                    HealthStatus::Healthy => HealthState::Healthy,
                    HealthStatus::Degraded { ref reason } => {
                        tracing::warn!(service = name, reason, "service degraded");
                        HealthState::Degraded
                    }
                    HealthStatus::Unhealthy { ref reason } => {
                        tracing::error!(service = name, reason, "service unhealthy");
                        HealthState::Unhealthy
                    }
                };
                if let Some(old) = states.get(name) {
                    if *old != new_state {
                        tracing::info!(
                            service = name,
                            from = ?old,
                            to = ?new_state,
                            "health state transition"
                        );
                    }
                }
                states.insert(name.clone(), new_state);
            }
        }
    }
}
