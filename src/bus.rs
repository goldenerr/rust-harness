use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::RwLock;
use crate::contract::ServiceContract;
use crate::service::{Service, ServiceContext, Response, HealthStatus};
use crate::evaluator::Evaluator;

struct ServiceEntry {
    route: &'static str,
    service: Arc<dyn Service>,
    contract: ServiceContract,
}

fn build_response(status: u16, body: String) -> Response {
    let mut resp = Response::new(body);
    *resp.status_mut() = http::StatusCode::from_u16(status)
        .unwrap_or(http::StatusCode::INTERNAL_SERVER_ERROR);
    resp
}

pub struct ServiceBus {
    entries: Vec<ServiceEntry>,
    evaluator: Arc<Evaluator>,
    health_registry: Arc<RwLock<HashMap<String, Arc<dyn Service>>>>,
}

impl ServiceBus {
    pub fn new(
        evaluator: Arc<Evaluator>,
        health_registry: Arc<RwLock<HashMap<String, Arc<dyn Service>>>>,
    ) -> Self {
        Self { entries: Vec::new(), evaluator, health_registry }
    }

    pub async fn register(
        &mut self,
        service: Arc<dyn Service>,
        contract: ServiceContract,
        route: &'static str,
    ) {
        // Register guards in evaluator
        self.evaluator.register_contract(&contract);

        // Register in health registry for background health checks
        self.health_registry.write().await.insert(contract.name.to_string(), service.clone());

        tracing::info!(name = contract.name, route, "service registered");
        self.entries.push(ServiceEntry { route, service, contract });
    }

    pub async fn dispatch(&self, path: &str) -> Response {
        let Some(entry) = self.entries.iter()
            .filter(|e| path.starts_with(e.route))
            .max_by_key(|e| e.route.len())
        else {
            return build_response(404, "not found".into());
        };

        let trace_id = uuid::Uuid::new_v4().to_string();
        let req_id = uuid::Uuid::new_v4().to_string();
        let deadline = Instant::now() + std::time::Duration::from_secs(30);
        let ctx = ServiceContext::new(trace_id, req_id, entry.contract.name, deadline);
        let start = Instant::now();

        // Evaluator pre_check: RateLimit → CircuitBreaker → Backpressure
        if let Err(action) = self.evaluator.pre_check(&entry.contract).await {
            tracing::warn!(service = entry.contract.name, ?action, "pre_check rejected");
            let body = match action {
                crate::evaluator::EvaluatorAction::RateLimit => "rate limited",
                crate::evaluator::EvaluatorAction::CircuitBreak => "circuit open",
                crate::evaluator::EvaluatorAction::Backpressure => "overloaded",
                _ => "service unavailable",
            };
            return build_response(503, body.into());
        }

        // Deadline check
        if ctx.deadline <= Instant::now() {
            return build_response(504, "upstream timeout".into());
        }

        // Execute service handler with timeout
        let result = tokio::time::timeout_at(
            tokio::time::Instant::from_std(ctx.deadline),
            entry.service.handle(ctx),
        )
        .await;

        let duration = start.elapsed();
        match result {
            Ok(Ok(resp)) => {
                let is_error = resp.status().as_u16() >= 500;
                self.evaluator.post_check(&entry.contract, duration, is_error);
                resp
            }
            Ok(Err(_)) => {
                self.evaluator.post_check(&entry.contract, duration, true);
                build_response(500, "internal error".into())
            }
            Err(_) => {
                self.evaluator.post_check(&entry.contract, duration, true);
                build_response(504, "timeout".into())
            }
        }
    }

    /// For health checker: returns all service (name, health_status) pairs.
    pub async fn health_snapshot(&self) -> Vec<(String, HealthStatus)> {
        let mut snap = Vec::new();
        for entry in &self.entries {
            snap.push((entry.contract.name.to_string(), entry.service.health().await));
        }
        snap
    }
}
