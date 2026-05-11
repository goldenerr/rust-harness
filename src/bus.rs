use std::sync::Arc;
use std::time::Instant;
use http::response::Builder as ResponseBuilder;
use crate::contract::ServiceContract;
use crate::service::{Service, ServiceContext, Response};
use crate::evaluator::Evaluator;
use crate::guard::panic_isolate;

struct ServiceEntry {
    route: &'static str,
    service: Arc<dyn Service>,
    contract: ServiceContract,
}

pub struct ServiceBus {
    entries: Vec<ServiceEntry>,
    evaluator: Arc<Evaluator>,
}

fn build_response(status: u16, body: String) -> Response {
    let mut resp = Response::new(body);
    *resp.status_mut() = http::StatusCode::from_u16(status).unwrap_or(http::StatusCode::INTERNAL_SERVER_ERROR);
    resp
}

impl ServiceBus {
    pub fn new(evaluator: Arc<Evaluator>) -> Self {
        Self { entries: Vec::new(), evaluator }
    }

    pub fn register(&mut self, service: Arc<dyn Service>, contract: ServiceContract, route: &'static str) {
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

        if let Err(action) = self.evaluator.pre_check(&entry.contract).await {
            tracing::warn!(service = entry.contract.name, ?action, "pre_check rejected");
            return build_response(503, "service unavailable".into());
        }

        if ctx.deadline <= Instant::now() {
            return build_response(504, "upstream timeout".into());
        }

        let result = tokio::time::timeout_at(
            tokio::time::Instant::from_std(ctx.deadline),
            entry.service.handle(ctx),
        ).await;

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
}
