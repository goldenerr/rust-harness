use async_trait::async_trait;
use std::time::Instant;
use crate::contract::ServiceContract;

pub type Response = http::Response<String>;

#[derive(Debug, Clone)]
pub enum HealthStatus {
    Healthy,
    Degraded { reason: String },
    Unhealthy { reason: String },
}

#[derive(Debug)]
pub enum HarnessError {
    ServiceError { status: u16, message: String },
    Timeout,
    ServicePanic { service: &'static str, message: String },
}

pub struct ServiceContext {
    pub trace_id: String,
    pub req_id: String,
    pub service_name: &'static str,
    pub deadline: Instant,
}

impl ServiceContext {
    pub fn new(trace_id: String, req_id: String, service_name: &'static str, deadline: Instant) -> Self {
        Self { trace_id, req_id, service_name, deadline }
    }
}

#[async_trait]
pub trait Service: Send + Sync {
    fn contract() -> ServiceContract where Self: Sized;
    fn route() -> &'static str;
    async fn handle(&self, ctx: ServiceContext) -> Result<Response, HarnessError>;
    async fn health(&self) -> HealthStatus;
}
