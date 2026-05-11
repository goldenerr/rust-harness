pub mod config;
pub mod contract;
pub mod service;
pub mod bus;
pub mod evaluator;
pub mod guard;
pub mod telemetry;
mod harness;

pub use harness::Harness;
pub use config::HarnessConfig;
pub use contract::{
    ServiceContract, CapacityContract, QualityContract, HealthContract,
    ResilienceContract, CircuitConfig, RateLimitConfig, FailureAction,
};
pub use service::{HealthStatus, HarnessError, Response, ServiceContext};
// Service is a trait — re-exported for use in trait bounds via harness::Service
