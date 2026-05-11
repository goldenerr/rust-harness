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
pub use service::{Service, Context, HealthStatus, HarnessError, Response};
