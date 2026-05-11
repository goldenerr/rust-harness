use std::sync::Arc;
use std::net::SocketAddr;
use std::time::Duration;
use axum::{Router, routing::any, extract::Path};
use crate::config::HarnessConfig;
use crate::contract::ServiceContract;
use crate::service::Service;
use crate::bus::ServiceBus;
use crate::evaluator::Evaluator;
use crate::evaluator::health::HealthChecker;
use crate::evaluator::enforcer::ContractEnforcer;
use crate::telemetry;

pub struct Harness {
    bus: ServiceBus,
    #[allow(dead_code)]
    evaluator: Arc<Evaluator>,
    health_checker: Arc<HealthChecker>,
}

impl Harness {
    pub fn new(config: HarnessConfig) -> Self {
        telemetry::logging::init_logging(config.service_name, config.log_level);
        telemetry::tracing::init_tracing(config.service_name, config.otel_endpoint);
        telemetry::metrics::init_metrics(config.metrics_port);

        let evaluator = Arc::new(Evaluator::new());
        let health_checker = Arc::new(HealthChecker::new(Duration::from_secs(10)));
        let health_registry = health_checker.registry();
        let bus = ServiceBus::new(evaluator.clone(), health_registry);

        Self { bus, evaluator, health_checker }
    }

    pub async fn register(
        mut self,
        service: impl Service + 'static,
        contract: ServiceContract,
        route: &'static str,
    ) -> Self {
        self.bus.register(Arc::new(service), contract, route).await;
        self
    }

    pub async fn serve(self, addr: &str) {
        let bus = Arc::new(self.bus);
        let health_checker = self.health_checker;
        let evaluator = self.evaluator;

        // Background: health check loop (10s)
        tokio::spawn(async move {
            health_checker.run().await;
        });

        // Background: contract enforcement loop (30s)
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_secs(30));
            loop {
                tick.tick().await;
                let contracts = evaluator.contracts_snapshot();
                for contract in &contracts {
                    let violations = ContractEnforcer::check(contract, &evaluator.metrics);
                    for v in &violations {
                        tracing::warn!(
                            service = contract.name,
                            violation = %v,
                            "contract violation"
                        );
                    }
                    if !violations.is_empty() {
                        tracing::error!(
                            service = contract.name,
                            count = violations.len(),
                            "{} contract violations detected",
                            violations.len()
                        );
                    }
                }
            }
        });

        // Axum router
        let app = Router::new()
            .route("/{*path}", any({
                let bus = bus.clone();
                move |Path(path): Path<String>| {
                    let bus = bus.clone();
                    async move {
                        let resp = bus.dispatch(&format!("/{}", path)).await;
                        let (parts, body_str) = resp.into_parts();
                        axum::response::Response::from_parts(
                            parts,
                            axum::body::Body::from(body_str),
                        )
                    }
                }
            }));

        let addr: SocketAddr = addr.parse().expect("invalid bind address");
        tracing::info!("harness starting on {}", addr);

        let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
        axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = tokio::signal::ctrl_c().await;
                tracing::info!("shutting down...");
            })
            .await
            .unwrap();
    }
}
