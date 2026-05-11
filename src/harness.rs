use std::sync::Arc;
use std::net::SocketAddr;
use axum::{Router, routing::any, extract::Path};
use crate::config::HarnessConfig;
use crate::contract::ServiceContract;
use crate::service::Service;
use crate::bus::ServiceBus;
use crate::evaluator::Evaluator;
use crate::telemetry;

pub struct Harness {
    bus: ServiceBus,
}

impl Harness {
    pub fn new(config: HarnessConfig) -> Self {
        telemetry::logging::init_logging(config.service_name, config.log_level);
        telemetry::tracing::init_tracing(config.service_name, config.otel_endpoint);
        telemetry::metrics::init_metrics(config.metrics_port);

        let evaluator = Arc::new(Evaluator::new());
        let bus = ServiceBus::new(evaluator);
        Self { bus }
    }

    pub fn register(mut self, service: impl Service + 'static, contract: ServiceContract, route: &'static str) -> Self {
        self.bus.register(Arc::new(service), contract, route);
        self
    }

    pub async fn serve(self, addr: &str) {
        let bus = Arc::new(self.bus);

        let app = Router::new()
            .route("/{*path}", any({
                let bus = bus.clone();
                move |Path(path): Path<String>| {
                    let bus = bus.clone();
                    async move {
                        let resp = bus.dispatch(&format!("/{}", path)).await;
                        let (parts, body_str) = resp.into_parts();
                        axum::response::Response::from_parts(parts, axum::body::Body::from(body_str))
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
