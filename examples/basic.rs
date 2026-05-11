use harness::*;
use async_trait::async_trait;

struct HelloService;

#[async_trait]
impl Service for HelloService {
    async fn handle(&self, ctx: ServiceContext) -> Result<Response, HarnessError> {
        let body = format!("Hello from {}! trace_id={}", ctx.service_name, ctx.trace_id);
        let mut resp = Response::new(body);
        *resp.status_mut() = http::StatusCode::OK;
        resp.headers_mut().insert(
            http::header::CONTENT_TYPE,
            http::HeaderValue::from_static("text/plain"),
        );
        Ok(resp)
    }

    async fn health(&self) -> HealthStatus { HealthStatus::Healthy }
}

#[tokio::main]
async fn main() {
    let config = HarnessConfig {
        service_name: "hello-world",
        otel_endpoint: "",
        ..HarnessConfig::default()
    };

    Harness::new(config)
        .register(HelloService, ServiceContract::new("hello"), "/api/hello")
        .await
        .serve("127.0.0.1:3000")
        .await;
}
