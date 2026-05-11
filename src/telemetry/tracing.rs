use opentelemetry::trace::TracerProvider as _;
use opentelemetry_otlp::WithExportConfig;

pub fn init_tracing(service_name: &str, otel_endpoint: &str) -> Option<opentelemetry_sdk::trace::TracerProvider> {
    if otel_endpoint.is_empty() {
        tracing::info!("no OTLP endpoint configured, skipping tracing export");
        return None;
    }

    let exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_http()
        .with_endpoint(otel_endpoint)
        .build()
        .expect("failed to build OTLP exporter");

    let provider = opentelemetry_sdk::trace::TracerProvider::builder()
        .with_batch_exporter(exporter, opentelemetry_sdk::runtime::Tokio)
        .build();

    let _tracer = provider.tracer(service_name.to_string());
    let _ = opentelemetry::global::set_tracer_provider(provider.clone());

    tracing::info!(endpoint = otel_endpoint, "OTLP tracing initialized");
    Some(provider)
}
