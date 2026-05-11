pub use tracing_subscriber::{fmt, EnvFilter, layer::SubscriberExt};

pub fn init_logging(service_name: &str, log_level: &str) {
    let env_filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new(log_level));

    let subscriber = tracing_subscriber::registry()
        .with(env_filter)
        .with(fmt::Layer::new().json());

    tracing::subscriber::set_global_default(subscriber)
        .expect("failed to set global tracing subscriber");

    tracing::info!(service = service_name, "logging initialized");
}
