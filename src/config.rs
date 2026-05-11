pub struct HarnessConfig {
    pub service_name: &'static str,
    pub log_level: &'static str,
    pub otel_endpoint: &'static str,
    pub metrics_port: u16,
    pub graceful_timeout_secs: u64,
    pub crash_loop_window_secs: u64,
    pub crash_loop_max_restarts: u32,
}

impl Default for HarnessConfig {
    fn default() -> Self {
        Self {
            service_name: "harness-app",
            log_level: "info",
            otel_endpoint: "",
            metrics_port: 9090,
            graceful_timeout_secs: 30,
            crash_loop_window_secs: 60,
            crash_loop_max_restarts: 5,
        }
    }
}
