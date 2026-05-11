use crate::config::HarnessConfig;
use crate::contract::ServiceContract;
use crate::service::Service;

pub struct Harness;

impl Harness {
    pub fn new(_config: HarnessConfig) -> Self {
        Self
    }

    pub fn register(self, _service: impl Service + 'static, _contract: ServiceContract) -> Self {
        self
    }

    pub async fn serve(self, _addr: &str) {
        tracing::info!("harness placeholder");
    }
}
