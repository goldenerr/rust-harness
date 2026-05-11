use std::panic::{self, AssertUnwindSafe};
use std::future::Future;

pub async fn catch_panic<F, T>(future: F) -> Result<T, String>
where
    F: Future<Output = T>,
{
    let result = panic::catch_unwind(AssertUnwindSafe(|| {
        let rt = tokio::runtime::Handle::current();
        rt.block_on(future)
    }));
    result.map_err(|e| {
        if let Some(s) = e.downcast_ref::<&str>() {
            s.to_string()
        } else if let Some(s) = e.downcast_ref::<String>() {
            s.clone()
        } else {
            "unknown panic".to_string()
        }
    })
}
