#![forbid(unsafe_code)]

use anyhow::Result;
use tokio::time::{sleep, Duration};

pub async fn with_backoff<F, Fut, T>(mut op: F) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T>>,
{
    let mut delay = 50u64;
    for _ in 0..3 {
        match op().await {
            Ok(v) => return Ok(v),
            Err(e) => {
                if delay > 500 {
                    return Err(e);
                }
                sleep(Duration::from_millis(delay)).await;
                delay *= 2;
            }
        }
    }
    op().await
}
