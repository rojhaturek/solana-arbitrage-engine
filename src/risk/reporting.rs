#![forbid(unsafe_code)]

use anyhow::Result;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PythFallbackReport {
    pub symbol: String,
    pub feed_id: String,
    pub price: f64,
    pub confidence: f64,
    pub publish_time: Option<i64>,
    pub staleness_seconds: Option<i64>,
    pub confidence_ratio: Option<f64>,
    pub valid: bool,
    pub is_stale: bool,
    pub confidence_ok: bool,
    pub reason: String,
    pub observed_at: DateTime<Utc>,
}

#[async_trait]
pub trait PriceFallbackReporter: Send + Sync {
    async fn report_pyth_fallback(&self, report: PythFallbackReport) -> Result<()>;
}
