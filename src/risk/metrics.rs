#![forbid(unsafe_code)]

use crate::metrics::Metrics;
use std::sync::Arc;

#[derive(Clone)]
pub struct RiskMetrics {
    pub metrics: Arc<Metrics>,
}

impl RiskMetrics {
    pub fn new(metrics: Arc<Metrics>) -> Self { Self { metrics } }

    pub fn set_pnl(&self, usd: f64) {
        self.metrics.pnl_realized_usd.set(usd);
    }

    pub fn trip_circuit_breaker(&self) {
        self.metrics.circuit_breaker_trips_total.inc();
    }
}


