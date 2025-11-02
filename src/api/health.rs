use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use serde::Serialize;
use serde_json::{to_value, Map as JsonMap, Value};
use tokio::sync::RwLock;
use tokio::time::timeout;
use tracing::warn;

use crate::dex::traits::DexConnector;
use crate::metrics::Metrics;
use crate::mev::risk_manager::RiskManager;
use crate::oracle::types::AsyncPriceOracle;

use solana_client::rpc_client::RpcClient;

const DEFAULT_CHECK_INTERVAL: Duration = Duration::from_secs(15);
const DEFAULT_CHECK_TIMEOUT: Duration = Duration::from_secs(3);
const DEFAULT_READY_GRACE: Duration = Duration::from_secs(20);
const DEFAULT_PRIMARY_MINT: &str = "So11111111111111111111111111111111111111112";

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum ComponentStatus {
    Healthy,
    Degraded,
    Unhealthy,
}

impl ComponentStatus {
    fn merge(self, other: ComponentStatus) -> ComponentStatus {
        use ComponentStatus::*;
        match (self, other) {
            (Unhealthy, _) | (_, Unhealthy) => Unhealthy,
            (Degraded, _) | (_, Degraded) => Degraded,
            _ => Healthy,
        }
    }

    pub fn as_i64(self) -> i64 {
        match self {
            ComponentStatus::Unhealthy => 0,
            ComponentStatus::Degraded => 1,
            ComponentStatus::Healthy => 2,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct ComponentHealth {
    pub status: ComponentStatus,
    pub last_checked: DateTime<Utc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub latency_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub details: Option<Value>,
}

#[derive(Debug, Clone, Serialize)]
pub struct HealthSnapshot {
    pub status: ComponentStatus,
    pub ready: bool,
    pub last_updated: DateTime<Utc>,
    pub components: BTreeMap<String, ComponentHealth>,
}

impl Default for HealthSnapshot {
    fn default() -> Self {
        Self {
            status: ComponentStatus::Degraded,
            ready: false,
            last_updated: Utc::now(),
            components: BTreeMap::new(),
        }
    }
}

pub struct HealthMonitor {
    metrics: Arc<Metrics>,
    rpc_client: Arc<RpcClient>,
    dex_connectors: Vec<Arc<dyn DexConnector>>,
    risk_manager: Arc<RiskManager>,
    price_oracle: Arc<dyn AsyncPriceOracle>,
    primary_oracle_mint: String,
    state: RwLock<HealthSnapshot>,
    check_interval: Duration,
    check_timeout: Duration,
    ready_grace: Duration,
    started_at: Instant,
}

impl HealthMonitor {
    #[allow(clippy::too_many_arguments)]
    pub async fn new(
        metrics: Arc<Metrics>,
        rpc_client: Arc<RpcClient>,
        dex_connectors: Vec<Arc<dyn DexConnector>>,
        risk_manager: Arc<RiskManager>,
        price_oracle: Arc<dyn AsyncPriceOracle>,
        primary_oracle_mint: Option<String>,
    ) -> Result<Self> {
        let monitor = Self {
            metrics,
            rpc_client,
            dex_connectors,
            risk_manager,
            price_oracle,
            primary_oracle_mint: primary_oracle_mint
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| DEFAULT_PRIMARY_MINT.to_string()),
            state: RwLock::new(HealthSnapshot::default()),
            check_interval: DEFAULT_CHECK_INTERVAL,
            check_timeout: DEFAULT_CHECK_TIMEOUT,
            ready_grace: DEFAULT_READY_GRACE,
            started_at: Instant::now(),
        };

        // Run an immediate refresh so callers get populated health data
        // instead of the default "degraded" snapshot during the first few
        // seconds of startup.
        monitor.refresh().await?;

        Ok(monitor)
    }

    pub async fn snapshot(&self) -> HealthSnapshot {
        self.state.read().await.clone()
    }

    pub fn uptime(&self) -> Duration {
        self.started_at.elapsed()
    }

    pub fn spawn(self: &Arc<Self>) {
        let monitor = Arc::clone(self);
        tokio::spawn(async move {
            monitor.run_loop().await;
        });
    }

    async fn run_loop(self: Arc<Self>) {
        if let Err(err) = self.refresh().await {
            warn!("Initial health check failed: {}", err);
        }

        let mut ticker = tokio::time::interval(self.check_interval);
        loop {
            ticker.tick().await;
            if let Err(err) = self.refresh().await {
                warn!("Health check iteration failed: {}", err);
            }
        }
    }

    async fn refresh(&self) -> Result<()> {
        let snapshot = self.compute_snapshot().await;
        {
            let mut guard = self.state.write().await;
            *guard = snapshot.clone();
        }
        self.metrics
            .record_health_status(snapshot.status.as_i64(), snapshot.ready);
        Ok(())
    }

    async fn compute_snapshot(&self) -> HealthSnapshot {
        let rpc = self.check_rpc().await;
        let risk = self.check_risk_manager().await;
        let oracle = self.check_oracle().await;

        let mut components = BTreeMap::new();
        components.insert("rpc".to_string(), rpc);
        components.insert("risk_manager".to_string(), risk);
        components.insert("oracle".to_string(), oracle);

        for connector in &self.dex_connectors {
            let (name, health) = self.check_dex(Arc::clone(connector)).await;
            components.insert(name, health);
        }

        let aggregate = components
            .values()
            .fold(ComponentStatus::Healthy, |acc, component| {
                acc.merge(component.status)
            });
        let ready = self.compute_readiness(&components, aggregate);

        HealthSnapshot {
            status: aggregate,
            ready,
            last_updated: Utc::now(),
            components,
        }
    }

    fn compute_readiness(
        &self,
        components: &BTreeMap<String, ComponentHealth>,
        aggregate: ComponentStatus,
    ) -> bool {
        if aggregate == ComponentStatus::Unhealthy {
            return false;
        }
        if self.started_at.elapsed() < self.ready_grace {
            return false;
        }
        let critical_ok = ["rpc", "risk_manager", "oracle"].iter().all(|&name| {
            components
                .get(name)
                .map(|c| c.status == ComponentStatus::Healthy)
                .unwrap_or(false)
        });
        if !critical_ok {
            return false;
        }
        components.iter().any(|(name, component)| {
            name.starts_with("dex:") && component.status == ComponentStatus::Healthy
        })
    }

    async fn check_rpc(&self) -> ComponentHealth {
        let started = Instant::now();
        let rpc_client = Arc::clone(&self.rpc_client);
        let result = timeout(self.check_timeout, async move {
            tokio::task::spawn_blocking(move || rpc_client.get_health()).await
        })
        .await;

        let mut status = ComponentStatus::Healthy;
        let mut error: Option<String> = None;
        let mut details = JsonMap::new();

        match result {
            Ok(join_result) => match join_result {
                Ok(client_result) => match client_result {
                    Ok(()) => {
                        details.insert("response".into(), Value::String("ok".into()));
                    }
                    Err(err) => {
                        error = Some(format!("RPC health error: {}", err));
                        status = ComponentStatus::Unhealthy;
                    }
                },
                Err(err) => {
                    error = Some(format!("RPC health join error: {}", err));
                    status = ComponentStatus::Unhealthy;
                }
            },
            Err(_) => {
                error = Some("RPC health check timed out".to_string());
                status = ComponentStatus::Unhealthy;
            }
        }

        let elapsed = started.elapsed();
        let latency_ms = elapsed.as_millis() as u64;
        self.metrics
            .record_component_latency("rpc", elapsed.as_secs_f64());
        if status == ComponentStatus::Unhealthy {
            self.metrics.record_error("health.rpc_unhealthy");
        }

        ComponentHealth {
            status,
            last_checked: Utc::now(),
            latency_ms: Some(latency_ms),
            error,
            details: map_to_value(details),
        }
    }

    async fn check_oracle(&self) -> ComponentHealth {
        let started = Instant::now();
        let oracle = Arc::clone(&self.price_oracle);
        let mint = self.primary_oracle_mint.clone();
        let result = timeout(self.check_timeout, async move {
            oracle.get_usd_price_async(&mint).await
        })
        .await;

        let mut status = ComponentStatus::Healthy;
        let mut error: Option<String> = None;
        let mut details = JsonMap::new();

        match result {
            Ok(price_result) => match price_result {
                Ok(price) => {
                    details.insert("price".into(), Value::from(price));
                    if !price.is_finite() || price <= 0.0 {
                        status = ComponentStatus::Degraded;
                        error = Some("Oracle returned invalid price".to_string());
                    }
                }
                Err(err) => {
                    error = Some(format!("Could not get Oracle price: {}", err));
                    status = ComponentStatus::Degraded;
                }
            },
            Err(_) => {
                error = Some("Oracle query timed out".to_string());
                status = ComponentStatus::Degraded;
            }
        }

        let elapsed = started.elapsed();
        self.metrics
            .record_component_latency("oracle", elapsed.as_secs_f64());
        if status != ComponentStatus::Healthy {
            self.metrics.record_error("health.oracle_degraded");
        }

        ComponentHealth {
            status,
            last_checked: Utc::now(),
            latency_ms: Some(elapsed.as_millis() as u64),
            error,
            details: map_to_value(details),
        }
    }

    async fn check_risk_manager(&self) -> ComponentHealth {
        let started = Instant::now();
        let risk = Arc::clone(&self.risk_manager);
        let result = timeout(
            self.check_timeout,
            async move { risk.get_risk_metrics().await },
        )
        .await;

        let mut status = ComponentStatus::Healthy;
        let mut error: Option<String> = None;
        let mut details = JsonMap::new();

        match result {
            Ok(metrics_result) => match metrics_result {
                Ok(metrics) => {
                    details.insert("daily_pnl_usd".into(), Value::from(metrics.daily_pnl_usd));
                    details.insert(
                        "consecutive_errors".into(),
                        Value::from(metrics.consecutive_errors as u64),
                    );
                    details.insert(
                        "circuit_breaker_active".into(),
                        Value::from(metrics.circuit_breaker_active),
                    );
                    details.insert(
                        "cooldown_active".into(),
                        Value::from(metrics.cooldown_active),
                    );
                    let recent_cutoff = Utc::now() - ChronoDuration::minutes(5);
                    let recent_fallbacks: Vec<_> = metrics
                        .pyth_fallback_reports
                        .iter()
                        .filter(|report| report.observed_at >= recent_cutoff)
                        .collect();

                    if !recent_fallbacks.is_empty() {
                        details.insert(
                            "pyth_fallbacks_recent".into(),
                            Value::from(recent_fallbacks.len() as u64),
                        );

                        let invalid_recent = recent_fallbacks
                            .iter()
                            .filter(|report| !report.valid)
                            .count();
                        details.insert(
                            "pyth_fallbacks_recent_invalid".into(),
                            Value::from(invalid_recent as u64),
                        );

                        if let Some(latest) = recent_fallbacks.last() {
                            if let Ok(value) = to_value(latest) {
                                details.insert("last_pyth_fallback".into(), value);
                            }
                        }

                        let message = format!(
                            "Pyth fallback used {} time(s) in last 5m",
                            recent_fallbacks.len()
                        );
                        status = status.merge(ComponentStatus::Degraded);
                        if let Some(existing) = &mut error {
                            existing.push_str("; ");
                            existing.push_str(&message);
                        } else {
                            error = Some(message);
                        }

                        if invalid_recent > 0 {
                            let invalid_message =
                                format!("{} invalid fallback result(s) in last 5m", invalid_recent);
                            status = status.merge(if invalid_recent >= 3 {
                                ComponentStatus::Unhealthy
                            } else {
                                ComponentStatus::Degraded
                            });
                            if let Some(existing) = &mut error {
                                existing.push_str("; ");
                                existing.push_str(&invalid_message);
                            } else {
                                error = Some(invalid_message);
                            }
                            self.metrics.record_error("risk.pyth_fallback_invalid");
                        }
                    }

                    if let Some(last_trade) = metrics.last_successful_trade {
                        details.insert(
                            "last_successful_trade".into(),
                            Value::String(last_trade.to_rfc3339()),
                        );
                    }

                    if metrics.circuit_breaker_active || metrics.cooldown_active {
                        status = ComponentStatus::Degraded;
                    }
                }
                Err(err) => {
                    error = Some(format!("Failed to retrieve risk metrics: {}", err));
                    status = ComponentStatus::Unhealthy;
                }
            },
            Err(_) => {
                error = Some("Risk metric query timed out".to_string());
                status = ComponentStatus::Unhealthy;
            }
        }

        let elapsed = started.elapsed();
        self.metrics
            .record_component_latency("risk_manager", elapsed.as_secs_f64());
        if status == ComponentStatus::Unhealthy {
            self.metrics.record_error("health.risk_unhealthy");
        }

        ComponentHealth {
            status,
            last_checked: Utc::now(),
            latency_ms: Some(elapsed.as_millis() as u64),
            error,
            details: map_to_value(details),
        }
    }

    async fn check_dex(&self, connector: Arc<dyn DexConnector>) -> (String, ComponentHealth) {
        let started = Instant::now();
        let source = format!("{:?}", connector.source()).to_lowercase();
        let name = format!("dex:{}", source);
        let result = timeout(self.check_timeout, connector.health_check()).await;

        let mut status = ComponentStatus::Healthy;
        let mut error = None;

        match result {
            Ok(check_result) => {
                if let Err(err) = check_result {
                    error = Some(format!("DEX health error: {}", err));
                    status = ComponentStatus::Degraded;
                }
            }
            Err(_) => {
                error = Some("DEX health check timed out".to_string());
                status = ComponentStatus::Degraded;
            }
        }

        let elapsed = started.elapsed();
        self.metrics
            .record_component_latency(&name, elapsed.as_secs_f64());
        if status != ComponentStatus::Healthy {
            self.metrics
                .record_error(&format!("health.{}_degraded", name));
        }

        let health = ComponentHealth {
            status,
            last_checked: Utc::now(),
            latency_ms: Some(elapsed.as_millis() as u64),
            error,
            details: None,
        };

        (name, health)
    }
}

fn map_to_value(map: JsonMap<String, Value>) -> Option<Value> {
    if map.is_empty() {
        None
    } else {
        Some(Value::Object(map))
    }
}
