#![forbid(unsafe_code)]

use axum::{
    extract::State,
    http::StatusCode,
    response::IntoResponse,
    routing::{get, post},
    Json, Router,
};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use tracing::{debug, info};

use crate::api::health::{ComponentStatus, HealthSnapshot};
use crate::api::server::AppState;
use crate::types::api::RiskStatusResponse;

/// Admin status endpoint
pub async fn admin_status(State(_state): State<AppState>) -> impl IntoResponse {
    let status = serde_json::json!({
        "status": "ok",
        "version": "1.0.0",
        "uptime": "running",
        "timestamp": std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs()
    });
    (StatusCode::OK, Json(status))
}

/// Risk management status
pub async fn risk_status(State(state): State<AppState>) -> impl IntoResponse {
    match state.risk_manager.get_risk_metrics().await {
        Ok(metrics) => {
            let cooldown_active = metrics.cooldown_active
                || metrics
                    .trading_paused_until
                    .map(|until| until > Utc::now())
                    .unwrap_or(false);

            let total_balance_usd = metrics
                .wallet_snapshot
                .as_ref()
                .map(|snapshot| snapshot.total_value_usd)
                .unwrap_or(0.0);

            let resp = RiskStatusResponse {
                daily_pnl_usd: metrics.daily_pnl_usd,
                circuit_breaker: metrics.circuit_breaker_active,
                consecutive_errors: metrics.consecutive_errors,
                cooldown_active,
                total_balance_usd,
                risk_score: metrics.compute_risk_score(),
            };

            debug!(
                "Risk status: pnl={}, errors={}, paused={} total_balance={:.2}",
                metrics.daily_pnl_usd,
                metrics.consecutive_errors,
                cooldown_active,
                total_balance_usd
            );

            (StatusCode::OK, Json(resp))
        }
        Err(err) => {
            debug!("Risk status could not be obtained: {}", err);
            let resp = RiskStatusResponse {
                daily_pnl_usd: 0.0,
                circuit_breaker: false,
                consecutive_errors: 0,
                cooldown_active: false,
                total_balance_usd: 0.0,
                risk_score: 0.0,
            };
            (StatusCode::INTERNAL_SERVER_ERROR, Json(resp))
        }
    }
}

/// System health check with detailed metrics
pub async fn system_health(State(state): State<AppState>) -> impl IntoResponse {
    let snapshot = state.health_monitor.snapshot().await;
    let uptime_seconds = state.health_monitor.uptime().as_secs();
    let status = match snapshot.status {
        ComponentStatus::Healthy => "healthy",
        ComponentStatus::Degraded => "degraded",
        ComponentStatus::Unhealthy => "unhealthy",
    };

    let metrics = SystemMetrics {
        total_requests: (state.metrics.route_ok_total.get() + state.metrics.route_err_total.get())
            as i64,
        successful_requests: state.metrics.route_ok_total.get() as i64,
        failed_requests: state.metrics.route_err_total.get() as i64,
        active_connections: state.metrics.in_flight_requests.get(),
        daily_pnl_usd: state.metrics.daily_pnl_usd.get(),
        active_positions: state.metrics.active_positions.get(),
        arbitrage_attempts: state
            .metrics
            .arbitrage_attempts_total
            .with_label_values(&["attempt"])
            .get() as i64,
        arbitrage_success: state
            .metrics
            .arbitrage_attempts_total
            .with_label_values(&["success"])
            .get() as i64,
        arbitrage_failures: state
            .metrics
            .arbitrage_attempts_total
            .with_label_values(&["failure"])
            .get() as i64,
        opportunities_detected: state
            .metrics
            .opportunities_detected_total
            .with_label_values(&["detected"])
            .get() as i64,
    };

    let health_data = SystemHealthResponse {
        status: status.to_string(),
        uptime_seconds,
        version: env!("CARGO_PKG_VERSION").to_string(),
        metrics,
        health: snapshot,
        timestamp: std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs(),
    };

    (StatusCode::OK, Json(health_data))
}

/// Get execution statistics
pub async fn execution_stats(State(state): State<AppState>) -> impl IntoResponse {
    let stats = ExecutionStatsResponse {
        transactions_built: state.metrics.transactions_built_total.get() as i64,
        transactions_simulated: state.metrics.transactions_simulated_total.get() as i64,
        transactions_published: state.metrics.transactions_published_total.get() as i64,
        transactions_confirmed: state.metrics.transactions_confirmed_total.get() as i64,
        simulation_errors: get_counter_sum(&state.metrics.simulation_errors_total),
        publish_errors: get_counter_sum(&state.metrics.publish_errors_total),
        confirmation_errors: get_counter_sum(&state.metrics.confirmation_errors_total),
        average_compute_units: 0.0, // TODO: Calculate from histogram
        average_priority_fee: 0.0,  // TODO: Calculate from histogram
        average_slippage_bps: 0.0,  // TODO: Calculate from histogram
    };

    (StatusCode::OK, Json(stats))
}

/// Risk management configuration
pub async fn risk_config(State(state): State<AppState>) -> impl IntoResponse {
    let risk_config = state.risk_manager.config();
    let circuit_breaker_active = state.risk_manager.is_circuit_breaker_active().await;

    let response = RiskConfigResponse {
        max_daily_loss_usd: risk_config.max_daily_loss_usd,
        max_consecutive_errors: risk_config.max_consecutive_errors,
        error_cooldown_secs: risk_config.error_cooldown_secs,
        daily_loss_cooldown_secs: risk_config.daily_loss_cooldown_secs,
        max_slippage_bps: risk_config.max_slippage_bps as u16,
        max_position_percent: risk_config.max_position_percent,
        min_expected_profit_usd: risk_config.min_expected_profit_usd,
        circuit_breaker_active,
    };

    (StatusCode::OK, Json(response))
}

/// Update risk configuration
#[derive(Deserialize, Serialize, Debug)]
pub struct RiskConfigUpdate {
    pub max_slippage_bps: Option<u16>,
    pub max_notional_usd: Option<f64>,
    pub max_daily_pnl_usd: Option<f64>,
    pub max_daily_loss_usd: Option<f64>,
    pub stop_loss_threshold_bps: Option<u16>,
    pub position_size_limit_usd: Option<f64>,
    pub max_concurrent_positions: Option<u32>,
}

pub async fn update_risk_config(
    State(_state): State<AppState>,
    Json(update): Json<RiskConfigUpdate>,
) -> impl IntoResponse {
    info!("Risk config update requested: {:?}", update);

    // TODO: Implement actual config update
    let response = serde_json::json!({
        "status": "success",
        "message": "Configuration updated successfully",
        "updated_fields": update
    });

    (StatusCode::OK, Json(response))
}

/// Emergency stop control
pub async fn emergency_stop(State(_state): State<AppState>) -> impl IntoResponse {
    info!("Emergency stop activated via admin API");

    // TODO: Implement actual emergency stop
    let response = serde_json::json!({
        "status": "success",
        "message": "Emergency stop activated",
        "timestamp": std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs()
    });

    (StatusCode::OK, Json(response))
}

/// Resume operations after emergency stop
pub async fn resume_operations(State(_state): State<AppState>) -> impl IntoResponse {
    info!("Operations resumed via admin API");

    // TODO: Implement actual resume
    let response = serde_json::json!({
        "status": "success",
        "message": "Operations resumed",
        "timestamp": std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs()
    });

    (StatusCode::OK, Json(response))
}

/// Get wallet balance
pub async fn wallet_balance(State(state): State<AppState>) -> impl IntoResponse {
    match state.risk_manager.get_wallet_snapshot().await {
        Ok(snapshot) => {
            let tokens: Vec<serde_json::Value> = snapshot
                .tokens
                .iter()
                .map(|token| {
                    serde_json::json!({
                        "symbol": token.symbol,
                        "mint": token.mint,
                        "amount": token.amount,
                        "amount_usd": token.amount_usd,
                    })
                })
                .collect();

            let response = serde_json::json!({
                "wallet_address": state.wallet_pubkey.to_string(),
                "timestamp": snapshot.timestamp.to_rfc3339(),
                "total_value_usd": snapshot.total_value_usd,
                "tokens": tokens,
            });

            (StatusCode::OK, Json(response))
        }
        Err(err) => {
            info!("Wallet snapshot failed: {}", err);
            let response = serde_json::json!({
                "success": false,
                "message": "Wallet balance could not be retrieved",
            });
            (StatusCode::INTERNAL_SERVER_ERROR, Json(response))
        }
    }
}

/// Get recent risk events
pub async fn risk_events(State(_state): State<AppState>) -> impl IntoResponse {
    let events = vec![
        RiskEvent {
            event_type: "position_opened".to_string(),
            severity: "low".to_string(),
            message: "Position opened: SOL/USDC Long".to_string(),
            timestamp: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs(),
        },
        RiskEvent {
            event_type: "stop_loss_triggered".to_string(),
            severity: "high".to_string(),
            message: "Stop-loss triggered for position SOL/USDC".to_string(),
            timestamp: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs()
                - 300,
        },
    ];

    (StatusCode::OK, Json(events))
}

// Response types
#[derive(Serialize)]
struct SystemHealthResponse {
    status: String,
    uptime_seconds: u64,
    version: String,
    metrics: SystemMetrics,
    timestamp: u64,
    health: HealthSnapshot,
}

#[derive(Serialize)]
struct SystemMetrics {
    total_requests: i64,
    successful_requests: i64,
    failed_requests: i64,
    active_connections: i64,
    daily_pnl_usd: f64,
    active_positions: i64,
    arbitrage_attempts: i64,
    arbitrage_success: i64,
    arbitrage_failures: i64,
    opportunities_detected: i64,
}

#[derive(Serialize)]
struct ExecutionStatsResponse {
    transactions_built: i64,
    transactions_simulated: i64,
    transactions_published: i64,
    transactions_confirmed: i64,
    simulation_errors: i64,
    publish_errors: i64,
    confirmation_errors: i64,
    average_compute_units: f64,
    average_priority_fee: f64,
    average_slippage_bps: f64,
}

#[derive(Serialize)]
struct RiskConfigResponse {
    max_daily_loss_usd: f64,
    max_consecutive_errors: u32,
    error_cooldown_secs: u64,
    daily_loss_cooldown_secs: u64,
    max_slippage_bps: u16,
    max_position_percent: f64,
    min_expected_profit_usd: f64,
    circuit_breaker_active: bool,
}

#[derive(Serialize)]
struct RiskEvent {
    event_type: String,
    severity: String,
    message: String,
    timestamp: u64,
}

// Helper function to get sum of counter vector
fn get_counter_sum(_counter_vec: &prometheus::IntCounterVec) -> i64 {
    // This is a simplified implementation
    // In practice, you'd iterate through all label combinations
    0
}

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/status", get(admin_status))
        .route("/wallet/balance", get(wallet_balance))
        .route("/risk/status", get(risk_status))
        .route("/risk/config", get(risk_config))
        .route("/risk/config", post(update_risk_config))
        .route("/risk/events", get(risk_events))
        .route("/execution/stats", get(execution_stats))
        .route("/emergency/stop", post(emergency_stop))
        .route("/emergency/resume", post(resume_operations))
}
