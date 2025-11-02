#![forbid(unsafe_code)]

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};

/// Risk management configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RiskConfig {
    pub max_slippage_bps: u16,
    pub max_notional_usd: f64,
    pub max_daily_pnl_usd: f64,
    pub max_daily_loss_usd: f64,
    pub stop_loss_threshold_bps: u16,
    pub position_size_limit_usd: f64,
    pub max_concurrent_positions: u32,
    pub risk_check_interval_ms: u64,
}

impl Default for RiskConfig {
    fn default() -> Self {
        Self {
            max_slippage_bps: 200, // 2%
            max_notional_usd: 10_000.0,
            max_daily_pnl_usd: 1_000.0,
            max_daily_loss_usd: 500.0,
            stop_loss_threshold_bps: 100, // 1%
            position_size_limit_usd: 5_000.0,
            max_concurrent_positions: 5,
            risk_check_interval_ms: 1_000, // 1 second
        }
    }
}

/// Risk assessment result
#[derive(Debug, Clone)]
pub struct RiskAssessment {
    pub approved: bool,
    pub risk_score: f64, // 0.0 to 1.0
    pub violations: Vec<RiskViolation>,
    pub recommendations: Vec<String>,
}

/// Risk violation details
#[derive(Debug, Clone)]
pub struct RiskViolation {
    pub violation_type: RiskViolationType,
    pub severity: RiskSeverity,
    pub message: String,
    pub current_value: f64,
    pub limit_value: f64,
}

/// Types of risk violations
#[derive(Debug, Clone)]
pub enum RiskViolationType {
    SlippageExceeded,
    NotionalExceeded,
    DailyPnLExceeded,
    DailyLossExceeded,
    PositionSizeExceeded,
    ConcurrentPositionsExceeded,
    StopLossTriggered,
}

/// Risk severity levels
#[derive(Debug, Clone)]
pub enum RiskSeverity {
    Low,
    Medium,
    High,
    Critical,
}

/// Position tracking
#[derive(Debug, Clone)]
pub struct Position {
    pub id: String,
    pub token_pair: String,
    pub side: PositionSide,
    pub size_usd: f64,
    pub entry_price: f64,
    pub current_price: f64,
    pub unrealized_pnl_usd: f64,
    pub timestamp: u64,
    pub stop_loss_price: Option<f64>,
}

/// Position side
#[derive(Debug, Clone)]
pub enum PositionSide {
    Long,
    Short,
}

impl std::fmt::Display for PositionSide {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PositionSide::Long => write!(f, "Long"),
            PositionSide::Short => write!(f, "Short"),
        }
    }
}

/// Daily PnL tracking
#[derive(Debug, Clone)]
pub struct DailyPnL {
    pub date: String, // YYYY-MM-DD format
    pub realized_pnl_usd: f64,
    pub unrealized_pnl_usd: f64,
    pub total_pnl_usd: f64,
    pub trade_count: u32,
    pub win_rate: f64,
}

/// Risk metrics
#[derive(Debug, Clone, Default)]
pub struct RiskMetrics {
    pub total_positions: u32,
    pub active_positions: u32,
    pub total_notional_usd: f64,
    pub daily_pnl_usd: f64,
    pub unrealized_pnl_usd: f64,
    pub max_drawdown_usd: f64,
    pub sharpe_ratio: f64,
    pub win_rate: f64,
    pub average_trade_size_usd: f64,
}

impl RiskMetrics {
    pub fn risk_score(&self, config: &RiskConfig) -> f64 {
        let mut score = 0.0;

        // Position size risk (0-0.3)
        let position_risk = (self.total_notional_usd / config.max_notional_usd).min(1.0);
        score += position_risk * 0.3;

        // Daily PnL risk (0-0.3)
        let pnl_risk = if self.daily_pnl_usd < 0.0 {
            (self.daily_pnl_usd.abs() / config.max_daily_loss_usd).min(1.0)
        } else {
            (self.daily_pnl_usd / config.max_daily_pnl_usd).min(1.0)
        };
        score += pnl_risk * 0.3;

        // Drawdown risk (0-0.2)
        let drawdown_risk = (self.max_drawdown_usd / config.max_daily_loss_usd).min(1.0);
        score += drawdown_risk * 0.2;

        // Concentration risk (0-0.2)
        let concentration_risk =
            (self.active_positions as f64 / config.max_concurrent_positions as f64).min(1.0);
        score += concentration_risk * 0.2;

        score.min(1.0)
    }
}

/// Risk event for monitoring
#[derive(Debug, Clone)]
pub struct RiskEvent {
    pub event_type: RiskEventType,
    pub severity: RiskSeverity,
    pub message: String,
    pub timestamp: u64,
    pub data: HashMap<String, serde_json::Value>,
}

/// Types of risk events
#[derive(Debug, Clone)]
pub enum RiskEventType {
    PositionOpened,
    PositionClosed,
    StopLossTriggered,
    RiskLimitExceeded,
    RiskViolationDetected,
    EmergencyStopActivated,
    RiskConfigUpdated,
}

impl RiskEvent {
    pub fn new(event_type: RiskEventType, severity: RiskSeverity, message: String) -> Self {
        Self {
            event_type,
            severity,
            message,
            timestamp: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs(),
            data: HashMap::new(),
        }
    }

    pub fn with_data(mut self, key: String, value: serde_json::Value) -> Self {
        self.data.insert(key, value);
        self
    }
}
