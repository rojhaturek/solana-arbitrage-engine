#![forbid(unsafe_code)]

use anyhow::{anyhow, Result};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tracing::{debug, error, info, warn};

use crate::risk::limits::{NotionalLimits, PnLLimits, SlippageLimits};
use crate::risk::pnl_tracker::PnLTracker;
use crate::risk::stop_loss::StopLossManager;
use crate::risk::types::{
    Position, PositionSide, RiskAssessment, RiskConfig, RiskEvent, RiskEventType, RiskMetrics,
    RiskSeverity, RiskViolation, RiskViolationType,
};

/// Central risk management system
pub struct RiskManager {
    config: RiskConfig,
    slippage_limits: SlippageLimits,
    notional_limits: NotionalLimits,
    pnl_limits: PnLLimits,
    pnl_tracker: PnLTracker,
    stop_loss_manager: StopLossManager,
    emergency_stop: Arc<std::sync::atomic::AtomicBool>,
}

impl RiskManager {
    pub fn new(config: RiskConfig) -> Self {
        let slippage_limits = SlippageLimits::new(config.max_slippage_bps);
        let notional_limits =
            NotionalLimits::new(config.max_notional_usd, config.position_size_limit_usd);
        let pnl_limits = PnLLimits::new(config.max_daily_pnl_usd, config.max_daily_loss_usd);
        let stop_loss_manager = StopLossManager::new(config.stop_loss_threshold_bps);

        Self {
            config,
            slippage_limits,
            notional_limits,
            pnl_limits,
            pnl_tracker: PnLTracker::new(),
            stop_loss_manager,
            emergency_stop: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        }
    }

    /// Perform comprehensive risk assessment before executing a trade
    pub fn assess_trade_risk(
        &self,
        _token_pair: &str,
        side: PositionSide,
        size_usd: f64,
        entry_price: f64,
        expected_slippage_bps: u16,
    ) -> Result<RiskAssessment> {
        debug!(
            "Assessing trade risk for {} {} at {} USD",
            side, size_usd, entry_price
        );

        let mut violations = Vec::new();
        let mut recommendations = Vec::new();

        // Check slippage limits
        if let Err(violation) = self.slippage_limits.check_slippage(expected_slippage_bps) {
            violations.push(violation);
        }

        // Get current metrics
        let metrics = self.pnl_tracker.get_risk_metrics()?;

        // Check notional limits
        if let Err(violation) = self
            .notional_limits
            .check_notional(metrics.total_notional_usd, size_usd)
        {
            violations.push(violation);
        }

        // Check concurrent positions limit
        if metrics.active_positions >= self.config.max_concurrent_positions {
            violations.push(RiskViolation {
                violation_type: RiskViolationType::ConcurrentPositionsExceeded,
                severity: RiskSeverity::Medium,
                message: format!(
                    "Active positions {} exceed limit {}",
                    metrics.active_positions, self.config.max_concurrent_positions
                ),
                current_value: metrics.active_positions as f64,
                limit_value: self.config.max_concurrent_positions as f64,
            });
        }

        // Check daily PnL limits
        if let Err(violation) = self.pnl_limits.check_daily_pnl(metrics.daily_pnl_usd) {
            violations.push(violation);
        }

        // Check emergency stop
        if self
            .emergency_stop
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            violations.push(RiskViolation {
                violation_type: RiskViolationType::StopLossTriggered,
                severity: RiskSeverity::Critical,
                message: "Emergency stop is active".to_string(),
                current_value: 1.0,
                limit_value: 0.0,
            });
        }

        // Generate recommendations
        if violations.is_empty() {
            recommendations.push("Trade approved - all risk checks passed".to_string());
        } else {
            recommendations.push("Consider reducing position size".to_string());
            recommendations.push("Monitor market conditions closely".to_string());

            if metrics.daily_pnl_usd < 0.0 {
                recommendations.push("Consider pausing trading due to daily losses".to_string());
            }
        }

        // Calculate risk score
        let risk_score = self.calculate_risk_score(&metrics, &violations);

        let approved = violations.is_empty()
            || violations
                .iter()
                .all(|v| matches!(v.severity, RiskSeverity::Low));

        Ok(RiskAssessment {
            approved,
            risk_score,
            violations,
            recommendations,
        })
    }

    /// Execute trade with risk management
    pub fn execute_trade(
        &self,
        token_pair: &str,
        side: PositionSide,
        size_usd: f64,
        entry_price: f64,
    ) -> Result<String> {
        // Perform risk assessment
        let assessment = self.assess_trade_risk(
            token_pair,
            side.clone(),
            size_usd,
            entry_price,
            0, // Will be updated after execution
        )?;

        if !assessment.approved {
            return Err(anyhow!(
                "Trade rejected by risk management: {:?}",
                assessment.violations
            ));
        }

        // Create position
        let position_id = self.generate_position_id();
        let stop_loss_price = self
            .stop_loss_manager
            .calculate_stop_loss_price(entry_price, side.clone());

        let position = Position {
            id: position_id.clone(),
            token_pair: token_pair.to_string(),
            side: side.clone(),
            size_usd,
            entry_price,
            current_price: entry_price,
            unrealized_pnl_usd: 0.0,
            timestamp: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs(),
            stop_loss_price: Some(stop_loss_price),
        };

        // Add to tracking systems
        self.pnl_tracker.add_position(position.clone())?;
        self.stop_loss_manager.add_position(position)?;

        info!(
            "Trade executed: {} {} {} at {} USD",
            position_id, side, size_usd, entry_price
        );

        Ok(position_id)
    }

    /// Update position with current market data
    pub fn update_position(&self, position_id: &str, current_price: f64) -> Result<()> {
        // Update PnL tracker
        self.pnl_tracker
            .update_position_price(position_id, current_price)?;

        // Check stop-loss conditions
        let mut prices = std::collections::HashMap::new();
        let positions = self.pnl_tracker.get_active_positions()?;

        for position in positions {
            prices.insert(position.token_pair, current_price);
        }

        let triggered_stops = self.stop_loss_manager.check_stop_losses(&prices)?;

        // Handle triggered stop-losses
        for triggered_id in triggered_stops {
            self.close_position(&triggered_id, current_price)?;
        }

        Ok(())
    }

    /// Close position and realize PnL
    pub fn close_position(&self, position_id: &str, exit_price: f64) -> Result<f64> {
        // Close in PnL tracker
        let realized_pnl = self.pnl_tracker.close_position(position_id, exit_price)?;

        // Remove from stop-loss monitoring
        self.stop_loss_manager.remove_position(position_id)?;

        info!(
            "Position {} closed with PnL: {} USD",
            position_id, realized_pnl
        );

        Ok(realized_pnl)
    }

    /// Get current risk metrics
    pub fn get_risk_metrics(&self) -> Result<RiskMetrics> {
        self.pnl_tracker.get_risk_metrics()
    }

    /// Get risk assessment for current portfolio
    pub fn get_portfolio_risk_assessment(&self) -> Result<RiskAssessment> {
        let metrics = self.pnl_tracker.get_risk_metrics()?;
        let mut violations = Vec::new();
        let mut recommendations = Vec::new();

        // Check daily PnL limits
        if let Err(violation) = self.pnl_limits.check_daily_pnl(metrics.daily_pnl_usd) {
            violations.push(violation);
        }

        // Check notional limits
        if let Err(violation) = self.notional_limits.check_notional(
            metrics.total_notional_usd,
            0.0, // No new position
        ) {
            violations.push(violation);
        }

        // Generate recommendations based on metrics
        if metrics.win_rate < 0.5 {
            recommendations
                .push("Consider improving trade selection - win rate is low".to_string());
        }

        if metrics.max_drawdown_usd > self.config.max_daily_loss_usd {
            recommendations.push("Maximum drawdown exceeded - consider risk reduction".to_string());
        }

        let risk_score = self.calculate_risk_score(&metrics, &violations);
        let approved = violations.is_empty();

        Ok(RiskAssessment {
            approved,
            risk_score,
            violations,
            recommendations,
        })
    }

    /// Activate emergency stop
    pub fn activate_emergency_stop(&self, reason: &str) -> Result<()> {
        self.emergency_stop
            .store(true, std::sync::atomic::Ordering::Relaxed);

        error!("EMERGENCY STOP ACTIVATED: {}", reason);

        // Log risk event
        let event = RiskEvent::new(
            RiskEventType::EmergencyStopActivated,
            RiskSeverity::Critical,
            reason.to_string(),
        );

        // Note: In a real implementation, this would be logged to the risk event system
        warn!("Emergency stop event logged: {}", event.message);

        Ok(())
    }

    /// Deactivate emergency stop
    pub fn deactivate_emergency_stop(&self) -> Result<()> {
        self.emergency_stop
            .store(false, std::sync::atomic::Ordering::Relaxed);
        info!("Emergency stop deactivated");
        Ok(())
    }

    /// Check if emergency stop is active
    pub fn is_emergency_stop_active(&self) -> bool {
        self.emergency_stop
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Update risk configuration
    pub fn update_config(&self, _new_config: RiskConfig) -> Result<()> {
        info!("Updating risk configuration");

        // Note: In a real implementation, this would update the internal state
        // For now, we'll just log the change
        warn!("Risk config update requested but not implemented in this version");

        Ok(())
    }

    /// Calculate overall risk score
    fn calculate_risk_score(&self, metrics: &RiskMetrics, violations: &[RiskViolation]) -> f64 {
        let mut score = metrics.risk_score(&self.config);

        // Adjust score based on violations
        for violation in violations {
            let adjustment = match violation.severity {
                RiskSeverity::Low => 0.1,
                RiskSeverity::Medium => 0.3,
                RiskSeverity::High => 0.5,
                RiskSeverity::Critical => 0.8,
            };
            score += adjustment;
        }

        score.min(1.0)
    }

    /// Generate unique position ID
    fn generate_position_id(&self) -> String {
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();

        format!("pos_{}", timestamp)
    }
}

impl Default for RiskManager {
    fn default() -> Self {
        Self::new(RiskConfig::default())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::risk::types::PositionSide;

    #[test]
    fn test_risk_assessment() {
        let manager = RiskManager::default();

        let assessment = manager
            .assess_trade_risk(
                "SOL/USDC",
                PositionSide::Long,
                1000.0,
                100.0,
                50, // 0.5% slippage
            )
            .unwrap();

        assert!(assessment.approved);
        assert!(assessment.risk_score >= 0.0 && assessment.risk_score <= 1.0);
    }

    #[test]
    fn test_emergency_stop() {
        let manager = RiskManager::default();

        assert!(!manager.is_emergency_stop_active());

        manager
            .activate_emergency_stop("Test emergency stop")
            .unwrap();
        assert!(manager.is_emergency_stop_active());

        manager.deactivate_emergency_stop().unwrap();
        assert!(!manager.is_emergency_stop_active());
    }

    #[test]
    fn test_trade_execution() {
        let manager = RiskManager::default();

        let position_id = manager
            .execute_trade("SOL/USDC", PositionSide::Long, 1000.0, 100.0)
            .unwrap();

        assert!(!position_id.is_empty());

        // Close the position
        let pnl = manager.close_position(&position_id, 105.0).unwrap();
        assert!(pnl > 0.0); // Should be profitable
    }
}
