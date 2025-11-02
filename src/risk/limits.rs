#![forbid(unsafe_code)]

use crate::risk::types::{RiskSeverity, RiskViolation, RiskViolationType};

/// Slippage limits management
#[derive(Debug, Clone)]
pub struct SlippageLimits {
    max_slippage_bps: u16,
}

impl SlippageLimits {
    pub fn new(max_slippage_bps: u16) -> Self {
        Self { max_slippage_bps }
    }

    pub fn check_slippage(&self, actual_slippage_bps: u16) -> Result<(), RiskViolation> {
        if actual_slippage_bps > self.max_slippage_bps {
            Err(RiskViolation {
                violation_type: RiskViolationType::SlippageExceeded,
                severity: if actual_slippage_bps > self.max_slippage_bps * 2 {
                    RiskSeverity::Critical
                } else if actual_slippage_bps > self.max_slippage_bps * 3 / 2 {
                    RiskSeverity::High
                } else {
                    RiskSeverity::Medium
                },
                message: format!(
                    "Slippage {} bps exceeds limit {} bps",
                    actual_slippage_bps, self.max_slippage_bps
                ),
                current_value: actual_slippage_bps as f64,
                limit_value: self.max_slippage_bps as f64,
            })
        } else {
            Ok(())
        }
    }

    pub fn get_max_slippage_bps(&self) -> u16 {
        self.max_slippage_bps
    }
}

/// Notional limits management
#[derive(Debug, Clone)]
pub struct NotionalLimits {
    max_notional_usd: f64,
    position_size_limit_usd: f64,
}

impl NotionalLimits {
    pub fn new(max_notional_usd: f64, position_size_limit_usd: f64) -> Self {
        Self {
            max_notional_usd,
            position_size_limit_usd,
        }
    }

    pub fn check_notional(
        &self,
        current_notional_usd: f64,
        new_position_size_usd: f64,
    ) -> Result<(), RiskViolation> {
        // Check total notional limit
        if current_notional_usd + new_position_size_usd > self.max_notional_usd {
            return Err(RiskViolation {
                violation_type: RiskViolationType::NotionalExceeded,
                severity: RiskSeverity::High,
                message: format!(
                    "Total notional {} USD would exceed limit {} USD",
                    current_notional_usd + new_position_size_usd,
                    self.max_notional_usd
                ),
                current_value: current_notional_usd + new_position_size_usd,
                limit_value: self.max_notional_usd,
            });
        }

        // Check individual position size limit
        if new_position_size_usd > self.position_size_limit_usd {
            return Err(RiskViolation {
                violation_type: RiskViolationType::PositionSizeExceeded,
                severity: RiskSeverity::Medium,
                message: format!(
                    "Position size {} USD exceeds limit {} USD",
                    new_position_size_usd, self.position_size_limit_usd
                ),
                current_value: new_position_size_usd,
                limit_value: self.position_size_limit_usd,
            });
        }

        Ok(())
    }

    pub fn get_max_notional_usd(&self) -> f64 {
        self.max_notional_usd
    }

    pub fn get_position_size_limit_usd(&self) -> f64 {
        self.position_size_limit_usd
    }
}

/// PnL limits management
#[derive(Debug, Clone)]
pub struct PnLLimits {
    max_daily_pnl_usd: f64,
    max_daily_loss_usd: f64,
}

impl PnLLimits {
    pub fn new(max_daily_pnl_usd: f64, max_daily_loss_usd: f64) -> Self {
        Self {
            max_daily_pnl_usd,
            max_daily_loss_usd,
        }
    }

    pub fn check_daily_pnl(&self, daily_pnl_usd: f64) -> Result<(), RiskViolation> {
        if daily_pnl_usd > self.max_daily_pnl_usd {
            return Err(RiskViolation {
                violation_type: RiskViolationType::DailyPnLExceeded,
                severity: RiskSeverity::Medium,
                message: format!(
                    "Daily PnL {} USD exceeds limit {} USD",
                    daily_pnl_usd, self.max_daily_pnl_usd
                ),
                current_value: daily_pnl_usd,
                limit_value: self.max_daily_pnl_usd,
            });
        }

        if daily_pnl_usd < -self.max_daily_loss_usd {
            return Err(RiskViolation {
                violation_type: RiskViolationType::DailyLossExceeded,
                severity: RiskSeverity::Critical,
                message: format!(
                    "Daily loss {} USD exceeds limit {} USD",
                    daily_pnl_usd.abs(),
                    self.max_daily_loss_usd
                ),
                current_value: daily_pnl_usd.abs(),
                limit_value: self.max_daily_loss_usd,
            });
        }

        Ok(())
    }

    pub fn get_max_daily_pnl_usd(&self) -> f64 {
        self.max_daily_pnl_usd
    }

    pub fn get_max_daily_loss_usd(&self) -> f64 {
        self.max_daily_loss_usd
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_slippage_limits() {
        let limits = SlippageLimits::new(200);

        // Within limits
        assert!(limits.check_slippage(150).is_ok());

        // Exceeds limits
        assert!(limits.check_slippage(250).is_err());
        assert!(limits.check_slippage(500).is_err());
    }

    #[test]
    fn test_notional_limits() {
        let limits = NotionalLimits::new(10_000.0, 5_000.0);

        // Within limits
        assert!(limits.check_notional(3_000.0, 2_000.0).is_ok());

        // Exceeds total notional
        assert!(limits.check_notional(8_000.0, 3_000.0).is_err());

        // Exceeds position size
        assert!(limits.check_notional(1_000.0, 6_000.0).is_err());
    }

    #[test]
    fn test_pnl_limits() {
        let limits = PnLLimits::new(1_000.0, 500.0);

        // Within limits
        assert!(limits.check_daily_pnl(500.0).is_ok());
        assert!(limits.check_daily_pnl(-200.0).is_ok());

        // Exceeds profit limit
        assert!(limits.check_daily_pnl(1_500.0).is_err());

        // Exceeds loss limit
        assert!(limits.check_daily_pnl(-800.0).is_err());
    }
}
