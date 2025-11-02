#![forbid(unsafe_code)]

use anyhow::{anyhow, Result};
use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};
use tracing::{debug, info};

use crate::risk::types::{DailyPnL, Position, PositionSide, RiskMetrics};

/// PnL tracking and calculation
pub struct PnLTracker {
    positions: Arc<RwLock<HashMap<String, Position>>>,
    daily_pnl: Arc<RwLock<HashMap<String, DailyPnL>>>,
    total_realized_pnl: Arc<RwLock<f64>>,
}

impl PnLTracker {
    pub fn new() -> Self {
        Self {
            positions: Arc::new(RwLock::new(HashMap::new())),
            daily_pnl: Arc::new(RwLock::new(HashMap::new())),
            total_realized_pnl: Arc::new(RwLock::new(0.0)),
        }
    }

    /// Add a new position
    pub fn add_position(&self, position: Position) -> Result<()> {
        let mut positions = self
            .positions
            .write()
            .map_err(|_| anyhow!("Failed to acquire positions write lock"))?;

        positions.insert(position.id.clone(), position);
        info!("Added position: {}", positions.len());
        Ok(())
    }

    /// Update position with current price
    pub fn update_position_price(&self, position_id: &str, current_price: f64) -> Result<()> {
        let mut positions = self
            .positions
            .write()
            .map_err(|_| anyhow!("Failed to acquire positions write lock"))?;

        if let Some(position) = positions.get_mut(position_id) {
            position.current_price = current_price;
            position.unrealized_pnl_usd = self.calculate_unrealized_pnl(position);
            debug!(
                "Updated position {} price to {}",
                position_id, current_price
            );
        } else {
            return Err(anyhow!("Position {} not found", position_id));
        }

        Ok(())
    }

    /// Close a position and realize PnL
    pub fn close_position(&self, position_id: &str, exit_price: f64) -> Result<f64> {
        let mut positions = self
            .positions
            .write()
            .map_err(|_| anyhow!("Failed to acquire positions write lock"))?;

        if let Some(position) = positions.remove(position_id) {
            let realized_pnl = self.calculate_realized_pnl(&position, exit_price);

            // Update daily PnL
            self.update_daily_pnl(realized_pnl)?;

            // Update total realized PnL
            let mut total_pnl = self
                .total_realized_pnl
                .write()
                .map_err(|_| anyhow!("Failed to acquire total PnL write lock"))?;
            *total_pnl += realized_pnl;

            info!(
                "Closed position {} with PnL: {} USD",
                position_id, realized_pnl
            );
            Ok(realized_pnl)
        } else {
            Err(anyhow!("Position {} not found", position_id))
        }
    }

    /// Calculate unrealized PnL for a position
    fn calculate_unrealized_pnl(&self, position: &Position) -> f64 {
        match position.side {
            PositionSide::Long => {
                (position.current_price - position.entry_price) * position.size_usd
                    / position.entry_price
            }
            PositionSide::Short => {
                (position.entry_price - position.current_price) * position.size_usd
                    / position.entry_price
            }
        }
    }

    /// Calculate realized PnL for a position
    fn calculate_realized_pnl(&self, position: &Position, exit_price: f64) -> f64 {
        match position.side {
            PositionSide::Long => {
                (exit_price - position.entry_price) * position.size_usd / position.entry_price
            }
            PositionSide::Short => {
                (position.entry_price - exit_price) * position.size_usd / position.entry_price
            }
        }
    }

    /// Update daily PnL
    fn update_daily_pnl(&self, realized_pnl: f64) -> Result<()> {
        let date = self.get_current_date();
        let mut daily_pnl_map = self
            .daily_pnl
            .write()
            .map_err(|_| anyhow!("Failed to acquire daily PnL write lock"))?;

        let daily_pnl = daily_pnl_map.entry(date).or_insert_with(|| DailyPnL {
            date: self.get_current_date(),
            realized_pnl_usd: 0.0,
            unrealized_pnl_usd: 0.0,
            total_pnl_usd: 0.0,
            trade_count: 0,
            win_rate: 0.0,
        });

        daily_pnl.realized_pnl_usd += realized_pnl;
        daily_pnl.trade_count += 1;
        daily_pnl.total_pnl_usd = daily_pnl.realized_pnl_usd + daily_pnl.unrealized_pnl_usd;

        // Calculate win rate
        if daily_pnl.trade_count > 0 {
            let winning_trades = if realized_pnl > 0.0 { 1 } else { 0 };
            daily_pnl.win_rate = winning_trades as f64 / daily_pnl.trade_count as f64;
        }

        Ok(())
    }

    /// Get current risk metrics
    pub fn get_risk_metrics(&self) -> Result<RiskMetrics> {
        let positions = self
            .positions
            .read()
            .map_err(|_| anyhow!("Failed to acquire positions read lock"))?;

        let daily_pnl_map = self
            .daily_pnl
            .read()
            .map_err(|_| anyhow!("Failed to acquire daily PnL read lock"))?;

        let _total_realized_pnl = self
            .total_realized_pnl
            .read()
            .map_err(|_| anyhow!("Failed to acquire total PnL read lock"))?;

        let total_positions = positions.len() as u32;
        let active_positions = positions.len() as u32;
        let total_notional_usd = positions.values().map(|p| p.size_usd).sum();

        let unrealized_pnl_usd = positions.values().map(|p| p.unrealized_pnl_usd).sum();

        let today_pnl = daily_pnl_map
            .get(&self.get_current_date())
            .map(|p| p.total_pnl_usd)
            .unwrap_or(0.0);

        let mut metrics = RiskMetrics {
            total_positions,
            active_positions,
            total_notional_usd,
            daily_pnl_usd: today_pnl,
            unrealized_pnl_usd,
            max_drawdown_usd: 0.0, // TODO: Calculate from historical data
            sharpe_ratio: 0.0,     // TODO: Calculate from historical data
            win_rate: 0.0,         // TODO: Calculate from historical data
            average_trade_size_usd: if total_positions > 0 {
                total_notional_usd / total_positions as f64
            } else {
                0.0
            },
        };

        // Calculate win rate from daily PnL data
        if !daily_pnl_map.is_empty() {
            let total_trades: u32 = daily_pnl_map.values().map(|p| p.trade_count).sum();
            let winning_days = daily_pnl_map
                .values()
                .filter(|p| p.total_pnl_usd > 0.0)
                .count() as u32;

            if total_trades > 0 {
                metrics.win_rate = winning_days as f64 / daily_pnl_map.len() as f64;
            }
        }

        Ok(metrics)
    }

    /// Get all active positions
    pub fn get_active_positions(&self) -> Result<Vec<Position>> {
        let positions = self
            .positions
            .read()
            .map_err(|_| anyhow!("Failed to acquire positions read lock"))?;

        Ok(positions.values().cloned().collect())
    }

    /// Get daily PnL for a specific date
    pub fn get_daily_pnl(&self, date: &str) -> Result<Option<DailyPnL>> {
        let daily_pnl_map = self
            .daily_pnl
            .read()
            .map_err(|_| anyhow!("Failed to acquire daily PnL read lock"))?;

        Ok(daily_pnl_map.get(date).cloned())
    }

    /// Get total realized PnL
    pub fn get_total_realized_pnl(&self) -> Result<f64> {
        let total_pnl = self
            .total_realized_pnl
            .read()
            .map_err(|_| anyhow!("Failed to acquire total PnL read lock"))?;

        Ok(*total_pnl)
    }

    /// Get current date in YYYY-MM-DD format
    fn get_current_date(&self) -> String {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();

        // Simple date calculation (in production, use proper date library)
        let days_since_epoch = now / 86400;
        let year = 1970 + (days_since_epoch / 365);
        let day_of_year = days_since_epoch % 365;
        let month = 1 + (day_of_year / 30);
        let day = 1 + (day_of_year % 30);

        format!("{:04}-{:02}-{:02}", year, month, day)
    }
}

impl Default for PnLTracker {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::risk::types::PositionSide;

    #[test]
    fn test_position_management() {
        let tracker = PnLTracker::new();

        let position = Position {
            id: "test-1".to_string(),
            token_pair: "SOL/USDC".to_string(),
            side: PositionSide::Long,
            size_usd: 1000.0,
            entry_price: 100.0,
            current_price: 100.0,
            unrealized_pnl_usd: 0.0,
            timestamp: 1234567890,
            stop_loss_price: Some(95.0),
        };

        // Add position
        assert!(tracker.add_position(position.clone()).is_ok());

        // Update price
        assert!(tracker.update_position_price("test-1", 105.0).is_ok());

        // Close position
        let pnl = tracker.close_position("test-1", 105.0).unwrap();
        assert!(pnl > 0.0); // Should be profitable

        // Position should be removed
        assert!(tracker.close_position("test-1", 105.0).is_err());
    }

    #[test]
    fn test_metrics_calculation() {
        let tracker = PnLTracker::new();
        let metrics = tracker.get_risk_metrics().unwrap();

        assert_eq!(metrics.total_positions, 0);
        assert_eq!(metrics.active_positions, 0);
        assert_eq!(metrics.total_notional_usd, 0.0);
    }
}
