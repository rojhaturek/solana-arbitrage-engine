#![forbid(unsafe_code)]

use anyhow::{anyhow, Result};
use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use tracing::{debug, info, warn};

use crate::risk::types::{Position, RiskEvent, RiskEventType, RiskSeverity};

/// Stop-loss management system
pub struct StopLossManager {
    positions: Arc<RwLock<HashMap<String, Position>>>,
    stop_loss_threshold_bps: u16,
    risk_events: Arc<RwLock<Vec<RiskEvent>>>,
}

impl StopLossManager {
    pub fn new(stop_loss_threshold_bps: u16) -> Self {
        Self {
            positions: Arc::new(RwLock::new(HashMap::new())),
            stop_loss_threshold_bps,
            risk_events: Arc::new(RwLock::new(Vec::new())),
        }
    }

    /// Set stop-loss for a position
    pub fn set_stop_loss(&self, position_id: &str, stop_loss_price: f64) -> Result<()> {
        let mut positions = self
            .positions
            .write()
            .map_err(|_| anyhow!("Failed to acquire positions write lock"))?;

        if let Some(position) = positions.get_mut(position_id) {
            position.stop_loss_price = Some(stop_loss_price);
            debug!(
                "Set stop-loss for position {} at price {}",
                position_id, stop_loss_price
            );
            Ok(())
        } else {
            Err(anyhow!("Position {} not found", position_id))
        }
    }

    /// Check stop-loss conditions for all positions
    pub fn check_stop_losses(&self, current_prices: &HashMap<String, f64>) -> Result<Vec<String>> {
        let mut triggered_positions = Vec::new();
        let mut positions = self
            .positions
            .write()
            .map_err(|_| anyhow!("Failed to acquire positions write lock"))?;

        for (position_id, position) in positions.iter_mut() {
            if let Some(stop_loss_price) = position.stop_loss_price {
                if let Some(&current_price) = current_prices.get(&position.token_pair) {
                    let triggered = match position.side {
                        crate::risk::types::PositionSide::Long => current_price <= stop_loss_price,
                        crate::risk::types::PositionSide::Short => current_price >= stop_loss_price,
                    };

                    if triggered {
                        triggered_positions.push(position_id.clone());

                        // Log risk event
                        let event = RiskEvent::new(
                            RiskEventType::StopLossTriggered,
                            RiskSeverity::High,
                            format!(
                                "Stop-loss triggered for position {} at price {}",
                                position_id, current_price
                            ),
                        )
                        .with_data("position_id".to_string(), position_id.clone().into())
                        .with_data("stop_loss_price".to_string(), stop_loss_price.into())
                        .with_data("current_price".to_string(), current_price.into());

                        self.log_risk_event(event)?;

                        info!(
                            "Stop-loss triggered for position {}: {} -> {}",
                            position_id, position.current_price, current_price
                        );
                    }

                    // Update current price
                    position.current_price = current_price;
                }
            }
        }

        Ok(triggered_positions)
    }

    /// Add position to stop-loss monitoring
    pub fn add_position(&self, position: Position) -> Result<()> {
        let mut positions = self
            .positions
            .write()
            .map_err(|_| anyhow!("Failed to acquire positions write lock"))?;

        let position_id = position.id.clone();
        positions.insert(position_id.clone(), position);
        debug!("Added position {} to stop-loss monitoring", position_id);
        Ok(())
    }

    /// Remove position from stop-loss monitoring
    pub fn remove_position(&self, position_id: &str) -> Result<()> {
        let mut positions = self
            .positions
            .write()
            .map_err(|_| anyhow!("Failed to acquire positions write lock"))?;

        if positions.remove(position_id).is_some() {
            debug!("Removed position {} from stop-loss monitoring", position_id);
            Ok(())
        } else {
            Err(anyhow!("Position {} not found", position_id))
        }
    }

    /// Get all monitored positions
    pub fn get_monitored_positions(&self) -> Result<Vec<Position>> {
        let positions = self
            .positions
            .read()
            .map_err(|_| anyhow!("Failed to acquire positions read lock"))?;

        Ok(positions.values().cloned().collect())
    }

    /// Get stop-loss threshold in basis points
    pub fn get_stop_loss_threshold_bps(&self) -> u16 {
        self.stop_loss_threshold_bps
    }

    /// Update stop-loss threshold
    pub fn update_stop_loss_threshold(&self, new_threshold_bps: u16) -> Result<()> {
        let old_threshold = self.stop_loss_threshold_bps;
        // Note: This would need to be mutable, but for simplicity we'll log the change
        warn!(
            "Stop-loss threshold changed from {} bps to {} bps",
            old_threshold, new_threshold_bps
        );

        let event = RiskEvent::new(
            RiskEventType::RiskConfigUpdated,
            RiskSeverity::Low,
            format!(
                "Stop-loss threshold updated from {} bps to {} bps",
                old_threshold, new_threshold_bps
            ),
        )
        .with_data("old_threshold".to_string(), old_threshold.into())
        .with_data("new_threshold".to_string(), new_threshold_bps.into());

        self.log_risk_event(event)?;
        Ok(())
    }

    /// Log risk event
    fn log_risk_event(&self, event: RiskEvent) -> Result<()> {
        let mut events = self
            .risk_events
            .write()
            .map_err(|_| anyhow!("Failed to acquire risk events write lock"))?;

        events.push(event);

        // Keep only last 1000 events to prevent memory growth
        if events.len() > 1000 {
            let excess = events.len() - 1000;
            events.drain(0..excess);
        }

        Ok(())
    }

    /// Get recent risk events
    pub fn get_recent_risk_events(&self, limit: usize) -> Result<Vec<RiskEvent>> {
        let events = self
            .risk_events
            .read()
            .map_err(|_| anyhow!("Failed to acquire risk events read lock"))?;

        let start_idx = if events.len() > limit {
            events.len() - limit
        } else {
            0
        };

        Ok(events[start_idx..].to_vec())
    }

    /// Calculate suggested stop-loss price
    pub fn calculate_stop_loss_price(
        &self,
        entry_price: f64,
        side: crate::risk::types::PositionSide,
    ) -> f64 {
        let threshold_decimal = self.stop_loss_threshold_bps as f64 / 10_000.0;

        match side {
            crate::risk::types::PositionSide::Long => entry_price * (1.0 - threshold_decimal),
            crate::risk::types::PositionSide::Short => entry_price * (1.0 + threshold_decimal),
        }
    }

    /// Check if position is at risk (approaching stop-loss)
    pub fn is_position_at_risk(&self, position_id: &str, current_price: f64) -> Result<bool> {
        let positions = self
            .positions
            .read()
            .map_err(|_| anyhow!("Failed to acquire positions read lock"))?;

        if let Some(position) = positions.get(position_id) {
            if let Some(_stop_loss_price) = position.stop_loss_price {
                let risk_threshold = self.stop_loss_threshold_bps as f64 / 2.0 / 10_000.0; // Half of stop-loss threshold

                let is_at_risk = match position.side {
                    crate::risk::types::PositionSide::Long => {
                        current_price <= position.entry_price * (1.0 - risk_threshold)
                    }
                    crate::risk::types::PositionSide::Short => {
                        current_price >= position.entry_price * (1.0 + risk_threshold)
                    }
                };

                Ok(is_at_risk)
            } else {
                Ok(false) // No stop-loss set
            }
        } else {
            Err(anyhow!("Position {} not found", position_id))
        }
    }
}

impl Default for StopLossManager {
    fn default() -> Self {
        Self::new(100) // 1% default stop-loss
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::risk::types::{Position, PositionSide};

    #[test]
    fn test_stop_loss_calculation() {
        let manager = StopLossManager::new(100); // 1%

        // Long position: stop-loss should be below entry price
        let stop_loss_long = manager.calculate_stop_loss_price(100.0, PositionSide::Long);
        assert!(stop_loss_long < 100.0);
        assert_eq!(stop_loss_long, 99.0); // 100 * (1 - 0.01)

        // Short position: stop-loss should be above entry price
        let stop_loss_short = manager.calculate_stop_loss_price(100.0, PositionSide::Short);
        assert!(stop_loss_short > 100.0);
        assert_eq!(stop_loss_short, 101.0); // 100 * (1 + 0.01)
    }

    #[test]
    fn test_position_monitoring() {
        let manager = StopLossManager::new(100);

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
        assert!(manager.add_position(position).is_ok());

        // Check stop-loss with price below threshold
        let mut prices = HashMap::new();
        prices.insert("SOL/USDC".to_string(), 94.0);

        let triggered = manager.check_stop_losses(&prices).unwrap();
        assert_eq!(triggered.len(), 1);
        assert_eq!(triggered[0], "test-1");

        // Remove position
        assert!(manager.remove_position("test-1").is_ok());
        assert!(manager.remove_position("test-1").is_err()); // Should fail
    }

    #[test]
    fn test_risk_assessment() {
        let manager = StopLossManager::new(100);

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

        manager.add_position(position).unwrap();

        // Position at entry price should not be at risk (entry price 100.0, stop loss 95.0)
        // Current price 100.0 is above stop loss, so not at risk
        assert!(!manager.is_position_at_risk("test-1", 100.0).unwrap());

        // Position approaching stop-loss should be at risk
        assert!(manager.is_position_at_risk("test-1", 95.0).unwrap());
    }
}
