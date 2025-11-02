#![forbid(unsafe_code)]

use anyhow::{anyhow, Context, Result};
use base64::{engine::general_purpose, Engine as _};
use std::time::Instant;
use tracing::{debug, warn};

use crate::executor::types::{BuiltTx, PriorityFeeStrategy, SimulationError, SimulationReport};
use crate::utils::rpc::{RpcClient, SimulationResult};

/// Transaction simulator with CU measurement and error classification
pub struct TransactionSimulator {
    rpc_client: Box<dyn RpcClient>,
}

impl TransactionSimulator {
    pub fn new(rpc_client: Box<dyn RpcClient>) -> Self {
        Self { rpc_client }
    }

    /// Simulate transaction and return detailed report
    pub async fn simulate(&self, built_tx: &BuiltTx) -> Result<SimulationReport> {
        let start_time = Instant::now();

        // Serialize transaction for simulation
        let tx_bytes =
            bincode::serialize(&built_tx.message).context("Failed to serialize transaction")?;
        let tx_base64 = general_purpose::STANDARD.encode(&tx_bytes);

        debug!(
            cu_limit = built_tx.expected_cu,
            priority_fee = built_tx.priority_fee_lamports,
            instruction_count = built_tx.message.instructions.len(),
            "Simulating transaction"
        );

        // Call RPC simulation
        let sim_result = self
            .rpc_client
            .simulate_transaction(&tx_base64)
            .await
            .context("RPC simulation failed")?;

        let simulation_time_ms = start_time.elapsed().as_millis() as u64;

        // Parse simulation result
        let report = self.parse_simulation_result(sim_result, simulation_time_ms)?;

        debug!(
            success = report.success,
            consumed_cu = report.consumed_cu,
            simulation_time_ms = report.simulation_time_ms,
            "Simulation completed"
        );

        Ok(report)
    }

    /// Parse RPC simulation result into detailed report
    fn parse_simulation_result(
        &self,
        result: SimulationResult,
        simulation_time_ms: u64,
    ) -> Result<SimulationReport> {
        let error = if result.success {
            None
        } else {
            Some(self.classify_simulation_error(&result.error))
        };

        Ok(SimulationReport {
            success: result.success,
            consumed_cu: result.compute_units_consumed as u32,
            logs: result.logs,
            error,
            accounts_created: 0,  // TODO: Parse from logs
            accounts_modified: 0, // TODO: Parse from logs
            simulation_time_ms,
            slippage_bps: 0, // TODO: Calculate from simulation logs
        })
    }

    /// Classify simulation error
    fn classify_simulation_error(&self, error: &Option<serde_json::Value>) -> SimulationError {
        let error_msg = match error {
            Some(msg) => msg.to_string().to_lowercase(),
            None => return SimulationError::Other("Unknown error".to_string()),
        };

        if error_msg.contains("insufficient funds") {
            SimulationError::InsufficientFunds
        } else if error_msg.contains("insufficient liquidity") {
            SimulationError::InsufficientLiquidity
        } else if error_msg.contains("slippage") {
            SimulationError::SlippageExceeded
        } else if error_msg.contains("invalid account") {
            SimulationError::InvalidAccount
        } else if error_msg.contains("timeout") {
            SimulationError::Timeout
        } else if error_msg.contains("network") {
            SimulationError::NetworkError(error_msg)
        } else if error_msg.contains("program error") {
            SimulationError::ProgramError(error_msg)
        } else {
            SimulationError::Other(error_msg)
        }
    }

    /// Simulate with dynamic priority fee adjustment
    pub async fn simulate_with_dynamic_fee(
        &self,
        mut built_tx: BuiltTx,
        strategy: PriorityFeeStrategy,
    ) -> Result<(SimulationReport, u64)> {
        let mut current_fee = match strategy {
            PriorityFeeStrategy::Fixed(fee) => {
                // Single simulation with fixed fee
                built_tx.priority_fee_lamports = fee;
                let report = self.simulate(&built_tx).await?;
                return Ok((report, fee));
            }
            PriorityFeeStrategy::Dynamic {
                base_lamports_per_cu,
                ..
            } => base_lamports_per_cu,
            PriorityFeeStrategy::Aggressive {
                max_lamports_per_cu,
                ..
            } => max_lamports_per_cu,
        };

        let mut best_report = None;
        let mut best_fee = current_fee;

        // Try different priority fees
        for attempt in 0..3 {
            built_tx.priority_fee_lamports = current_fee;

            match self.simulate(&built_tx).await {
                Ok(report) => {
                    if report.success {
                        best_report = Some(report);
                        best_fee = current_fee;
                        break;
                    } else {
                        // Increase fee for next attempt
                        current_fee = (current_fee * 2).min(match strategy {
                            PriorityFeeStrategy::Dynamic {
                                max_lamports_per_cu,
                                ..
                            } => max_lamports_per_cu,
                            PriorityFeeStrategy::Aggressive {
                                max_lamports_per_cu,
                                ..
                            } => max_lamports_per_cu,
                            _ => current_fee * 4,
                        });
                    }
                }
                Err(e) => {
                    warn!(attempt, error = %e, "Simulation attempt failed");
                    if attempt == 2 {
                        return Err(e);
                    }
                }
            }
        }

        match best_report {
            Some(report) => Ok((report, best_fee)),
            None => Err(anyhow!("All simulation attempts failed")),
        }
    }

    /// Estimate optimal CU limit based on simulation
    pub fn estimate_optimal_cu_limit(&self, report: &SimulationReport) -> u32 {
        if report.success {
            // Add 20% safety margin
            (report.consumed_cu as f64 * 1.2) as u32
        } else {
            // Use default if simulation failed
            200_000
        }
    }

    /// Check if transaction is likely to succeed
    pub fn is_likely_to_succeed(&self, report: &SimulationReport) -> bool {
        report.success
            && report.consumed_cu < 1_000_000 // Reasonable CU usage
            && report.simulation_time_ms < 1_000 // Fast simulation
    }
}

/// Dynamic priority fee manager
pub struct PriorityFeeManager {
    base_fee: u64,
    max_fee: u64,
    adjustment_factor: f64,
    recent_success_rate: f64,
    recent_latency_ms: f64,
}

impl PriorityFeeManager {
    pub fn new(base_fee: u64, max_fee: u64) -> Self {
        Self {
            base_fee,
            max_fee,
            adjustment_factor: 1.1, // 10% increase per adjustment
            recent_success_rate: 1.0,
            recent_latency_ms: 500.0,
        }
    }

    /// Update fee based on recent performance
    pub fn update_fee(&mut self, success: bool, latency_ms: u64) {
        // Update success rate (exponential moving average)
        self.recent_success_rate = 0.9 * self.recent_success_rate + 0.1 * (success as u8 as f64);

        // Update latency (exponential moving average)
        self.recent_latency_ms = 0.9 * self.recent_latency_ms + 0.1 * (latency_ms as f64);

        // Adjust fee based on performance
        if self.recent_success_rate < 0.8 {
            // Low success rate, increase fee
            self.base_fee = (self.base_fee as f64 * self.adjustment_factor) as u64;
        } else if self.recent_success_rate > 0.95 && self.recent_latency_ms < 200.0 {
            // High success rate and low latency, decrease fee
            self.base_fee = (self.base_fee as f64 / self.adjustment_factor) as u64;
        }

        // Clamp to limits
        self.base_fee = self.base_fee.max(1_000).min(self.max_fee);
    }

    /// Get current recommended fee
    pub fn get_current_fee(&self) -> u64 {
        self.base_fee
    }

    /// Get success rate
    pub fn get_success_rate(&self) -> f64 {
        self.recent_success_rate
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::executor::types::PriorityFeeStrategy;

    #[test]
    fn test_priority_fee_manager() {
        let mut manager = PriorityFeeManager::new(1_000, 10_000);

        // Test fee adjustment
        manager.update_fee(true, 100);
        assert!(manager.get_success_rate() > 0.9);

        manager.update_fee(false, 1000);
        assert!(manager.get_success_rate() < 1.0);
    }

    #[test]
    fn test_priority_fee_strategy() {
        let strategy = PriorityFeeStrategy::Dynamic {
            base_lamports_per_cu: 1_000,
            max_lamports_per_cu: 5_000,
            adjustment_factor: 1.2,
        };

        match strategy {
            PriorityFeeStrategy::Dynamic {
                base_lamports_per_cu,
                max_lamports_per_cu,
                ..
            } => {
                assert_eq!(base_lamports_per_cu, 1_000);
                assert_eq!(max_lamports_per_cu, 5_000);
            }
            _ => panic!("Expected Dynamic strategy"),
        }
    }
}
