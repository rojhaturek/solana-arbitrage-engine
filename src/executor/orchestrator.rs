use anyhow::{anyhow, Context, Result};
use solana_sdk::{commitment_config::CommitmentConfig, signature::Signature};
use std::sync::Arc;
use std::time::Instant;
use tracing::{debug, info};

use crate::dex::{traits::DexConnector, types::RouteStep};
use crate::executor::{
    builder::TransactionBuilder,
    publisher::TransactionPublisher,
    simulator::TransactionSimulator,
    types::{BuiltTx, ExecutionContext, PublishResult, SimulationReport},
};
use crate::metrics::Metrics;
use crate::utils::rpc::{HttpRpcPool, RpcClient};

/// Orchestrates the complete execution pipeline: build → simulate → publish → confirm
pub struct ExecutionOrchestrator {
    builder: Arc<TransactionBuilder>,
    simulator: TransactionSimulator,
    publisher: TransactionPublisher,
    metrics: Arc<Metrics>,
    max_execution_time_ms: u64,
    max_slippage_bps: u16,
}

impl ExecutionOrchestrator {
    pub fn new(
        rpc_client: Box<dyn RpcClient>,
        rpc_pool: Arc<HttpRpcPool>,
        payer: solana_sdk::pubkey::Pubkey,
        recent_blockhash: solana_sdk::hash::Hash,
        metrics: Arc<Metrics>,
    ) -> Self {
        Self {
            builder: Arc::new(TransactionBuilder::new(payer, recent_blockhash)),
            simulator: TransactionSimulator::new(rpc_client),
            publisher: TransactionPublisher::new(rpc_pool),
            metrics,
            max_execution_time_ms: 5_000, // 5 seconds max execution
            max_slippage_bps: 200,        // 2% max slippage
        }
    }

    /// Execute complete arbitrage pipeline
    pub async fn execute_arbitrage(
        &self,
        route_steps: Vec<RouteStep>,
        dex_connectors: &[Arc<dyn DexConnector>],
        context: &ExecutionContext,
    ) -> Result<ExecutionResult> {
        let start_time = Instant::now();
        info!(
            "Starting arbitrage execution with {} steps",
            route_steps.len()
        );

        // Step 1: Build transaction
        let build_start = Instant::now();
        let built_tx = self
            .build_transaction(route_steps, dex_connectors, context)
            .await
            .context("Failed to build transaction")?;
        let build_duration = build_start.elapsed().as_secs_f64();
        self.metrics.record_transaction_built(build_duration);

        // Step 2: Simulate with dynamic fee adjustment
        let sim_start = Instant::now();
        let (simulation_report, final_fee) = self
            .simulate_with_fee_optimization(&built_tx)
            .await
            .context("Failed to simulate transaction")?;
        let sim_duration = sim_start.elapsed().as_secs_f64();
        self.metrics.record_transaction_simulated(
            sim_duration,
            simulation_report.consumed_cu,
            final_fee,
            simulation_report.slippage_bps,
        );

        // Check slippage limits
        if simulation_report.slippage_bps > self.max_slippage_bps {
            return Err(anyhow!(
                "Slippage {} bps exceeds limit {} bps",
                simulation_report.slippage_bps,
                self.max_slippage_bps
            ));
        }

        // Step 3: Publish transaction
        let pub_start = Instant::now();
        let publish_result = self
            .publish_transaction(&built_tx, context)
            .await
            .context("Failed to publish transaction")?;
        let pub_duration = pub_start.elapsed().as_secs_f64();
        self.metrics.record_transaction_published(pub_duration);

        // Step 4: Confirm transaction
        let conf_start = Instant::now();
        let confirmed = self
            .confirm_transaction(&publish_result.signature)
            .await
            .context("Failed to confirm transaction")?;
        let conf_duration = conf_start.elapsed().as_secs_f64();
        self.metrics.record_transaction_confirmed(conf_duration);

        let execution_time = start_time.elapsed();
        info!("Arbitrage execution completed in {:?}", execution_time);

        Ok(ExecutionResult {
            signature: publish_result.signature,
            slot: publish_result.slot,
            confirmed,
            execution_time_ms: execution_time.as_millis() as u64,
            simulation_report: simulation_report.clone(),
            final_priority_fee: final_fee,
            slippage_bps: simulation_report.slippage_bps,
        })
    }

    /// Build transaction from route steps
    async fn build_transaction(
        &self,
        route_steps: Vec<RouteStep>,
        _dex_connectors: &[Arc<dyn DexConnector>],
        _context: &ExecutionContext,
    ) -> Result<BuiltTx> {
        debug!(
            "Building transaction with {} route steps",
            route_steps.len()
        );

        let limits = crate::executor::types::TransactionLimits::default();

        (*self.builder)
            .clone()
            .build_from_route(&route_steps, &limits)
    }

    /// Simulate transaction with dynamic fee optimization
    async fn simulate_with_fee_optimization(
        &self,
        built_tx: &BuiltTx,
    ) -> Result<(SimulationReport, u64)> {
        debug!("Simulating transaction with dynamic fee optimization");

        let strategy = crate::executor::types::PriorityFeeStrategy::Dynamic {
            base_lamports_per_cu: 1_000,
            max_lamports_per_cu: 10_000,
            adjustment_factor: 1.5,
        };

        self.simulator
            .simulate_with_dynamic_fee(built_tx.clone(), strategy)
            .await
    }

    /// Publish transaction with retry logic
    async fn publish_transaction(
        &self,
        built_tx: &BuiltTx,
        context: &ExecutionContext,
    ) -> Result<PublishResult> {
        debug!("Publishing transaction");

        self.publisher
            .publish_with_retry(built_tx.clone(), context)
            .await
    }

    /// Confirm transaction on-chain
    async fn confirm_transaction(&self, signature: &Signature) -> Result<bool> {
        debug!("Confirming transaction: {}", signature);

        self.publisher
            .confirm_transaction(signature, CommitmentConfig::confirmed())
            .await
    }

    /// Check if transaction is already confirmed (idempotency)
    pub fn is_transaction_confirmed(&self, signature: &Signature) -> bool {
        self.publisher.is_signature_confirmed(signature)
    }

    /// Get execution statistics
    pub fn get_execution_stats(&self) -> ExecutionStats {
        ExecutionStats {
            max_execution_time_ms: self.max_execution_time_ms,
            max_slippage_bps: self.max_slippage_bps,
        }
    }
}

/// Result of arbitrage execution
#[derive(Debug, Clone)]
pub struct ExecutionResult {
    pub signature: Signature,
    pub slot: u64,
    pub confirmed: bool,
    pub execution_time_ms: u64,
    pub simulation_report: SimulationReport,
    pub final_priority_fee: u64,
    pub slippage_bps: u16,
}

/// Execution statistics
#[derive(Debug, Clone)]
pub struct ExecutionStats {
    pub max_execution_time_ms: u64,
    pub max_slippage_bps: u16,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::utils::rpc::HttpRpcPool;

    struct MockRpcClient;

    #[async_trait::async_trait]
    impl crate::utils::rpc::RpcClient for MockRpcClient {
        async fn get_latest_blockhash(&self) -> anyhow::Result<String> {
            Ok("11111111111111111111111111111111".to_string())
        }

        async fn simulate_transaction(
            &self,
            _tx_base64: &str,
        ) -> anyhow::Result<crate::utils::rpc::SimulationResult> {
            Ok(crate::utils::rpc::SimulationResult {
                success: true,
                compute_units_consumed: 100_000,
                logs: vec!["Program log: Simulation successful".to_string()],
                error: None,
            })
        }

        async fn send_transaction(&self, _tx_base64: &str) -> anyhow::Result<String> {
            Ok("5VERv8NMvzbJMEkV8xnrLkEaWRtSz9CosKDYjCJjBRnbJLgp8uirBgmQpjKhoR4tjF3ZpRzrFmBV6UjKdiSZkQUW".to_string())
        }

        async fn get_account_info(&self, _pubkey: &str) -> anyhow::Result<serde_json::Value> {
            Ok(serde_json::json!({
                "data": ["", "base64"],
                "executable": false,
                "lamports": 1000000000,
                "owner": "11111111111111111111111111111111",
                "rentEpoch": 0
            }))
        }

        async fn send_transaction_race(&self, _tx_base64: &str) -> anyhow::Result<String> {
            Ok("5VERv8NMvzbJMEkV8xnrLkEaWRtSz9CosKDYjCJjBRnbJLgp8uirBgmQpjKhoR4tjF3ZpRzrFmBV6UjKdiSZkQUW".to_string())
        }

        async fn send_transaction_with_fresh_blockhash(
            &self,
            _tx_base64: &str,
        ) -> anyhow::Result<String> {
            Ok("5VERv8NMvzbJMEkV8xnrLkEaWRtSz9CosKDYjCJjBRnbJLgp8uirBgmQpjKhoR4tjF3ZpRzrFmBV6UjKdiSZkQUW".to_string())
        }
    }

    #[tokio::test]
    async fn test_execution_orchestrator_creation() {
        let rpc_pool = Arc::new(
            HttpRpcPool::new(
                vec!["https://api.mainnet-beta.solana.com".to_string()],
                std::time::Duration::from_secs(5),
                10,
                10,
                Vec::new(),
            )
            .unwrap(),
        );
        let payer = solana_sdk::pubkey::Pubkey::new_unique();
        let recent_blockhash = solana_sdk::hash::Hash::new_unique();
        let metrics = Arc::new(crate::metrics::Metrics::new().unwrap());
        let orchestrator = ExecutionOrchestrator::new(
            Box::new(MockRpcClient),
            rpc_pool,
            payer,
            recent_blockhash,
            metrics,
        );

        let stats = orchestrator.get_execution_stats();
        assert_eq!(stats.max_execution_time_ms, 5_000);
        assert_eq!(stats.max_slippage_bps, 200);
    }

    #[tokio::test]
    async fn test_idempotency_check() {
        let rpc_pool = Arc::new(
            HttpRpcPool::new(
                vec!["https://api.mainnet-beta.solana.com".to_string()],
                std::time::Duration::from_secs(5),
                10,
                10,
                Vec::new(),
            )
            .unwrap(),
        );
        let payer = solana_sdk::pubkey::Pubkey::new_unique();
        let recent_blockhash = solana_sdk::hash::Hash::new_unique();
        let metrics = Arc::new(crate::metrics::Metrics::new().unwrap());
        let orchestrator = ExecutionOrchestrator::new(
            Box::new(MockRpcClient),
            rpc_pool,
            payer,
            recent_blockhash,
            metrics,
        );

        let signature = Signature::new_unique();
        assert!(!orchestrator.is_transaction_confirmed(&signature));
    }
}
