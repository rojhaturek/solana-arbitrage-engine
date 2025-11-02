#![forbid(unsafe_code)]

use crate::dex::types::RouteStep;
use solana_sdk::{
    commitment_config::CommitmentConfig,
    message::Message,
    signature::{Keypair, Signature},
};
use std::sync::Arc;

/// Built transaction with metadata
#[derive(Debug, Clone)]
pub struct BuiltTx {
    pub message: Message,
    pub signers: Vec<Arc<Keypair>>,
    pub expected_cu: Option<u32>,
    pub priority_fee_lamports: u64,
    pub route_steps: Vec<RouteStep>,
}

/// Transaction publish result
#[derive(Debug, Clone)]
pub struct PublishResult {
    pub signature: Signature,
    pub slot: u64,
    pub confirmed: bool,
    pub confirmation_time_ms: Option<u64>,
}

/// Simulation report with detailed analysis
#[derive(Debug, Clone)]
pub struct SimulationReport {
    pub success: bool,
    pub consumed_cu: u32,
    pub logs: Vec<String>,
    pub error: Option<SimulationError>,
    pub accounts_created: u32,
    pub accounts_modified: u32,
    pub simulation_time_ms: u64,
    pub slippage_bps: u16,
}

/// Simulation error classification
#[derive(Debug, Clone)]
pub enum SimulationError {
    InsufficientFunds,
    InsufficientLiquidity,
    SlippageExceeded,
    InvalidAccount,
    ProgramError(String),
    Timeout,
    NetworkError(String),
    Other(String),
}

/// Priority fee strategy
#[derive(Debug, Clone)]
pub enum PriorityFeeStrategy {
    Fixed(u64),
    Dynamic {
        base_lamports_per_cu: u64,
        max_lamports_per_cu: u64,
        adjustment_factor: f64,
    },
    Aggressive {
        target_slot_latency_ms: u64,
        max_lamports_per_cu: u64,
    },
}

/// Transaction execution context
#[derive(Debug, Clone)]
pub struct ExecutionContext {
    pub recent_blockhash: solana_sdk::hash::Hash,
    pub slot: u64,
    pub commitment: CommitmentConfig,
    pub priority_fee_strategy: PriorityFeeStrategy,
    pub max_retries: u32,
    pub timeout_ms: u64,
}

/// Execution metrics
#[derive(Debug, Clone, Default)]
pub struct ExecutionMetrics {
    pub total_executions: u64,
    pub successful_executions: u64,
    pub failed_executions: u64,
    pub average_simulation_time_ms: f64,
    pub average_confirmation_time_ms: f64,
    pub average_priority_fee_lamports: f64,
    pub average_cu_consumed: f64,
}

impl ExecutionMetrics {
    pub fn success_rate(&self) -> f64 {
        if self.total_executions == 0 {
            0.0
        } else {
            self.successful_executions as f64 / self.total_executions as f64
        }
    }
}

/// Signature cache for idempotency
#[derive(Debug, Clone)]
pub struct SignatureCache {
    pub signature: Signature,
    pub timestamp: u64,
    pub confirmed: bool,
    pub slot: Option<u64>,
}

/// Transaction size limits
#[derive(Debug, Clone)]
pub struct TransactionLimits {
    pub max_size_bytes: usize,
    pub max_cu_limit: u32,
    pub max_accounts: u8,
    pub max_instructions: u8,
}

impl Default for TransactionLimits {
    fn default() -> Self {
        Self {
            max_size_bytes: 1232,    // Solana transaction size limit
            max_cu_limit: 1_400_000, // Conservative CU limit
            max_accounts: 64,
            max_instructions: 64,
        }
    }
}

/// Route execution plan
#[derive(Debug, Clone)]
pub struct RouteExecutionPlan {
    pub steps: Vec<RouteStep>,
    pub estimated_cu: u32,
    pub estimated_fee_lamports: u64,
    pub estimated_slippage_bps: u32,
    pub split_required: bool,
    pub split_points: Vec<usize>,
}

impl RouteExecutionPlan {
    pub fn new(steps: Vec<RouteStep>) -> Self {
        let estimated_cu = steps.len() as u32 * 50_000; // Rough estimate
        let estimated_fee_lamports = steps.len() as u64 * 5_000; // Rough estimate

        Self {
            steps,
            estimated_cu,
            estimated_fee_lamports,
            estimated_slippage_bps: 50, // Default 0.5%
            split_required: false,
            split_points: Vec::new(),
        }
    }

    pub fn check_limits(&mut self, limits: &TransactionLimits) -> bool {
        // Check CU limit
        if self.estimated_cu > limits.max_cu_limit {
            self.split_required = true;
            return false;
        }

        // Check instruction count
        if self.steps.len() > limits.max_instructions as usize {
            self.split_required = true;
            return false;
        }

        // Check account count (rough estimate)
        let estimated_accounts = self.steps.len() * 3; // Each step typically uses 3 accounts
        if estimated_accounts > limits.max_accounts as usize {
            self.split_required = true;
            return false;
        }

        true
    }

    pub fn split_at(&mut self, split_point: usize) -> RouteExecutionPlan {
        let second_half = self.steps.split_off(split_point);
        let first_half = std::mem::replace(&mut self.steps, second_half);

        RouteExecutionPlan::new(first_half)
    }
}
