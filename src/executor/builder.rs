#![forbid(unsafe_code)]

use crate::dex::types::RouteStep;
use crate::executor::types::{BuiltTx, RouteExecutionPlan, TransactionLimits};
use anyhow::{anyhow, Result};
use solana_sdk::{
    compute_budget::ComputeBudgetInstruction, hash::Hash, instruction::Instruction,
    message::Message, pubkey::Pubkey, signature::Keypair,
};
use std::sync::Arc;

/// Transaction builder with ComputeBudget and PriorityFee
#[derive(Clone)]
pub struct TransactionBuilder {
    instructions: Vec<Instruction>,
    signers: Vec<Arc<Keypair>>,
    cu_limit: u32,
    priority_fee_lamports: u64,
    payer: Pubkey,
    recent_blockhash: Hash,
}

impl TransactionBuilder {
    pub fn new(payer: Pubkey, recent_blockhash: Hash) -> Self {
        Self {
            instructions: Vec::new(),
            signers: Vec::new(),
            cu_limit: 200_000,            // Default CU limit
            priority_fee_lamports: 1_000, // Default priority fee
            payer,
            recent_blockhash,
        }
    }

    /// Set compute unit limit
    pub fn with_compute_unit_limit(mut self, cu_limit: u32) -> Self {
        self.cu_limit = cu_limit;
        self
    }

    /// Set priority fee in lamports per CU
    pub fn with_priority_fee(mut self, lamports_per_cu: u64) -> Self {
        self.priority_fee_lamports = lamports_per_cu;
        self
    }

    /// Add instruction
    pub fn add_instruction(mut self, instruction: Instruction) -> Self {
        self.instructions.push(instruction);
        self
    }

    /// Add signer
    pub fn add_signer(mut self, signer: Keypair) -> Self {
        self.signers.push(Arc::new(signer));
        self
    }

    /// Build transaction from route steps
    pub fn build_from_route(
        mut self,
        route_steps: &[RouteStep],
        limits: &TransactionLimits,
    ) -> Result<BuiltTx> {
        let mut plan = RouteExecutionPlan::new(route_steps.to_vec());

        // Check if splitting is required
        if !plan.check_limits(limits) {
            return Err(anyhow!(
                "Route exceeds transaction limits and requires splitting"
            ));
        }

        // Add ComputeBudget instructions first
        self.instructions.insert(
            0,
            ComputeBudgetInstruction::set_compute_unit_limit(self.cu_limit),
        );
        self.instructions.insert(
            1,
            ComputeBudgetInstruction::set_compute_unit_price(self.priority_fee_lamports),
        );

        // Add route-specific instructions
        for step in route_steps {
            let instruction = self.create_swap_instruction(step)?;
            self.instructions.push(instruction);
        }

        // Build message
        let message = Message::new_with_blockhash(
            &self.instructions,
            Some(&self.payer),
            &self.recent_blockhash,
        );

        Ok(BuiltTx {
            message,
            signers: self.signers,
            expected_cu: Some(self.cu_limit),
            priority_fee_lamports: self.priority_fee_lamports,
            route_steps: route_steps.to_vec(),
        })
    }

    /// Create swap instruction for a route step
    fn create_swap_instruction(&self, step: &RouteStep) -> Result<Instruction> {
        match step.dex {
            crate::dex::types::DexSource::Jupiter => {
                // Jupiter swap instruction (placeholder)
                Ok(Instruction {
                    program_id: Pubkey::default(), // TODO: Jupiter program ID
                    accounts: vec![],
                    data: vec![],
                })
            }
            crate::dex::types::DexSource::Raydium => {
                // Raydium swap instruction - will be created by RaydiumConnector
                Ok(Instruction {
                    program_id: Pubkey::default(), // Will be set by connector
                    accounts: vec![],
                    data: vec![],
                })
            }
            crate::dex::types::DexSource::Orca => {
                // Orca swap instruction - will be created by OrcaConnector
                Ok(Instruction {
                    program_id: Pubkey::default(), // Will be set by connector
                    accounts: vec![],
                    data: vec![],
                })
            }
            crate::dex::types::DexSource::LocalAmm => {
                // Local AMM instruction (placeholder)
                Ok(Instruction {
                    program_id: Pubkey::default(), // TODO: Local AMM program ID
                    accounts: vec![],
                    data: vec![],
                })
            }
        }
    }

    /// Build simple transaction
    pub fn build(self) -> Result<BuiltTx> {
        // Add ComputeBudget instructions
        let mut instructions = vec![
            ComputeBudgetInstruction::set_compute_unit_limit(self.cu_limit),
            ComputeBudgetInstruction::set_compute_unit_price(self.priority_fee_lamports),
        ];
        instructions.extend(self.instructions);

        // Build message
        let message =
            Message::new_with_blockhash(&instructions, Some(&self.payer), &self.recent_blockhash);

        Ok(BuiltTx {
            message,
            signers: self.signers,
            expected_cu: Some(self.cu_limit),
            priority_fee_lamports: self.priority_fee_lamports,
            route_steps: Vec::new(),
        })
    }
}

/// Helper function to create transaction with budget and fee
pub fn with_budget_and_fee(
    instructions: Vec<Instruction>,
    cu_limit: u32,
    lamports_per_cu: u64,
) -> Vec<Instruction> {
    let mut out = Vec::with_capacity(instructions.len() + 2);
    out.push(ComputeBudgetInstruction::set_compute_unit_limit(cu_limit));
    out.push(ComputeBudgetInstruction::set_compute_unit_price(
        lamports_per_cu,
    ));
    out.extend(instructions);
    out
}

/// Build transaction from route steps with automatic splitting
pub fn build_transaction_with_splitting(
    route_steps: &[RouteStep],
    payer: Pubkey,
    recent_blockhash: Hash,
    limits: &TransactionLimits,
    cu_limit: u32,
    priority_fee_lamports: u64,
) -> Result<Vec<BuiltTx>> {
    let mut transactions = Vec::new();
    let mut remaining_steps = route_steps.to_vec();

    while !remaining_steps.is_empty() {
        let mut plan = RouteExecutionPlan::new(remaining_steps.clone());

        if plan.check_limits(limits) {
            // Can fit in single transaction
            let builder = TransactionBuilder::new(payer, recent_blockhash)
                .with_compute_unit_limit(cu_limit)
                .with_priority_fee(priority_fee_lamports);

            let tx = builder.build_from_route(&remaining_steps, limits)?;
            transactions.push(tx);
            break;
        } else {
            // Need to split
            let split_point = remaining_steps.len() / 2;
            let first_half = remaining_steps.split_off(split_point);

            let builder = TransactionBuilder::new(payer, recent_blockhash)
                .with_compute_unit_limit(cu_limit)
                .with_priority_fee(priority_fee_lamports);

            let tx = builder.build_from_route(&first_half, limits)?;
            transactions.push(tx);
        }
    }

    Ok(transactions)
}

#[cfg(test)]
mod tests {
    use super::*;
    use solana_sdk::hash::Hash;

    #[test]
    fn test_transaction_builder() {
        let payer = Pubkey::new_unique();
        let recent_blockhash = Hash::new_unique();

        let builder = TransactionBuilder::new(payer, recent_blockhash)
            .with_compute_unit_limit(100_000)
            .with_priority_fee(2_000);

        let built_tx = builder.build().unwrap();

        assert_eq!(built_tx.expected_cu, Some(100_000));
        assert_eq!(built_tx.priority_fee_lamports, 2_000);
    }

    #[test]
    fn test_with_budget_and_fee() {
        let instructions = vec![Instruction {
            program_id: Pubkey::new_unique(),
            accounts: vec![],
            data: vec![1, 2, 3],
        }];

        let result = with_budget_and_fee(instructions, 50_000, 1_500);

        assert_eq!(result.len(), 3); // 2 ComputeBudget + 1 original
    }
}
