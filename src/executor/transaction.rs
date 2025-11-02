#![forbid(unsafe_code)]

use anyhow::{Context, Result};
use solana_sdk::{
    compute_budget::ComputeBudgetInstruction,
    hash::Hash,
    instruction::Instruction,
    message::{v0::Message, VersionedMessage},
    pubkey::Pubkey,
    transaction::VersionedTransaction,
};

#[derive(Debug, Clone)]
pub struct BuiltTransaction {
    pub message: Vec<u8>,
    pub priority_fee_microlamports: u64,
}

pub struct TransactionBuilder {
    instructions: Vec<Instruction>,
    compute_unit_limit: Option<u32>,
    compute_unit_price: Option<u64>,
    priority_fee_lamports: Option<u64>,
}

impl TransactionBuilder {
    pub fn new() -> Self {
        Self {
            instructions: Vec::new(),
            compute_unit_limit: None,
            compute_unit_price: None,
            priority_fee_lamports: None,
        }
    }

    pub fn with_compute_budget(mut self, cu: u32) -> Self {
        self.compute_unit_limit = Some(cu);
        self
    }

    pub fn with_priority_fee(mut self, microlamports: u64) -> Self {
        self.priority_fee_lamports = Some(microlamports);
        self
    }

    pub fn with_compute_unit_price(mut self, microlamports: u64) -> Self {
        self.compute_unit_price = Some(microlamports);
        self
    }

    pub fn add_instruction(mut self, instruction: Instruction) -> Self {
        self.instructions.push(instruction);
        self
    }

    pub fn build(self) -> Result<BuiltTransaction> {
        let mut instructions = Vec::new();

        // Append ComputeBudget instructions if configured.
        if let Some(cu_limit) = self.compute_unit_limit {
            instructions.push(ComputeBudgetInstruction::set_compute_unit_limit(cu_limit));
        }
        if let Some(cu_price) = self.compute_unit_price {
            instructions.push(ComputeBudgetInstruction::set_compute_unit_price(cu_price));
        }

        // Append the remaining instructions.
        instructions.extend(self.instructions);

        // Build the message (placeholder payer/blockhash for now).
        let message = VersionedMessage::V0(
            Message::try_compile(
                &Pubkey::default(), // payer (placeholder)
                &instructions,
                &[],             // address lookup tables
                Hash::default(), // recent blockhash (placeholder)
            )
            .context("message compile failed")?,
        );

        // Serialize the transaction (unsigned at this stage).
        let transaction = VersionedTransaction {
            message,
            signatures: vec![], // not signed yet
        };

        let serialized =
            bincode::serialize(&transaction).context("transaction serialize failed")?;

        Ok(BuiltTransaction {
            message: serialized,
            priority_fee_microlamports: self.priority_fee_lamports.unwrap_or(0),
        })
    }
}

impl Default for TransactionBuilder {
    fn default() -> Self {
        Self::new()
    }
}
