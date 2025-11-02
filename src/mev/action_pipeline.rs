#![forbid(unsafe_code)]

use std::sync::Arc;

use anyhow::{anyhow, Result};
use solana_sdk::instruction::Instruction;
use solana_sdk::{compute_budget, pubkey::Pubkey};
use tracing::debug;

use crate::dex::traits::{DexConnector, QuoteResponse, SwapRequest};
use crate::dex::types::DexSource;

#[derive(Debug, Clone)]
pub struct ActionPipelineResult {
    pub instructions: Vec<Instruction>,
    pub quotes: Vec<QuoteResponse>,
    pub leg_sources: Vec<DexSource>,
}

pub struct ActionPipeline {
    payer: Pubkey,
}

impl ActionPipeline {
    pub fn new(payer: Pubkey) -> Self {
        Self { payer }
    }

    /// Builds a two-leg arbitrage action pipeline (A -> B -> C) that can be sandwiched
    /// between flash borrow and flash repay instructions.
    pub async fn build_two_leg_arbitrage(
        &self,
        first_connector: Arc<dyn DexConnector>,
        second_connector: Arc<dyn DexConnector>,
        first_quote: QuoteResponse,
        second_quote: QuoteResponse,
        slippage_bps: u32,
    ) -> Result<ActionPipelineResult> {
        let leg1_plan = self
            .native_swap_plan(first_connector.clone(), first_quote.clone(), slippage_bps)
            .await?;
        let leg2_plan = self
            .native_swap_plan(second_connector.clone(), second_quote.clone(), slippage_bps)
            .await?;

        let mut instructions =
            Vec::with_capacity(leg1_plan.instructions.len() + leg2_plan.instructions.len());
        instructions.extend(leg1_plan.instructions);
        instructions.extend(leg2_plan.instructions);

        Ok(ActionPipelineResult {
            instructions,
            quotes: vec![first_quote, second_quote],
            leg_sources: vec![first_connector.source(), second_connector.source()],
        })
    }

    async fn native_swap_plan(
        &self,
        connector: Arc<dyn DexConnector>,
        quote: QuoteResponse,
        slippage_bps: u32,
    ) -> Result<NativePlan> {
        let swap_req = SwapRequest {
            quote_response: quote,
            user_public_key: self.payer.to_string(),
            compute_unit_price: None,
            prioritization_fee_lamports: None,
            slippage_bps: Some(slippage_bps),
        };

        let plan = connector
            .swap_plan(swap_req.clone())
            .await
            .map_err(|err| anyhow!("{:?} swap_plan could not be prepared: {err}", connector.source()))?;

        if plan.payer != self.payer {
            return Err(anyhow!(
                "{:?} swap_plan payer {} did not match expected {}",
                connector.source(),
                plan.payer,
                self.payer
            ));
        }

        debug!(
            source = ?connector.source(),
            instruction_count = plan.instructions.len(),
            "Action pipeline local swap plan prepared"
        );

        Ok(NativePlan {
            instructions: strip_compute_budget(plan.instructions),
        })
    }
}

#[derive(Debug, Clone)]
struct NativePlan {
    instructions: Vec<Instruction>,
}

fn strip_compute_budget(instructions: Vec<Instruction>) -> Vec<Instruction> {
    instructions
        .into_iter()
        .filter(|ix| ix.program_id != compute_budget::id())
        .collect()
}
