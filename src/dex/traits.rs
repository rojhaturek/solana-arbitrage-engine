#![forbid(unsafe_code)]

use super::types::{DexSource, NativeSwapPlan};
use anyhow::{anyhow, Result};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QuoteRequest {
    pub input_mint: String,
    pub output_mint: String,
    pub amount_in_base_units: u128,
    pub max_slippage_bps: u32,
    pub max_accounts: Option<u32>,
    pub only_direct_routes: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QuoteResponse {
    pub input_mint: String,
    pub output_mint: String,
    pub amount_in_base_units: u128,
    pub amount_out_base_units: u128,
    pub price_impact_bps: u32,
    pub fees_total_bps: u32,
    pub source: DexSource,
    pub route_plan: Option<Vec<crate::dex::types::RoutePlan>>, // Optional Jupiter route plan
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SwapRequest {
    pub quote_response: QuoteResponse,
    pub user_public_key: String,
    pub compute_unit_price: Option<u64>,
    pub prioritization_fee_lamports: Option<u64>,
    pub slippage_bps: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SwapResponse {
    pub transaction_base64: String,
    pub signature: Option<String>,
    pub transaction_signature: Option<String>, // For API response
}

#[async_trait]
pub trait DexConnector: Send + Sync {
    fn source(&self) -> DexSource;
    async fn quote(&self, req: QuoteRequest) -> Result<QuoteResponse>;
    async fn swap_ix(&self, _req: QuoteRequest) -> Result<Vec<u8>> {
        Err(anyhow!("swap_ix not implemented yet"))
    }
    async fn swap_plan(&self, _req: SwapRequest) -> Result<NativeSwapPlan> {
        Err(anyhow!("swap_plan not implemented yet"))
    }
    async fn swap(&self, _req: SwapRequest) -> Result<SwapResponse> {
        Err(anyhow!("swap not implemented yet"))
    }

    /// Lightweight liveness probe used by the health monitor.
    async fn health_check(&self) -> Result<()> {
        Ok(())
    }
}
