#![forbid(unsafe_code)]

use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use solana_sdk::{
    instruction::{AccountMeta, Instruction},
    pubkey::Pubkey,
    system_program,
};
use std::str::FromStr;
use tracing::{debug, warn};

use super::traits::{DexConnector, QuoteRequest, QuoteResponse, SwapRequest, SwapResponse};
use super::types::{DexSource, RouteStep};
use crate::config::AppConfig;

/// Orca API connector
#[derive(Debug, Clone)]
pub struct OrcaConnector {
    client: Client,
    base_url: String,
    api_key: Option<String>,
}

/// Orca pool information (mirrors the real API format)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrcaPool {
    pub address: String,
    #[serde(rename = "tokenA")]
    pub token_a: OrcaToken,
    #[serde(rename = "tokenB")]
    pub token_b: OrcaToken,
    pub whitelisted: bool,
    pub token2022: bool,
    #[serde(rename = "tickSpacing")]
    pub tick_spacing: u16,
    pub price: f64,
    #[serde(rename = "lpFeeRate")]
    pub lp_fee_rate: f64,
    #[serde(rename = "protocolFeeRate")]
    pub protocol_fee_rate: f64,
    #[serde(rename = "whirlpoolsConfig")]
    pub whirlpools_config: String,
    #[serde(rename = "modifiedTimeMs")]
    pub modified_time_ms: u64,
    pub tvl: f64,
    pub volume: OrcaVolume,
    #[serde(rename = "volumeDenominatedA")]
    pub volume_denominated_a: OrcaVolume,
    #[serde(rename = "volumeDenominatedB")]
    pub volume_denominated_b: OrcaVolume,
    #[serde(rename = "feeApr")]
    pub fee_apr: OrcaVolume,
    #[serde(rename = "reward0Apr")]
    pub reward0_apr: OrcaVolume,
    #[serde(rename = "reward1Apr")]
    pub reward1_apr: OrcaVolume,
    #[serde(rename = "reward2Apr")]
    pub reward2_apr: OrcaVolume,
    #[serde(rename = "totalApr")]
    pub total_apr: OrcaVolume,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrcaToken {
    pub mint: String,
    #[serde(rename = "symbol")]
    pub symbol: String,
    #[serde(rename = "name")]
    pub name: String,
    pub decimals: u8,
    #[serde(rename = "logoURI", default)]
    pub logo_uri: Option<String>,
    #[serde(rename = "coingeckoId", default)]
    pub coingecko_id: Option<String>,
    pub whitelisted: bool,
    #[serde(rename = "poolToken")]
    pub pool_token: bool,
    pub token2022: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrcaVolume {
    pub day: f64,
    pub week: f64,
    pub month: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrcaRewardInfo {
    pub mint: String,
    pub vault: String,
    pub authority: String,
    pub emissions_per_second_x64: u128,
    pub growth_global_x64: u128,
}

/// Orca quote response
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrcaQuoteResponse {
    pub data: OrcaQuoteData,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrcaQuoteData {
    #[serde(rename = "inAmount")]
    pub in_amount: String,
    #[serde(rename = "outAmount")]
    pub out_amount: String,
    #[serde(rename = "priceImpactPct")]
    pub price_impact_pct: Option<f64>,
    #[serde(rename = "fee")]
    pub fee: Option<OrcaFee>,
    #[serde(rename = "routePlan")]
    pub route_plan: Option<Vec<OrcaRouteStep>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrcaFee {
    pub amount: String,
    pub mint: String,
    pub pct: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrcaRouteStep {
    #[serde(rename = "swapInfo")]
    pub swap_info: OrcaSwapInfo,
    #[serde(rename = "percent")]
    pub percent: u8,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrcaSwapInfo {
    pub amm_key: String,
    pub label: String,
    #[serde(rename = "inputMint")]
    pub input_mint: String,
    #[serde(rename = "inAmount")]
    pub in_amount: String,
    #[serde(rename = "outputMint")]
    pub output_mint: String,
    #[serde(rename = "outAmount")]
    pub out_amount: String,
    #[serde(rename = "notEnoughLiquidity")]
    pub not_enough_liquidity: bool,
    #[serde(rename = "minInAmount")]
    pub min_in_amount: Option<String>,
    #[serde(rename = "minOutAmount")]
    pub min_out_amount: Option<String>,
    #[serde(rename = "priceImpactPct")]
    pub price_impact_pct: Option<f64>,
    #[serde(rename = "lpFee")]
    pub lp_fee: Option<OrcaFee>,
    #[serde(rename = "platformFee")]
    pub platform_fee: Option<OrcaFee>,
}

/// Orca swap request
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrcaSwapRequest {
    #[serde(rename = "quoteResponse")]
    pub quote_response: OrcaQuoteData,
    #[serde(rename = "userPublicKey")]
    pub user_public_key: String,
    #[serde(rename = "wrapAndUnwrapSol")]
    pub wrap_and_unwrap_sol: Option<bool>,
    #[serde(rename = "useSharedAccounts")]
    pub use_shared_accounts: Option<bool>,
    #[serde(rename = "feeAccount")]
    pub fee_account: Option<String>,
    #[serde(rename = "trackingAccount")]
    pub tracking_account: Option<String>,
    #[serde(rename = "computeUnitPrice")]
    pub compute_unit_price: Option<u64>,
    #[serde(rename = "prioritizationFeeLamports")]
    pub prioritization_fee_lamports: Option<u64>,
}

/// Orca swap response
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrcaSwapResponse {
    #[serde(rename = "swapTransaction")]
    pub swap_transaction: String,
}

impl OrcaConnector {
    pub fn new(config: &AppConfig) -> Result<Self> {
        let client = Client::builder()
            .timeout(std::time::Duration::from_secs(10))
            .build()
            .context("Could not create Orca HTTP client")?;

        let base_url = config.orca_base_url();

        Ok(Self {
            client,
            base_url,
            api_key: config.orca_api_key(),
        })
    }

    /// List Orca pools
    pub async fn get_pools(&self) -> Result<Vec<OrcaPool>> {
        let url = format!("{}/v1/whirlpool/list", self.base_url);
        
        let mut request = self.client.get(&url);
        if let Some(api_key) = &self.api_key {
            request = request.header("Authorization", format!("Bearer {}", api_key));
        }

        let response = request.send().await
            .context("Orca pools API call failed")?;

        if !response.status().is_success() {
            return Err(anyhow!("Orca pools API error: {}", response.status()));
        }

        // Orca API response format: {"whirlpools": [...], "hasMore": bool}
        let api_response: serde_json::Value = response.json().await
            .context("Orca pools JSON parse error")?;
        
        let pools_array = api_response["whirlpools"].as_array()
            .ok_or_else(|| anyhow!("Orca response'da whirlpools array yok"))?;
        
        let mut pools = Vec::new();
        for pool_value in pools_array {
            // JSON'dan OrcaPool'a convert et
            if let Ok(pool) = serde_json::from_value::<OrcaPool>(pool_value.clone()) {
                pools.push(pool);
            }
        }

        debug!("Retrieved {} pool from Orca", pools.len());
        Ok(pools)
    }

    /// Locate pools for a given token pair
    pub async fn find_pools(&self, mint_a: &str, mint_b: &str) -> Result<Vec<OrcaPool>> {
        let pools = self.get_pools().await?;
        
        let matching_pools: Vec<OrcaPool> = pools.into_iter()
            .filter(|pool| {
                (pool.token_a.mint == mint_a && pool.token_b.mint == mint_b) ||
                (pool.token_a.mint == mint_b && pool.token_b.mint == mint_a)
            })
            .collect();

        debug!("{} pool found for {}", mint_a, matching_pools.len());
        Ok(matching_pools)
    }
}

#[async_trait]
impl DexConnector for OrcaConnector {
    fn source(&self) -> DexSource {
        DexSource::Orca
    }

    async fn quote(&self, req: QuoteRequest) -> Result<QuoteResponse> {
        debug!("Starting orca quote: {} -> {} ({})", 
            req.input_mint, req.output_mint, req.amount_in_base_units);
        
        // Orca has no quote endpoint; compute from pools
        let pools = self.find_pools(&req.input_mint, &req.output_mint).await?;
        
        if pools.is_empty() {
            return Err(anyhow!("{} -> {} pool not found in Orca", req.input_mint, req.output_mint));
        }
        
        // Choose the pool with the highest TVL
        let best_pool = pools.iter()
            .max_by(|a, b| a.tvl.partial_cmp(&b.tvl).unwrap_or(std::cmp::Ordering::Equal))
            .unwrap();
        
        debug!("En iyi Orca pool: {} (TVL: ${:.2})", best_pool.address, best_pool.tvl);
        
        // Simplified CLAMM calculation
        let amount_out = self.calculate_clamm_output(req.amount_in_base_units, best_pool)?;
        
        // Fee hesapla (pool'dan)
        let fees_total_bps = (best_pool.lp_fee_rate * 10000.0) as u32;
        
        debug!("Orca quote: {} -> {} lamports (fee: {} bps)", 
            req.amount_in_base_units, amount_out, fees_total_bps);
        
        Ok(QuoteResponse {
            input_mint: req.input_mint.clone(),
            output_mint: req.output_mint.clone(),
            amount_in_base_units: req.amount_in_base_units,
            amount_out_base_units: amount_out,
            price_impact_bps: 0, // Simplified placeholder
            fees_total_bps,
            source: DexSource::Orca,
            route_plan: None,
        })
    }

    async fn swap(&self, req: SwapRequest) -> Result<SwapResponse> {
        debug!("Initializing orca swap: {} -> {}", 
            req.quote_response.input_mint, req.quote_response.output_mint);
        
        // REAL ORCA NATIVE SWAP - no fallback path
        warn!("Orca native swap has not been fully implemented yet");
        
        // Return an error for now – cross-DEX swap not yet implemented
        return Err(anyhow!("Orca native swap is not production-ready yet.Native implementation is required for real cross-DEX arbitrage."));
    }

}

impl OrcaConnector {
    /// Build the native Orca swap instruction
    pub fn create_swap_instruction(
        &self,
        route_step: &RouteStep,
        user_wallet: &Pubkey,
        pool_info: &OrcaPool,
    ) -> Result<Instruction> {
        // Orca Whirlpool program ID
        let orca_whirlpool_program = Pubkey::from_str("whirLbMiicVdio4qvUfM5KAg6Ct8VwpYzGff3uctyCc")
            .context("Invalid Orca Whirlpool program ID")?;

        // Pool accounts
        let whirlpool = Pubkey::from_str(&pool_info.address)
            .context("Invalid whirlpool address")?;
        // Orca API'de vault bilgisi yok - pool address kullan
        let token_vault_a = Pubkey::from_str(&pool_info.address)
            .context("Invalid pool address for vault A")?;
        let token_vault_b = Pubkey::from_str(&pool_info.address)
            .context("Invalid pool address for vault B")?;
        let token_mint_a = Pubkey::from_str(&pool_info.token_a.mint)
            .context("Invalid token mint A")?;
        let token_mint_b = Pubkey::from_str(&pool_info.token_b.mint)
            .context("Invalid token mint B")?;

        // User accounts
        let user_token_account_a = self.derive_token_account(user_wallet, &route_step.input_mint)?;
        let user_token_account_b = self.derive_token_account(user_wallet, &route_step.output_mint)?;

        // Determine swap direction
        let (source_mint, destination_mint, source_vault, destination_vault, user_source_account, user_destination_account) = 
            if route_step.input_mint == pool_info.token_a.mint {
                (
                    token_mint_a,
                    token_mint_b,
                    token_vault_a,
                    token_vault_b,
                    user_token_account_a,
                    user_token_account_b,
                )
            } else {
                (
                    token_mint_b,
                    token_mint_a,
                    token_vault_b,
                    token_vault_a,
                    user_token_account_b,
                    user_token_account_a,
                )
            };

        // Create swap instruction data
        let swap_data = self.create_swap_instruction_data(route_step.amount_in)?;

        // Build instruction
        let instruction = Instruction {
            program_id: orca_whirlpool_program,
            accounts: vec![
                AccountMeta::new_readonly(whirlpool, false),
                AccountMeta::new_readonly(source_mint, false),
                AccountMeta::new_readonly(destination_mint, false),
                AccountMeta::new(source_vault, false),
                AccountMeta::new(destination_vault, false),
                AccountMeta::new(user_source_account, false),
                AccountMeta::new(user_destination_account, false),
                AccountMeta::new_readonly(*user_wallet, true),
                AccountMeta::new_readonly(system_program::id(), false),
            ],
            data: swap_data,
        };

        Ok(instruction)
    }

    /// CLAMM output hesapla (Concentrated Liquidity)
    fn calculate_clamm_output(&self, amount_in: u128, pool: &OrcaPool) -> Result<u128> {
        // Simplified CLAMM math
        // The real implementation uses tick math and sqrt price
        
        // Simple calculation based on the pool price
        let price = pool.price;
        let amount_out = if pool.token_a.mint == "So11111111111111111111111111111111111111112" {
            // SOL -> USDC
            (amount_in as f64 / 1_000_000_000.0) * price * 1_000_000.0 // 9 decimals -> 6 decimals
        } else {
            // USDC -> SOL  
            (amount_in as f64 / 1_000_000.0) / price * 1_000_000_000.0 // 6 decimals -> 9 decimals
        };
        
        // Subtract fee
        let fee_rate = pool.lp_fee_rate;
        let amount_out_after_fee = amount_out * (1.0 - fee_rate);
        
        Ok(amount_out_after_fee as u128)
    }

    /// Token account derive et
    fn derive_token_account(&self, wallet: &Pubkey, mint: &str) -> Result<Pubkey> {
        let _mint_pubkey = Pubkey::from_str(mint)?;
        // Temporarily disabled – missing SPL token dependency
        // let (token_account, _) = Pubkey::find_program_address(
        //     &[
        //         wallet.as_ref(),
        //         &spl_token::id().as_ref(),
        //         mint_pubkey.as_ref(),
        //     ],
        //     &spl_associated_token_account::id(),
        // );
        let token_account = *wallet; // Temporary workaround
        Ok(token_account)
    }

    /// Build the swap instruction data
    fn create_swap_instruction_data(&self, amount_in: u128) -> Result<Vec<u8>> {
        // Orca swap instruction discriminator: 0x02 (Swap)
        let mut data = vec![0x02];
        
        // Amount in (little endian u64)
        let amount_bytes = (amount_in as u64).to_le_bytes();
        data.extend_from_slice(&amount_bytes);
        
        // Minimum amount out (0 for now, will be set by slippage)
        data.extend_from_slice(&[0u8; 8]);
        
        // Other parameters (simplified)
        data.extend_from_slice(&[0u8; 16]); // tick arrays, etc.
        
        Ok(data)
    }
}