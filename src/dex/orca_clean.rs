#![forbid(unsafe_code)]

use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use base64::{engine::general_purpose, Engine as _};
use moka::sync::Cache;
use orca_whirlpools_client::{get_oracle_address, get_tick_array_address, TickArray, Whirlpool};
use orca_whirlpools_core::{
    get_tick_array_start_tick_index, swap_quote_by_input_token, TickArrayFacade, TickArrays,
    WhirlpoolFacade, MAX_SQRT_PRICE, MIN_SQRT_PRICE, TICK_ARRAY_SIZE,
};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use solana_client::nonblocking::rpc_client::RpcClient;
use solana_sdk::{
    compute_budget::ComputeBudgetInstruction, message::Message, pubkey::Pubkey,
    transaction::Transaction,
};
use spl_associated_token_account::{
    get_associated_token_address, instruction::create_associated_token_account,
};
use std::{collections::HashMap, str::FromStr, sync::Arc, time::Duration};
use tracing::{debug, info, warn};

use super::traits::{DexConnector, QuoteRequest, QuoteResponse, SwapRequest, SwapResponse};
use super::types::{DexSource, NativeSwapPlan};
use crate::config::AppConfig;

const CACHE_TTL: Duration = Duration::from_secs(30);
const PRICE_IMPACT_REFRESH_THRESHOLD_BPS: u32 = 1_500;
const DEFAULT_COMPUTE_UNIT_LIMIT: u32 = 200_000;

/// Orca connector - Whirlpool native integration
#[derive(Clone)]
pub struct OrcaConnector {
    client: Client,
    base_url: String,
    api_key: Option<String>,
    rpc_client: Arc<RpcClient>,
    pool_cache: Cache<String, Arc<OrcaWhirlpool>>, // API pool metadata
    context_cache: Cache<String, Arc<WhirlpoolContext>>, // On-chain state
    default_slippage_bps: u32,
}

/// Orca whirlpool info (API response)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrcaWhirlpool {
    pub address: String,
    #[serde(rename = "tokenA")]
    pub token_a: OrcaToken,
    #[serde(rename = "tokenB")]
    pub token_b: OrcaToken,
    pub price: f64,
    #[serde(rename = "lpFeeRate")]
    pub lp_fee_rate: f64,
    pub tvl: f64,
    #[serde(rename = "tickSpacing")]
    pub tick_spacing: u16,
    pub whitelisted: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrcaToken {
    pub mint: String,
    pub symbol: String,
    pub name: String,
    pub decimals: u8,
    pub whitelisted: bool,
}

#[derive(Debug, Clone)]
struct WhirlpoolContext {
    whirlpool_pubkey: Pubkey,
    whirlpool: Whirlpool,
    tick_arrays: HashMap<i32, TickArrayRecord>,
    oracle_pubkey: Pubkey,
    oracle: Option<orca_whirlpools_client::Oracle>,
}

#[derive(Debug, Clone)]
struct TickArrayRecord {
    address: Pubkey,
    data: TickArray,
}

impl OrcaConnector {
    fn cache_key(a: &str, b: &str) -> String {
        if a <= b {
            format!("{}-{}", a, b)
        } else {
            format!("{}-{}", b, a)
        }
    }

    pub fn new(config: &AppConfig) -> Result<Self> {
        let client = Client::builder()
            .timeout(Duration::from_secs(15))
            .user_agent("solana-arbitrage-engine/0.2 (orca)")
            .build()
            .context("Could not create Orca HTTP client")?;

        let base_url = config.orca_base_url().trim_end_matches('/').to_string();
        let rpc_url = config
            .rpc_http_urls
            .first()
            .cloned()
            .ok_or_else(|| anyhow!("RPC URL not found"))?;
        let rpc_client = Arc::new(RpcClient::new_with_timeout(
            rpc_url,
            Duration::from_secs(15),
        ));

        Ok(Self {
            client,
            base_url,
            api_key: config.orca_api_key(),
            rpc_client,
            pool_cache: Cache::builder()
                .time_to_live(CACHE_TTL)
                .max_capacity(1024)
                .build(),
            context_cache: Cache::builder()
                .time_to_live(CACHE_TTL)
                .max_capacity(1024)
                .build(),
            default_slippage_bps: config.max_slippage_bps.min(10_000),
        })
    }

    async fn fetch_pool_from_api(
        &self,
        input_mint: &str,
        output_mint: &str,
    ) -> Result<Arc<OrcaWhirlpool>> {
        let url = format!(
            "{}/v1/whirlpool/list?mint1={}&mint2={}",
            self.base_url, input_mint, output_mint
        );
        debug!("Orca whirlpool API: {}", url);

        let mut request = self.client.get(&url).timeout(Duration::from_secs(15));
        if let Some(api_key) = &self.api_key {
            request = request.header("Authorization", format!("Bearer {}", api_key));
        }

        let response = request
            .send()
            .await
            .context("Orca whirlpool API call failed")?;

        if !response.status().is_success() {
            warn!("Orca primary API non-success: {}", response.status());
            return self.fetch_pool_from_dataset(input_mint, output_mint).await;
        }

        match response.json::<Value>().await {
            Ok(json_value) => match extract_whirlpools(&json_value) {
                Ok(pools) => self.select_pool(pools, input_mint, output_mint),
                Err(err) => {
                    if let Some(msg) = json_value.get("lasterror").and_then(|v| v.as_str()) {
                        debug!(
                            error = msg,
                            "Orca primary returned error payload, falling back"
                        );
                    } else {
                        warn!(error = %err, "Orca primary JSON parse failed");
                    }
                    self.fetch_pool_from_dataset(input_mint, output_mint).await
                }
            },
            Err(err) => {
                warn!("Orca primary JSON parse failed: {}", err);
                self.fetch_pool_from_dataset(input_mint, output_mint).await
            }
        }
    }

    async fn fetch_pool_from_dataset(
        &self,
        input_mint: &str,
        output_mint: &str,
    ) -> Result<Arc<OrcaWhirlpool>> {
        let url = format!("{}/v1/whirlpool/list", self.base_url);
        debug!("Orca dataset fallback: {}", url);

        let mut request = self.client.get(&url).timeout(Duration::from_secs(20));
        if let Some(api_key) = &self.api_key {
            request = request.header("Authorization", format!("Bearer {}", api_key));
        }

        let response = request
            .send()
            .await
            .context("Orca dataset API call failed")?;

        if !response.status().is_success() {
            return Err(anyhow!("Orca dataset API error: {}", response.status()));
        }

        let json_value: Value = response
            .json()
            .await
            .context("Orca dataset JSON parse error")?;

        let pools =
            extract_whirlpools(&json_value).context("Orca dataset whirlpools field not found")?;

        self.select_pool(pools, input_mint, output_mint)
    }

    fn select_pool(
        &self,
        pools: Vec<OrcaWhirlpool>,
        input_mint: &str,
        output_mint: &str,
    ) -> Result<Arc<OrcaWhirlpool>> {
        let pool = pools
            .into_iter()
            .filter(|p| p.whitelisted)
            .filter(|p| p.token_a.whitelisted && p.token_b.whitelisted)
            .filter(|p| p.tvl > 10_000.0)
            .filter(|p| {
                (p.token_a.mint == input_mint && p.token_b.mint == output_mint)
                    || (p.token_b.mint == input_mint && p.token_a.mint == output_mint)
            })
            .max_by(|a, b| {
                a.tvl
                    .partial_cmp(&b.tvl)
                    .unwrap_or(std::cmp::Ordering::Equal)
            })
            .ok_or_else(|| anyhow!("Orca pool not found: {} -> {}", input_mint, output_mint))?;

        debug!(
            "Orca pool: {} (TVL=${:.2}, fee={:.4}%)",
            pool.address,
            pool.tvl,
            pool.lp_fee_rate * 100.0
        );

        Ok(Arc::new(pool))
    }

    pub async fn find_best_pool(
        &self,
        input_mint: &str,
        output_mint: &str,
    ) -> Result<Arc<OrcaWhirlpool>> {
        let key = Self::cache_key(input_mint, output_mint);
        if let Some(pool) = self.pool_cache.get(&key) {
            return Ok(pool);
        }

        let mut last_err: Option<anyhow::Error> = None;
        for (a, b) in [(input_mint, output_mint), (output_mint, input_mint)] {
            match self.fetch_pool_from_api(a, b).await {
                Ok(pool) => {
                    self.pool_cache.insert(key.clone(), pool.clone());
                    return Ok(pool);
                }
                Err(err) => {
                    warn!("Orca pool fetch attempt failed: {}", err);
                    last_err = Some(err);
                }
            }
        }

        Err(last_err.unwrap_or_else(|| {
            anyhow!("{} -> {} pool not found in Orca", input_mint, output_mint)
        }))
    }

    async fn load_whirlpool_context(&self, pool: &OrcaWhirlpool) -> Result<Arc<WhirlpoolContext>> {
        if let Some(ctx) = self.context_cache.get(&pool.address) {
            return Ok(ctx);
        }

        let whirlpool_pubkey =
            Pubkey::from_str(&pool.address).context("Whirlpool address parse error")?;
        let account = self
            .rpc_client
            .get_account(&whirlpool_pubkey)
            .await
            .context("Whirlpool account could not be obtained")?;
        let whirlpool = Whirlpool::from_bytes(&account.data).context("Whirlpool decode error")?;

        let tick_arrays = self
            .fetch_tick_arrays(&whirlpool_pubkey, &whirlpool)
            .await?;

        let (oracle_pubkey, _) =
            get_oracle_address(&whirlpool_pubkey).context("Oracle PDA calculation error")?;
        let oracle_account = self.rpc_client.get_account(&oracle_pubkey).await.ok();
        let oracle = match oracle_account {
            Some(acct) => orca_whirlpools_client::Oracle::from_bytes(&acct.data).ok(),
            None => None,
        };

        let context = Arc::new(WhirlpoolContext {
            whirlpool_pubkey,
            whirlpool,
            tick_arrays,
            oracle_pubkey,
            oracle,
        });
        self.context_cache
            .insert(pool.address.clone(), context.clone());
        Ok(context)
    }

    async fn fetch_tick_arrays(
        &self,
        whirlpool_pubkey: &Pubkey,
        whirlpool: &Whirlpool,
    ) -> Result<HashMap<i32, TickArrayRecord>> {
        let tick_spacing = whirlpool.tick_spacing;
        let current_start =
            get_tick_array_start_tick_index(whirlpool.tick_current_index, tick_spacing);
        let offset = tick_spacing as i32 * TICK_ARRAY_SIZE as i32;
        let indices = [
            current_start - offset * 2,
            current_start - offset,
            current_start,
            current_start + offset,
            current_start + offset * 2,
        ];
        let mut addresses = Vec::new();
        for idx in indices {
            let (address, _) = get_tick_array_address(whirlpool_pubkey, idx)
                .context("Tick ​​array PDA calculation error")?;
            addresses.push((idx, address));
        }

        let account_infos = self
            .rpc_client
            .get_multiple_accounts(&addresses.iter().map(|(_, addr)| *addr).collect::<Vec<_>>())
            .await
            .context("Could not retrieve tick array accounts")?;

        let mut map = HashMap::new();
        for ((start_index, address), maybe_account) in
            addresses.into_iter().zip(account_infos.into_iter())
        {
            if let Some(account) = maybe_account {
                if let Ok(tick_array) = TickArray::from_bytes(&account.data) {
                    map.insert(
                        start_index,
                        TickArrayRecord {
                            address,
                            data: tick_array,
                        },
                    );
                }
            }
        }

        if !map.contains_key(&current_start) {
            return Err(anyhow!("Whirlpool tick array eksik: {}", current_start));
        }
        Ok(map)
    }

    fn assemble_tick_arrays(
        &self,
        context: &WhirlpoolContext,
        a_to_b: bool,
    ) -> Result<([Pubkey; 3], TickArrays)> {
        let tick_spacing = context.whirlpool.tick_spacing;
        let current_start =
            get_tick_array_start_tick_index(context.whirlpool.tick_current_index, tick_spacing);
        let offset = tick_spacing as i32 * TICK_ARRAY_SIZE as i32;
        let desired = if a_to_b {
            [
                current_start,
                current_start + offset,
                current_start + offset * 2,
            ]
        } else {
            [
                current_start,
                current_start - offset,
                current_start - offset * 2,
            ]
        };

        let mut pubkeys = [Pubkey::default(); 3];
        let mut facades_vec: Vec<TickArrayFacade> = Vec::with_capacity(3);
        for (i, idx) in desired.iter().enumerate() {
            let record = context
                .tick_arrays
                .get(idx)
                .ok_or_else(|| anyhow!("Tick ​​array {} not found", idx))?;
            pubkeys[i] = record.address;
            facades_vec.push(record.data.clone().into());
        }

        let facades_array: [TickArrayFacade; 3] = facades_vec
            .try_into()
            .map_err(|_| anyhow!("Tick ​​array face count is invalid"))?;
        let tick_arrays = TickArrays::from(facades_array);
        Ok((pubkeys, tick_arrays))
    }

    fn compute_price_impact(
        &self,
        pool: &OrcaWhirlpool,
        amount_in: u128,
        amount_out: u64,
        a_to_b: bool,
        whirlpool: &Whirlpool,
    ) -> u32 {
        let decimals_in = if a_to_b {
            pool.token_a.decimals
        } else {
            pool.token_b.decimals
        };
        let decimals_out = if a_to_b {
            pool.token_b.decimals
        } else {
            pool.token_a.decimals
        };

        let pow10 = |d: u8| 10f64.powi(d as i32);
        let amount_in_tokens = amount_in as f64 / pow10(decimals_in);
        let amount_out_tokens = amount_out as f64 / pow10(decimals_out);

        if amount_in_tokens <= 0.0 || amount_out_tokens <= 0.0 {
            return 0;
        }

        let sqrt_price = whirlpool.sqrt_price as f64 / 2_f64.powi(64);
        let price_a_to_b = sqrt_price.powi(2)
            * 10f64.powi(pool.token_a.decimals as i32 - pool.token_b.decimals as i32);
        let price = if a_to_b {
            price_a_to_b
        } else {
            if price_a_to_b == 0.0 {
                return 0;
            }
            1.0 / price_a_to_b
        };
        let ideal_out = amount_in_tokens * price;
        if ideal_out <= 0.0 {
            return 0;
        }
        let impact = ((ideal_out - amount_out_tokens).max(0.0) / ideal_out) * 10_000.0;
        debug!(
            pool = %pool.address,
            token_a = %pool.token_a.mint,
            token_b = %pool.token_b.mint,
            decimals_in,
            decimals_out,
            amount_in_tokens,
            amount_out_tokens,
            sqrt_price = whirlpool.sqrt_price,
            price,
            ideal_out,
            impact_bps = impact,
            "Orca price impact calculation"
        );
        impact.round() as u32
    }

    fn build_native_swap_plan(
        &self,
        req: &SwapRequest,
        pool: &OrcaWhirlpool,
        context: &WhirlpoolContext,
        tick_array_accounts: [Pubkey; 3],
    ) -> Result<NativeSwapPlan> {
        let user_pubkey =
            Pubkey::from_str(&req.user_public_key).context("User pubkey parse error")?;
        let mint_a = Pubkey::from_str(&pool.token_a.mint).context("Token A mint parse error")?;
        let mint_b = Pubkey::from_str(&pool.token_b.mint).context("Token B mint parse error")?;
        let user_token_a = get_associated_token_address(&user_pubkey, &mint_a);
        let user_token_b = get_associated_token_address(&user_pubkey, &mint_b);

        let amount_in = u64::try_from(req.quote_response.amount_in_base_units)
            .map_err(|_| anyhow!("Orca swap amount_in u64 overflow"))?;
        let slippage_bps = req
            .slippage_bps
            .unwrap_or(self.default_slippage_bps)
            .min(10_000);
        let min_out_u128 = req
            .quote_response
            .amount_out_base_units
            .saturating_mul(10_000 - slippage_bps as u128)
            / 10_000_u128;
        let min_out = std::cmp::max(1, u64::try_from(min_out_u128).unwrap_or(u64::MAX));

        let a_to_b = req.quote_response.input_mint == pool.token_a.mint;
        let oracle_pubkey = context.oracle_pubkey;
        let swap_ix = orca_whirlpools_client::Swap {
            token_program: spl_token::id(),
            token_authority: user_pubkey,
            whirlpool: context.whirlpool_pubkey,
            token_owner_account_a: user_token_a,
            token_vault_a: context.whirlpool.token_vault_a,
            token_owner_account_b: user_token_b,
            token_vault_b: context.whirlpool.token_vault_b,
            tick_array0: tick_array_accounts[0],
            tick_array1: tick_array_accounts[1],
            tick_array2: tick_array_accounts[2],
            oracle: oracle_pubkey,
        }
        .instruction(orca_whirlpools_client::SwapInstructionArgs {
            amount: amount_in,
            other_amount_threshold: min_out,
            sqrt_price_limit: if a_to_b {
                MIN_SQRT_PRICE + 1
            } else {
                MAX_SQRT_PRICE - 1
            },
            amount_specified_is_input: true,
            a_to_b,
        });

        let mut instructions = Vec::new();
        instructions.push(ComputeBudgetInstruction::set_compute_unit_limit(
            DEFAULT_COMPUTE_UNIT_LIMIT,
        ));
        if let Some(price) = req.compute_unit_price {
            instructions.push(ComputeBudgetInstruction::set_compute_unit_price(price));
        }
        instructions.push(swap_ix);

        Ok(NativeSwapPlan {
            payer: user_pubkey,
            instructions,
        })
    }

    async fn ensure_user_destination_account(
        &self,
        req: &SwapRequest,
        pool: &OrcaWhirlpool,
        plan: &mut NativeSwapPlan,
    ) -> Result<()> {
        let user_pubkey =
            Pubkey::from_str(&req.user_public_key).context("User pubkey parse error")?;
        let output_mint_str = if req.quote_response.input_mint == pool.token_a.mint {
            &pool.token_b.mint
        } else {
            &pool.token_a.mint
        };
        let output_mint = Pubkey::from_str(output_mint_str).context("Output mint parse error")?;
        let ata = get_associated_token_address(&user_pubkey, &output_mint);

        let ata_exists = self
            .rpc_client
            .get_account(&ata)
            .await
            .map(|_| true)
            .unwrap_or(false);

        if ata_exists {
            return Ok(());
        }

        info!(
            "Creating Orca ATA: owner={} mint={}",
            user_pubkey, output_mint
        );

        let create_ix = create_associated_token_account(
            &user_pubkey,
            &user_pubkey,
            &output_mint,
            &spl_token::id(),
        );

        if let Some(last_ix) = plan.instructions.pop() {
            plan.instructions.push(create_ix);
            plan.instructions.push(last_ix);
        } else {
            plan.instructions.push(create_ix);
        }

        Ok(())
    }
}

#[async_trait]
impl DexConnector for OrcaConnector {
    fn source(&self) -> DexSource {
        DexSource::Orca
    }

    async fn quote(&self, req: QuoteRequest) -> Result<QuoteResponse> {
        debug!(
            "Orca native quote: {} -> {} ({})",
            req.input_mint, req.output_mint, req.amount_in_base_units
        );

        let pool = self
            .find_best_pool(&req.input_mint, &req.output_mint)
            .await?;
        let context = self.load_whirlpool_context(pool.as_ref()).await?;

        let a_to_b = req.input_mint == pool.token_a.mint;
        let (_tick_array_accounts, tick_arrays) =
            self.assemble_tick_arrays(context.as_ref(), a_to_b)?;

        let amount_in_u64 = u64::try_from(req.amount_in_base_units)
            .map_err(|_| anyhow!("Orca amount_in u64 overflow"))?;

        let whirlpool_facade: WhirlpoolFacade = context.whirlpool.clone().into();
        let oracle_facade = context.oracle.clone().map(|o| o.into());
        let quote = swap_quote_by_input_token(
            amount_in_u64,
            a_to_b,
            req.max_slippage_bps.min(10_000) as u16,
            whirlpool_facade,
            oracle_facade,
            tick_arrays,
            context.whirlpool.reward_last_updated_timestamp,
            None,
            None,
        )
        .map_err(|e| anyhow!("Orca swap quote could not be calculated: {:?}", e))?;

        let price_impact_bps = self.compute_price_impact(
            pool.as_ref(),
            req.amount_in_base_units,
            quote.token_est_out,
            a_to_b,
            &context.whirlpool,
        );

        if price_impact_bps >= PRICE_IMPACT_REFRESH_THRESHOLD_BPS {
            self.context_cache.invalidate(&pool.address);
        }

        debug!(
            "Orca native quote sonucu: {} -> {} lamports (impact={}bps, fee={}bps)",
            req.amount_in_base_units,
            quote.token_est_out,
            price_impact_bps,
            quote.trade_fee_rate_max
        );

        Ok(QuoteResponse {
            input_mint: req.input_mint,
            output_mint: req.output_mint,
            amount_in_base_units: req.amount_in_base_units,
            amount_out_base_units: quote.token_est_out as u128,
            price_impact_bps,
            fees_total_bps: quote.trade_fee_rate_max,
            source: DexSource::Orca,
            route_plan: None,
        })
    }

    async fn swap_plan(&self, req: SwapRequest) -> Result<NativeSwapPlan> {
        let pool = self
            .find_best_pool(
                &req.quote_response.input_mint,
                &req.quote_response.output_mint,
            )
            .await?;
        let context = self.load_whirlpool_context(pool.as_ref()).await?;
        let a_to_b = req.quote_response.input_mint == pool.token_a.mint;
        let (tick_array_accounts, _tick_arrays) =
            self.assemble_tick_arrays(context.as_ref(), a_to_b)?;
        let mut plan = self.build_native_swap_plan(
            &req,
            pool.as_ref(),
            context.as_ref(),
            tick_array_accounts,
        )?;
        self.ensure_user_destination_account(&req, pool.as_ref(), &mut plan)
            .await?;
        Ok(plan)
    }

    async fn swap(&self, req: SwapRequest) -> Result<SwapResponse> {
        info!(
            "Orca native swap: {} -> {}",
            req.quote_response.input_mint, req.quote_response.output_mint
        );

        let pool = self
            .find_best_pool(
                &req.quote_response.input_mint,
                &req.quote_response.output_mint,
            )
            .await?;
        let context = self.load_whirlpool_context(pool.as_ref()).await?;
        let a_to_b = req.quote_response.input_mint == pool.token_a.mint;
        let (tick_array_accounts, _tick_arrays) =
            self.assemble_tick_arrays(context.as_ref(), a_to_b)?;
        let mut plan = self.build_native_swap_plan(
            &req,
            pool.as_ref(),
            context.as_ref(),
            tick_array_accounts,
        )?;
        self.ensure_user_destination_account(&req, pool.as_ref(), &mut plan)
            .await?;

        let recent_blockhash = self
            .rpc_client
            .get_latest_blockhash()
            .await
            .context("Blockhash could not be retrieved")?;
        let message = Message::new(&plan.instructions, Some(&plan.payer));
        let mut transaction = Transaction::new_unsigned(message);
        transaction.message.recent_blockhash = recent_blockhash;

        let serialized =
            bincode::serialize(&transaction).context("Transaction serialize error")?;
        let transaction_base64 = general_purpose::STANDARD.encode(serialized);

        info!(
            "Orca native transaction created: whirlpool={}, ix={}",
            pool.address,
            plan.instructions.len()
        );

        Ok(SwapResponse {
            transaction_base64,
            signature: None,
            transaction_signature: None,
        })
    }
}

fn extract_whirlpools(value: &Value) -> Result<Vec<OrcaWhirlpool>> {
    if let Some(list) = value.get("whirlpools") {
        return serde_json::from_value(list.clone())
            .context("Orca whirlpools domain could not be parsed");
    }

    if let Some(list) = value.get("data").and_then(|data| data.get("whirlpools")) {
        return serde_json::from_value(list.clone())
            .context("Orca whirlpools domain could not be parsed");
    }

    Err(anyhow!("No whirlpools domain found in orca response"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::app::{
        AppConfig, ExecutionMode, JitoConfig, JupConfig, Network, OrcaConfig, RaydiumConfig,
    };
    use httpmock::prelude::*;
    use orca_whirlpools_client::WhirlpoolRewardInfo;
    use solana_sdk::pubkey::Pubkey;
    use std::collections::HashSet;

    fn test_config() -> AppConfig {
        AppConfig {
            network: Network::Mainnet,
            keypair_path: std::path::PathBuf::from("keypair.json"),
            exec_mode: ExecutionMode::Shadow,
            admin_token: "test".to_string(),
            rpc_http_urls: vec!["https://api.mainnet-beta.solana.com".to_string()],
            rpc_ws_urls: vec!["wss://api.mainnet-beta.solana.com".to_string()],
            rpc_timeout_ms: 5_000,
            rpc_max_concurrency: 4,
            rpc_rps: 10,
            priority_fee_microlamports: 2_000,
            max_slippage_bps: 250,
            min_pnl_usd: 0.0,
            daily_stop_loss_usd: 100,
            max_notional_usd: 1_000,
            allow_list: vec![],
            deny_list: vec![],
            jup: JupConfig {
                base_url: "https://public.jupiterapi.com".to_string(),
                quote_endpoints: vec!["/quote".to_string(), "/v6/quote".to_string()],
                swap_url: "https://public.jupiterapi.com/swap".to_string(),
                api_key: None,
                ..Default::default()
            },
            jito: JitoConfig::default(),
            raydium: RaydiumConfig {
                base_url: Some("https://api.raydium.io".to_string()),
                api_key: None,
                ..Default::default()
            },
            orca: OrcaConfig {
                base_url: Some("https://api.orca.so".to_string()),
                api_key: None,
            },
            flash_loan: Default::default(),
            oracle: Default::default(),
            auto_run: Default::default(),
            arbitrage: Default::default(),
            http_bind: "127.0.0.1:8080".to_string(),
        }
    }

    fn reward_info() -> WhirlpoolRewardInfo {
        WhirlpoolRewardInfo {
            mint: Pubkey::new_unique(),
            vault: Pubkey::new_unique(),
            extension: [0; 32],
            emissions_per_second_x64: 0,
            growth_global_x64: 0,
        }
    }

    #[test]
    fn swap_plan_contains_expected_ixs() {
        let config = test_config();
        let connector = OrcaConnector::new(&config).expect("connector");

        let user = Pubkey::new_unique();
        let whirlpool_pubkey = Pubkey::new_unique();
        let token_a_mint = Pubkey::new_unique();
        let token_b_mint = Pubkey::new_unique();
        let token_vault_a = Pubkey::new_unique();
        let token_vault_b = Pubkey::new_unique();
        let oracle_pubkey = Pubkey::new_unique();

        let pool = OrcaWhirlpool {
            address: whirlpool_pubkey.to_string(),
            token_a: OrcaToken {
                mint: token_a_mint.to_string(),
                symbol: "TKNA".into(),
                name: "Token A".into(),
                decimals: 9,
                whitelisted: true,
            },
            token_b: OrcaToken {
                mint: token_b_mint.to_string(),
                symbol: "TKNB".into(),
                name: "Token B".into(),
                decimals: 6,
                whitelisted: true,
            },
            price: 1.5,
            lp_fee_rate: 0.0005,
            tvl: 2_000_000.0,
            tick_spacing: 16,
            whitelisted: true,
        };

        let reward = reward_info();

        let whirlpool = Whirlpool {
            discriminator: [0; 8],
            whirlpools_config: Pubkey::new_unique(),
            whirlpool_bump: [0; 1],
            tick_spacing: 16,
            fee_tier_index_seed: [0; 2],
            fee_rate: 0,
            protocol_fee_rate: 0,
            liquidity: 0,
            sqrt_price: 0,
            tick_current_index: 0,
            protocol_fee_owed_a: 0,
            protocol_fee_owed_b: 0,
            token_mint_a: token_a_mint,
            token_vault_a,
            fee_growth_global_a: 0,
            token_mint_b: token_b_mint,
            token_vault_b,
            fee_growth_global_b: 0,
            reward_last_updated_timestamp: 0,
            reward_infos: [reward.clone(), reward.clone(), reward],
        };

        let context = WhirlpoolContext {
            whirlpool_pubkey,
            whirlpool: whirlpool.clone(),
            tick_arrays: HashMap::new(),
            oracle_pubkey,
            oracle: None,
        };

        let quote_response = QuoteResponse {
            input_mint: pool.token_a.mint.clone(),
            output_mint: pool.token_b.mint.clone(),
            amount_in_base_units: 500_000,
            amount_out_base_units: 450_000,
            price_impact_bps: 15,
            fees_total_bps: 10,
            source: DexSource::Orca,
            route_plan: None,
        };

        let swap_req = SwapRequest {
            quote_response,
            user_public_key: user.to_string(),
            compute_unit_price: Some(10_000),
            prioritization_fee_lamports: Some(10_000),
            slippage_bps: Some(120),
        };

        let tick_accounts = [
            Pubkey::new_unique(),
            Pubkey::new_unique(),
            Pubkey::new_unique(),
        ];

        let plan = connector
            .build_native_swap_plan(&swap_req, &pool, &context, tick_accounts)
            .expect("swap plan");

        assert_eq!(plan.payer, user);
        assert!(plan.instructions.len() >= 3);
        assert_eq!(
            plan.instructions[0],
            ComputeBudgetInstruction::set_compute_unit_limit(DEFAULT_COMPUTE_UNIT_LIMIT)
        );
        assert_eq!(
            plan.instructions[1],
            ComputeBudgetInstruction::set_compute_unit_price(10_000)
        );
        let swap_ix = plan.instructions.last().unwrap();
        assert_eq!(swap_ix.program_id, orca_whirlpools_client::ID);
        let account_set: HashSet<Pubkey> =
            swap_ix.accounts.iter().map(|meta| meta.pubkey).collect();
        assert!(account_set.contains(&spl_token::id()));
        assert!(account_set.contains(&whirlpool_pubkey));
        assert!(account_set.contains(&token_vault_a));
        assert!(account_set.contains(&token_vault_b));
        for key in tick_accounts {
            assert!(account_set.contains(&key));
        }
    }

    #[test]
    fn swap_quote_matches_orca_reference_case() {
        let connector = OrcaConnector {
            client: Client::builder().build().unwrap(),
            base_url: "https://api.orca.so".to_string(),
            api_key: None,
            rpc_client: Arc::new(RpcClient::new(
                "https://api.mainnet-beta.solana.com".to_string(),
            )),
            pool_cache: Cache::builder().max_capacity(16).build(),
            context_cache: Cache::builder().max_capacity(16).build(),
            default_slippage_bps: 100,
        };

        let whirlpool_pubkey = Pubkey::new_unique();
        let token_a_mint = Pubkey::new_unique();
        let token_b_mint = Pubkey::new_unique();
        let token_vault_a = Pubkey::new_unique();
        let token_vault_b = Pubkey::new_unique();

        let pool = OrcaWhirlpool {
            address: whirlpool_pubkey.to_string(),
            token_a: OrcaToken {
                mint: token_a_mint.to_string(),
                symbol: "TKNA".into(),
                name: "Token A".into(),
                decimals: 6,
                whitelisted: true,
            },
            token_b: OrcaToken {
                mint: token_b_mint.to_string(),
                symbol: "TKNB".into(),
                name: "Token B".into(),
                decimals: 6,
                whitelisted: true,
            },
            price: 1.0,
            lp_fee_rate: 0.003,
            tvl: 1_000_000.0,
            tick_spacing: 2,
            whitelisted: true,
        };

        let reward = reward_info();
        let whirlpool = Whirlpool {
            discriminator: [0; 8],
            whirlpools_config: Pubkey::new_unique(),
            whirlpool_bump: [0; 1],
            tick_spacing: 2,
            fee_tier_index_seed: [2, 0],
            fee_rate: 3_000,
            protocol_fee_rate: 0,
            liquidity: 100_000_000,
            sqrt_price: 1u128 << 64,
            tick_current_index: 0,
            protocol_fee_owed_a: 0,
            protocol_fee_owed_b: 0,
            token_mint_a: token_a_mint,
            token_vault_a,
            fee_growth_global_a: 0,
            token_mint_b: token_b_mint,
            token_vault_b,
            fee_growth_global_b: 0,
            reward_last_updated_timestamp: 0,
            reward_infos: [reward.clone(), reward.clone(), reward],
        };

        use orca_whirlpools_core::TickFacade;

        let tick_arrays = {
            let build = |start_tick_index: i32| {
                let positive_liq_net = start_tick_index < 0;
                let liquidity_net = if positive_liq_net { 1_000 } else { -1_000 };
                let tick = TickFacade {
                    initialized: true,
                    liquidity_net,
                    ..TickFacade::default()
                };
                TickArrayFacade {
                    start_tick_index,
                    ticks: [tick; TICK_ARRAY_SIZE],
                }
            };
            TickArrays::from([build(0), build(176), build(352), build(-176), build(-352)])
        };

        let whirlpool_facade: WhirlpoolFacade = whirlpool.clone().into();
        let quote = swap_quote_by_input_token(
            1_000,
            true,
            1_000,
            whirlpool_facade,
            None,
            tick_arrays,
            whirlpool.reward_last_updated_timestamp,
            None,
            None,
        )
        .expect("swap quote");

        assert_eq!(quote.token_in, 1_000);
        assert_eq!(quote.token_est_out, 996);
        assert_eq!(quote.trade_fee, 3);

        let price_impact =
            connector.compute_price_impact(&pool, 1_000, quote.token_est_out, true, &whirlpool);
        assert_eq!(price_impact, 40);
    }

    #[test]
    fn price_impact_zero_when_no_slippage() {
        let connector = OrcaConnector {
            client: Client::builder().build().unwrap(),
            base_url: "https://api.orca.so".to_string(),
            api_key: None,
            rpc_client: Arc::new(RpcClient::new(
                "https://api.mainnet-beta.solana.com".to_string(),
            )),
            pool_cache: Cache::builder().max_capacity(16).build(),
            context_cache: Cache::builder().max_capacity(16).build(),
            default_slippage_bps: 100,
        };
        let dummy_pool = OrcaWhirlpool {
            address: "dummy".to_string(),
            token_a: OrcaToken {
                mint: "mint_a".to_string(),
                symbol: "A".to_string(),
                name: "Token A".to_string(),
                decimals: 6,
                whitelisted: true,
            },
            token_b: OrcaToken {
                mint: "mint_b".to_string(),
                symbol: "B".to_string(),
                name: "Token B".to_string(),
                decimals: 6,
                whitelisted: true,
            },
            price: 1.0,
            lp_fee_rate: 0.003,
            tvl: 1_000_000.0,
            tick_spacing: 64,
            whitelisted: true,
        };
        let whirlpool = Whirlpool {
            discriminator: [0; 8],
            whirlpools_config: Pubkey::default(),
            whirlpool_bump: [0; 1],
            tick_spacing: 64,
            fee_tier_index_seed: [0; 2],
            fee_rate: 0,
            protocol_fee_rate: 0,
            liquidity: 1_000_000,
            sqrt_price: 1u128 << 64,
            tick_current_index: 0,
            protocol_fee_owed_a: 0,
            protocol_fee_owed_b: 0,
            token_mint_a: Pubkey::default(),
            token_vault_a: Pubkey::default(),
            fee_growth_global_a: 0,
            token_mint_b: Pubkey::default(),
            token_vault_b: Pubkey::default(),
            fee_growth_global_b: 0,
            reward_last_updated_timestamp: 0,
            reward_infos: [reward_info(), reward_info(), reward_info()],
        };
        let impact =
            connector.compute_price_impact(&dummy_pool, 1_000_000, 1_000_000, true, &whirlpool);
        assert_eq!(impact, 0);
    }

    #[tokio::test]
    async fn fetch_pool_from_api_uses_fixture() {
        let server = MockServer::start();
        let fixture = include_str!("../../tests/fixtures/external/orca_whirlpools.json");
        let sol = "So11111111111111111111111111111111111111112";
        let usdc = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v";

        let mock = server.mock(|when, then| {
            when.method(GET)
                .path("/v1/whirlpool/list")
                .query_param("mint1", sol)
                .query_param("mint2", usdc);
            then.status(200)
                .header("content-type", "application/json")
                .body(fixture);
        });

        let mut config = test_config();
        config.orca.base_url = Some(server.base_url());
        let connector = OrcaConnector::new(&config).expect("orca connector");

        let pool = connector
            .fetch_pool_from_api(sol, usdc)
            .await
            .expect("pool fetched");

        mock.assert();
        assert_eq!(pool.address, "OrcaWhirlpoolSOLUSDC");
        assert!((pool.price - 97.6543).abs() < f64::EPSILON);
        assert_eq!(pool.token_a.symbol, "SOL");
        assert_eq!(pool.token_b.symbol, "USDC");
    }
}
