#![forbid(unsafe_code)]

use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use base64::{engine::general_purpose, Engine as _};
use borsh::BorshDeserialize;
use moka::sync::Cache;
use reqwest::{
    header::{HeaderMap, RETRY_AFTER},
    Client, StatusCode,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use solana_client::nonblocking::rpc_client::RpcClient;
use solana_sdk::{
    compute_budget::ComputeBudgetInstruction,
    instruction::{AccountMeta, Instruction},
    message::Message,
    program_pack::Pack,
    pubkey::Pubkey,
    system_instruction,
    transaction::Transaction,
};
use spl_associated_token_account::{
    get_associated_token_address, instruction::create_associated_token_account,
};
use spl_token::state::Account as TokenAccount;
use std::{
    io::ErrorKind,
    path::PathBuf,
    str::FromStr,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{
    fs,
    sync::{Mutex, RwLock},
    try_join,
};
use tracing::{debug, info, warn};

use super::traits::{DexConnector, QuoteRequest, QuoteResponse, SwapRequest, SwapResponse};
use super::types::{DexSource, NativeSwapPlan};
use crate::config::AppConfig;
use crate::metrics::Metrics;

const CACHE_TTL: Duration = Duration::from_secs(300);
const PRICE_IMPACT_REFRESH_THRESHOLD_BPS: u32 = 2_000; // trigger cache refresh when impact is large
const MIN_COMPUTE_UNIT_LIMIT: u32 = 200_000;
const DEFAULT_DATASET_URL: &str = "https://api.raydium.io/v2/sdk/liquidity/mainnet.json";
const EMBEDDED_RAYDIUM_DATASET: &str =
    include_str!("../../tests/fixtures/external/raydium_dataset.json");
const SOL_MINT: &str = "So11111111111111111111111111111111111111112";

#[derive(Clone)]
pub struct RaydiumConnector {
    client: Client,
    base_url: String,
    api_key: Option<String>,
    rpc_client: Arc<RpcClient>,
    pool_cache: Cache<String, Arc<RaydiumPoolInfo>>,
    #[allow(dead_code)]
    pool_keys_cache: Cache<String, Arc<RaydiumPoolKeys>>,
    pool_state_cache: Cache<String, Arc<RaydiumPoolState>>,
    default_slippage_bps: u32,
    metrics: Arc<Metrics>,
    dataset_url: String,
    dataset_snapshot_path: Option<PathBuf>,
    dataset_cache_ttl: Duration,
    dataset_cache: Arc<RwLock<Option<CachedDataset>>>,
    rate_limit_until: Arc<Mutex<Option<Instant>>>,
    rate_limit_min: Duration,
    rate_limit_max: Duration,
}

#[derive(Clone, Copy, Debug)]
enum DatasetSource {
    Live,
    Snapshot,
    Embedded,
}

#[derive(Clone, Debug)]
struct CachedDataset {
    value: Arc<Value>,
    fetched_at: Instant,
    source: DatasetSource,
}

#[derive(Debug, Clone)]
pub struct RaydiumPoolInfo {
    pub id: String,
    pub program_id: String,
    pub mint_a: RaydiumMint,
    pub mint_b: RaydiumMint,
    pub price: f64,
    pub mint_amount_a: f64,
    pub mint_amount_b: f64,
    pub fee_rate: f64,
    pub tvl: f64,
    pub keys: Arc<RaydiumPoolKeys>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RaydiumMint {
    pub address: String,
    pub symbol: String,
    pub name: String,
    pub decimals: u8,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", crate = "serde")]
struct RaydiumPoolInfoPartial {
    pub id: String,
    pub program_id: String,
    pub mint_a: RaydiumMint,
    pub mint_b: RaydiumMint,
    pub price: f64,
    pub mint_amount_a: f64,
    pub mint_amount_b: f64,
    pub fee_rate: f64,
    pub tvl: f64,
}

#[derive(Debug, Deserialize)]
struct RaydiumPoolResponse {
    #[serde(default = "default_success_true")]
    success: bool,
    data: Vec<RaydiumPoolInfoPartial>,
}

fn default_success_true() -> bool {
    true
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", crate = "serde")]
pub struct RaydiumPoolKeys {
    pub program_id: String,
    pub id: String,
    pub authority: String,
    pub open_orders: String,
    pub target_orders: Option<String>,
    pub market_program_id: String,
    pub market_id: String,
    pub market_authority: String,
    pub market_base_vault: String,
    pub market_quote_vault: String,
    pub market_bids: String,
    pub market_asks: String,
    pub market_event_queue: String,
    pub lookup_table_account: Option<String>,
    pub vault: RaydiumVault,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct RaydiumVault {
    #[serde(rename = "A")]
    pub a: String,
    #[serde(rename = "B")]
    pub b: String,
}

#[derive(Debug, Deserialize)]
#[allow(dead_code)]
struct RaydiumPoolKeysResponse {
    #[allow(dead_code)]
    id: String,
    success: bool,
    data: Vec<RaydiumPoolKeys>,
}

#[derive(Debug, Clone)]
struct RaydiumPoolState {
    base_reserve: u128,
    quote_reserve: u128,
    trade_fee_numerator: u64,
    trade_fee_denominator: u64,
}

#[allow(dead_code)]
#[derive(BorshDeserialize, Debug)]
struct LiquidityStateLayoutV4 {
    pub status: u64,
    pub nonce: u64,
    pub max_order: u64,
    pub depth: u64,
    pub base_decimal: u64,
    pub quote_decimal: u64,
    pub state: u64,
    pub reset_flag: u64,
    pub min_size: u64,
    pub vol_max_cut_ratio: u64,
    pub amount_wave_ratio: u64,
    pub base_lot_size: u64,
    pub quote_lot_size: u64,
    pub min_price_multiplier: u64,
    pub max_price_multiplier: u64,
    pub system_decimal_value: u64,
    pub min_separate_numerator: u64,
    pub min_separate_denominator: u64,
    pub trade_fee_numerator: u64,
    pub trade_fee_denominator: u64,
    pub pnl_numerator: u64,
    pub pnl_denominator: u64,
    pub swap_fee_numerator: u64,
    pub swap_fee_denominator: u64,
    pub base_need_take_pnl: u64,
    pub quote_need_take_pnl: u64,
    pub quote_total_pnl: u64,
    pub base_total_pnl: u64,
    pub pool_open_time: u64,
    pub punish_pc_amount: u64,
    pub punish_coin_amount: u64,
    pub orderbook_to_init_time: u64,
    pub swap_base_in_amount: u128,
    pub swap_quote_out_amount: u128,
    pub swap_base2quote_fee: u64,
    pub swap_quote_in_amount: u128,
    pub swap_base_out_amount: u128,
    pub swap_quote2base_fee: u64,
    pub base_vault: Pubkey,
    pub quote_vault: Pubkey,
    pub base_mint: Pubkey,
    pub quote_mint: Pubkey,
    pub lp_mint: Pubkey,
    pub open_orders: Pubkey,
    pub market_id: Pubkey,
    pub market_program_id: Pubkey,
    pub target_orders: Pubkey,
    pub withdraw_queue: Pubkey,
    pub lp_vault: Pubkey,
    pub owner: Pubkey,
    pub lp_reserve: u64,
    pub padding: [u64; 3],
}

impl RaydiumConnector {
    fn cache_key(a: &str, b: &str) -> String {
        if a <= b {
            format!("{}-{}", a, b)
        } else {
            format!("{}-{}", b, a)
        }
    }

    pub fn new(config: &AppConfig, metrics: Arc<Metrics>) -> Result<Self> {
        let client = Client::builder()
            .timeout(Duration::from_secs(20))
            .user_agent("solana-arbitrage-engine/0.2 (raydium)")
            .build()
            .context("Failed to create Raydium HTTP client")?;

        let base_url = config.raydium_base_url().trim_end_matches('/').to_string();
        let rpc_url = config
            .rpc_http_urls
            .first()
            .cloned()
            .ok_or_else(|| anyhow!("RPC URL not found"))?;

        let rpc_client = Arc::new(RpcClient::new_with_timeout(
            rpc_url,
            Duration::from_secs(20),
        ));

        let pool_cache = Cache::builder()
            .time_to_live(CACHE_TTL)
            .max_capacity(1024)
            .build();
        let pool_keys_cache = Cache::builder()
            .time_to_live(CACHE_TTL)
            .max_capacity(1024)
            .build();
        let pool_state_cache = Cache::builder()
            .time_to_live(CACHE_TTL)
            .max_capacity(1024)
            .build();

        let (rate_limit_min_secs, rate_limit_max_secs) = config.raydium_rate_limit_bounds();
        let rate_limit_min = Duration::from_secs(rate_limit_min_secs);
        let rate_limit_max = Duration::from_secs(rate_limit_max_secs);
        let dataset_snapshot_path = config.raydium_dataset_snapshot_path();
        let dataset_cache_ttl = config.raydium_dataset_ttl();

        metrics.set_raydium_cooldown_active(false);

        Ok(Self {
            client,
            base_url,
            api_key: config.raydium_api_key(),
            rpc_client,
            pool_cache,
            pool_keys_cache,
            pool_state_cache,
            default_slippage_bps: config.max_slippage_bps.min(10_000),
            metrics,
            dataset_url: DEFAULT_DATASET_URL.to_string(),
            dataset_snapshot_path,
            dataset_cache_ttl,
            dataset_cache: Arc::new(RwLock::new(None)),
            rate_limit_until: Arc::new(Mutex::new(None)),
            rate_limit_min,
            rate_limit_max,
        })
    }

    #[cfg(test)]
    pub fn with_dataset_url(mut self, dataset_url: impl Into<String>) -> Self {
        self.dataset_url = dataset_url.into();
        self
    }

    async fn fetch_pool_from_api(
        &self,
        input_mint: &str,
        output_mint: &str,
    ) -> Result<Arc<RaydiumPoolInfo>> {
        if self.primary_cooldown_active().await {
            debug!("Raydium primary API cooldown is active, dataset fallback will be used");
            return self
                .fetch_pool_from_dataset(input_mint, output_mint, "cooldown")
                .await;
        }

        let url = format!(
            "{}/pools/info/mints?mint1={}&mint2={}",
            self.base_url, input_mint, output_mint
        );
        debug!("Raydium pool API call: {}", url);

        let mut request = self.client.get(&url).timeout(Duration::from_secs(20));
        if let Some(api_key) = &self.api_key {
            request = request.header("Authorization", format!("Bearer {}", api_key));
        }

        let started = Instant::now();
        let response = request.send().await;
        let elapsed = started.elapsed();
        self.metrics
            .record_component_latency("raydium_http_pool", elapsed.as_secs_f64());

        let pool_result = match response {
            Ok(resp) if resp.status().is_success() => {
                debug!("Raydium primary API successful status: {}", resp.status());
                let api_response: RaydiumPoolResponse = resp
                    .json()
                    .await
                    .context("Raydium pool JSON parse error")?;

                if !api_response.success {
                    self.metrics
                        .record_error("raydium.pool_response_unsuccessful");
                    return self
                        .fetch_pool_from_dataset(input_mint, output_mint, "primary_success_false")
                        .await;
                }

                let pool_info = api_response
                    .data
                    .into_iter()
                    .find(|p| {
                        (p.mint_a.address == input_mint && p.mint_b.address == output_mint)
                            || (p.mint_a.address == output_mint && p.mint_b.address == input_mint)
                    })
                    .ok_or_else(|| {
                        anyhow!("Raydium pool not found: {} -> {}", input_mint, output_mint)
                    })?;

                let pool_keys = self.fetch_pool_keys(&pool_info.id).await?;

                self.metrics.record_raydium_primary_success();
                self.clear_rate_limit().await;

                Ok(Arc::new(RaydiumPoolInfo {
                    id: pool_info.id,
                    program_id: pool_info.program_id,
                    mint_a: pool_info.mint_a,
                    mint_b: pool_info.mint_b,
                    price: pool_info.price,
                    mint_amount_a: pool_info.mint_amount_a,
                    mint_amount_b: pool_info.mint_amount_b,
                    fee_rate: pool_info.fee_rate,
                    tvl: pool_info.tvl,
                    keys: pool_keys,
                }))
            }
            Ok(resp) if resp.status() == StatusCode::TOO_MANY_REQUESTS => {
                let wait = self.retry_after_duration(resp.headers());
                warn!(
                    retry_secs = wait.as_secs(),
                    "Raydium primary API rate limit (429)"
                );
                self.metrics.record_raydium_rate_limit();
                self.apply_rate_limit(wait).await;
                self.fetch_pool_from_dataset(input_mint, output_mint, "rate_limited")
                    .await
            }
            Ok(resp) if resp.status().as_u16() == 404 => {
                debug!("Raydium primary API 404 falls on dataset");
                self.fetch_pool_from_dataset(input_mint, output_mint, "primary_404")
                    .await
            }
            Ok(resp) => {
                warn!(status = %resp.status(), "Raydium primary API error status");
                self.metrics.record_error("raydium.pool_http_status");
                self.fetch_pool_from_dataset(input_mint, output_mint, "primary_http_error")
                    .await
            }
            Err(err) => {
                warn!("Raydium primary API error: {}", err);
                self.metrics.record_error("raydium.pool_http_request");
                self.fetch_pool_from_dataset(input_mint, output_mint, "primary_request_error")
                    .await
            }
        }?;

        debug!("Raydium pool bulundu: {}", pool_result.id);

        Ok(pool_result)
    }

    #[allow(dead_code)]
    async fn fetch_pool_keys(&self, pool_id: &str) -> Result<Arc<RaydiumPoolKeys>> {
        if let Some(keys) = self.pool_keys_cache.get(pool_id) {
            return Ok(keys);
        }

        let url = format!("{}/pools/key/ids?ids={}", self.base_url, pool_id);
        let mut request = self.client.get(&url).timeout(Duration::from_secs(20));
        if let Some(api_key) = &self.api_key {
            request = request.header("Authorization", format!("Bearer {}", api_key));
        }

        let response = request
            .send()
            .await
            .context("Raydium pool key API call failed")?;

        if !response.status().is_success() {
            return Err(anyhow!(
                "Raydium pool key API error: {}",
                response.status()
            ));
        }

        let api_response: RaydiumPoolKeysResponse = response
            .json()
            .await
            .context("Raydium pool key JSON parse error")?;

        if !api_response.success {
            return Err(anyhow!("Raydium pool keys success=false: {}", pool_id));
        }

        let keys = api_response
            .data
            .into_iter()
            .find(|k| k.id == pool_id)
            .ok_or_else(|| anyhow!("Raydium pool keys not found: {}", pool_id))?;

        let keys = Arc::new(keys);
        self.pool_keys_cache
            .insert(pool_id.to_string(), keys.clone());
        Ok(keys)
    }

    async fn fetch_pool_from_dataset(
        &self,
        input_mint: &str,
        output_mint: &str,
        reason: &str,
    ) -> Result<Arc<RaydiumPoolInfo>> {
        let dataset = self.load_dataset(reason).await?;

        let pool = match self.pool_from_dataset_value(dataset.as_ref(), input_mint, output_mint) {
            Ok(pool) => Arc::new(pool),
            Err(err) => {
                warn!(
                    error = %err,
                    input = %input_mint,
                    output = %output_mint,
                    "Raydium dataset pool not found, embedded dataset will be used"
                );
                self.metrics
                    .record_error("raydium.pool_dataset_missing_pair");
                self.pool_from_embedded_dataset(input_mint, output_mint)?
            }
        };

        self.metrics.record_raydium_dataset_fallback(reason);
        Ok(pool)
    }

    fn pool_from_embedded_dataset(
        &self,
        input_mint: &str,
        output_mint: &str,
    ) -> Result<Arc<RaydiumPoolInfo>> {
        let dataset: Value = serde_json::from_str(EMBEDDED_RAYDIUM_DATASET)
            .context("Raydium embedded dataset parse error")?;
        self.pool_from_dataset_value(&dataset, input_mint, output_mint)
            .map(Arc::new)
    }

    fn pool_from_dataset_value(
        &self,
        dataset: &Value,
        input_mint: &str,
        output_mint: &str,
    ) -> Result<RaydiumPoolInfo> {
        let mut pools: Vec<Value> = dataset
            .get("official")
            .and_then(|v| v.as_array())
            .cloned()
            .unwrap_or_default();
        if let Some(extra) = dataset.get("unOfficial").and_then(|v| v.as_array()) {
            pools.extend(extra.clone());
        }

        let pool = pools
            .into_iter()
            .find(|p| {
                let base = p.get("baseMint").and_then(|v| v.as_str());
                let quote = p.get("quoteMint").and_then(|v| v.as_str());
                matches!((base, quote), (Some(base), Some(quote)) if
                    (base == input_mint && quote == output_mint)
                        || (base == output_mint && quote == input_mint))
            })
            .ok_or_else(|| {
                anyhow!(
                    "Raydium dataset pool yok: {} -> {}",
                    input_mint,
                    output_mint
                )
            })?;

        Self::materialize_dataset_pool(pool)
    }

    async fn load_dataset(&self, reason: &str) -> Result<Arc<Value>> {
        if let Some(dataset) = self.dataset_from_cache().await {
            return Ok(dataset);
        }

        if let Some(dataset) = self.load_dataset_from_snapshot().await {
            debug!(reason, "Raydium dataset snapshot is used");
            return Ok(dataset);
        }

        match self.fetch_dataset_from_primary().await {
            Ok(dataset) => Ok(dataset),
            Err(err) => {
                warn!(
                    %err,
                    reason,
                    "Raydium dataset could not be retrieved from live source, embedded dataset will be used"
                );
                let dataset: Value = serde_json::from_str(EMBEDDED_RAYDIUM_DATASET)
                    .context("Raydium embedded dataset parse error")?;
                let dataset = Arc::new(dataset);
                self.update_dataset_cache(dataset.clone(), DatasetSource::Embedded)
                    .await;
                Ok(dataset)
            }
        }
    }

    async fn dataset_from_cache(&self) -> Option<Arc<Value>> {
        let guard = self.dataset_cache.read().await;
        if let Some(existing) = guard.as_ref() {
            if existing.fetched_at.elapsed() <= self.dataset_cache_ttl {
                self.metrics.record_cache_hit("raydium_dataset");
                debug!(source = ?existing.source, "Raydium dataset cache hit");
                return Some(existing.value.clone());
            }
        }
        self.metrics.record_cache_miss("raydium_dataset");
        None
    }

    async fn update_dataset_cache(&self, value: Arc<Value>, source: DatasetSource) {
        let mut guard = self.dataset_cache.write().await;
        *guard = Some(CachedDataset {
            value,
            fetched_at: Instant::now(),
            source,
        });
    }

    async fn load_dataset_from_snapshot(&self) -> Option<Arc<Value>> {
        let Some(path) = &self.dataset_snapshot_path else {
            return None;
        };

        match fs::read_to_string(path).await {
            Ok(raw) => match serde_json::from_str::<Value>(&raw) {
                Ok(dataset) => {
                    let dataset = Arc::new(dataset);
                    self.update_dataset_cache(dataset.clone(), DatasetSource::Snapshot)
                        .await;
                    Some(dataset)
                }
                Err(err) => {
                    warn!(
                        error = %err,
                        path = %path.display(),
                        "Raydium dataset snapshot parse edilemedi"
                    );
                    None
                }
            },
            Err(err) if err.kind() == ErrorKind::NotFound => None,
            Err(err) => {
                warn!(
                    error = %err,
                    path = %path.display(),
                    "Failed to read Raydium dataset snapshot"
                );
                None
            }
        }
    }

    async fn fetch_dataset_from_primary(&self) -> Result<Arc<Value>> {
        let response = self
            .client
            .get(&self.dataset_url)
            .timeout(Duration::from_secs(120))
            .send()
            .await;

        match response {
            Ok(resp) if resp.status().is_success() => {
                debug!(status = %resp.status(), "Radium dataset response received");
                match resp.json::<Value>().await {
                    Ok(dataset) => {
                        let dataset = Arc::new(dataset);
                        self.update_dataset_cache(dataset.clone(), DatasetSource::Live)
                            .await;
                        self.persist_dataset_snapshot(dataset.as_ref()).await;
                        Ok(dataset)
                    }
                    Err(err) => {
                        self.metrics.record_error("raydium.pool_dataset_parse");
                        Err(err).context("Raydium dataset parse error")
                    }
                }
            }
            Ok(resp) => {
                self.metrics
                    .record_error("raydium.pool_dataset_http_status");
                Err(anyhow!("Raydium dataset HTTP error: {}", resp.status()))
            }
            Err(err) => {
                self.metrics.record_error("raydium.pool_dataset_request");
                Err(err).context("Raydium dataset request failed")
            }
        }
    }

    async fn persist_dataset_snapshot(&self, value: &Value) {
        let Some(path) = &self.dataset_snapshot_path else {
            return;
        };

        if let Some(parent) = path.parent() {
            if fs::metadata(parent).await.is_err() {
                if let Err(err) = fs::create_dir_all(parent).await {
                    warn!(
                        error = %err,
                        path = %parent.display(),
                        "Failed to create Raydium dataset snapshot directory"
                    );
                    return;
                }
            }
        }

        match serde_json::to_vec_pretty(value) {
            Ok(serialized) => {
                if let Err(err) = fs::write(path, serialized).await {
                    warn!(
                        error = %err,
                        path = %path.display(),
                        "Failed to write Raydium dataset snapshot"
                    );
                }
            }
            Err(err) => {
                warn!("Failed to serialize Raydium dataset snapshot: {}", err);
            }
        }
    }

    fn materialize_dataset_pool(pool: Value) -> Result<RaydiumPoolInfo> {
        let get_str = |key: &str| -> Result<String> {
            pool.get(key)
                .and_then(|v| v.as_str())
                .map(|s| s.to_string())
                .ok_or_else(|| anyhow!("Raydium dataset {} field does not exist", key))
        };

        let get_opt_str = |key: &str| -> Option<String> {
            pool.get(key)
                .and_then(|v| v.as_str())
                .map(|s| s.to_string())
        };

        let get_u8 = |key: &str| -> u8 {
            pool.get(key)
                .and_then(|v| v.as_u64())
                .map(|v| v as u8)
                .unwrap_or_default()
        };

        let base_mint = get_str("baseMint")?;
        let quote_mint = get_str("quoteMint")?;
        let program_id = get_str("programId")?;
        let pool_id = get_str("id")?;
        let authority = get_str("authority")?;
        let open_orders = get_str("openOrders")?;
        let market_program_id = get_str("marketProgramId")?;
        let market_id = get_str("marketId")?;
        let market_authority = get_str("marketAuthority")?;
        let market_base_vault = get_str("marketBaseVault")?;
        let market_quote_vault = get_str("marketQuoteVault")?;
        let market_bids = get_str("marketBids")?;
        let market_asks = get_str("marketAsks")?;
        let market_event_queue = get_str("marketEventQueue")?;
        let base_vault = get_str("baseVault")?;
        let quote_vault = get_str("quoteVault")?;

        let mint_a = RaydiumMint {
            address: base_mint.clone(),
            symbol: base_mint.clone(),
            name: base_mint.clone(),
            decimals: get_u8("baseDecimals"),
        };
        let mint_b = RaydiumMint {
            address: quote_mint.clone(),
            symbol: quote_mint.clone(),
            name: quote_mint.clone(),
            decimals: get_u8("quoteDecimals"),
        };

        let keys = Arc::new(RaydiumPoolKeys {
            program_id: program_id.clone(),
            id: pool_id.clone(),
            authority,
            open_orders,
            target_orders: get_opt_str("targetOrders"),
            market_program_id,
            market_id,
            market_authority,
            market_base_vault,
            market_quote_vault,
            market_bids,
            market_asks,
            market_event_queue,
            lookup_table_account: get_opt_str("lookupTableAccount"),
            vault: RaydiumVault {
                a: base_vault,
                b: quote_vault,
            },
        });

        let fee_rate = pool
            .get("lpFeeRate")
            .and_then(|v| v.as_f64())
            .unwrap_or(0.0);
        let price = pool
            .get("price")
            .and_then(|v| v.as_f64())
            .unwrap_or_default();
        let tvl = pool.get("tvl").and_then(|v| v.as_f64()).unwrap_or_default();

        Ok(RaydiumPoolInfo {
            id: pool_id,
            program_id,
            mint_a,
            mint_b,
            price,
            mint_amount_a: 0.0,
            mint_amount_b: 0.0,
            fee_rate,
            tvl,
            keys,
        })
    }

    async fn primary_cooldown_active(&self) -> bool {
        let mut guard = self.rate_limit_until.lock().await;
        if let Some(until) = *guard {
            if Instant::now() < until {
                return true;
            }
            *guard = None;
            self.metrics.set_raydium_cooldown_active(false);
        }
        false
    }

    async fn apply_rate_limit(&self, wait: Duration) {
        let mut guard = self.rate_limit_until.lock().await;
        let clamped = wait.max(self.rate_limit_min).min(self.rate_limit_max);
        *guard = Some(Instant::now() + clamped);
        self.metrics.set_raydium_cooldown_active(true);
    }

    async fn clear_rate_limit(&self) {
        let mut guard = self.rate_limit_until.lock().await;
        *guard = None;
        self.metrics.set_raydium_cooldown_active(false);
    }

    fn retry_after_duration(&self, headers: &HeaderMap) -> Duration {
        let parsed = headers
            .get(RETRY_AFTER)
            .and_then(|value| value.to_str().ok())
            .and_then(|raw| raw.parse::<u64>().ok())
            .map(Duration::from_secs)
            .unwrap_or(self.rate_limit_min);

        parsed.max(self.rate_limit_min).min(self.rate_limit_max)
    }

    pub async fn find_pool(
        &self,
        input_mint: &str,
        output_mint: &str,
    ) -> Result<Arc<RaydiumPoolInfo>> {
        if input_mint.eq_ignore_ascii_case(output_mint) {
            return Err(anyhow!(
                "Raydium pool request is invalid for the same mint: {}",
                input_mint
            ));
        }

        let key = Self::cache_key(input_mint, output_mint);
        if let Some(pool) = self.pool_cache.get(&key) {
            self.metrics.record_cache_hit("raydium_pool");
            return Ok(pool);
        }

        self.metrics.record_cache_miss("raydium_pool");

        let mut last_err: Option<anyhow::Error> = None;
        for (a, b) in [(input_mint, output_mint), (output_mint, input_mint)] {
            match self.fetch_pool_from_api(a, b).await {
                Ok(pool) => {
                    self.pool_cache.insert(key.clone(), pool.clone());
                    return Ok(pool);
                }
                Err(err) => {
                    warn!("Raydium pool fetch attempt failed: {}", err);
                    last_err = Some(err);
                }
            }
        }

        Err(last_err.unwrap_or_else(|| {
            anyhow!("Raydium pool not found: {} -> {}", input_mint, output_mint)
        }))
    }

    async fn load_pool_state(&self, pool: &RaydiumPoolInfo) -> Result<Arc<RaydiumPoolState>> {
        if let Some(state) = self.pool_state_cache.get(&pool.id) {
            self.metrics.record_cache_hit("raydium_pool_state");
            return Ok(state);
        }

        self.metrics.record_cache_miss("raydium_pool_state");

        let amm_id = match Pubkey::from_str(&pool.id) {
            Ok(pk) => pk,
            Err(_) => {
                debug!(pool_id = %pool.id, "Invalid Raydium pool ID, skipping");
                return Err(anyhow!("Invalid pool ID format: {}", pool.id));
            }
        };
        let base_vault = Pubkey::from_str(&pool.keys.vault.a).context("Vault A parse error")?;
        let quote_vault = Pubkey::from_str(&pool.keys.vault.b).context("Vault B parse error")?;

        let account = self
            .rpc_client
            .get_account(&amm_id)
            .await
            .context("Failed to obtain Raydium pool account")?;
        let layout = LiquidityStateLayoutV4::try_from_slice(&account.data)
            .context("Raydium pool state decode error")?;

        let (base_account, quote_account) = try_join!(
            self.rpc_client.get_account(&base_vault),
            self.rpc_client.get_account(&quote_vault)
        )?;

        let base_token =
            TokenAccount::unpack(&base_account.data).context("Base token account decode error")?;
        let quote_token = TokenAccount::unpack(&quote_account.data)
            .context("Quote token account decode error")?;

        let base_reserve =
            (base_token.amount as u128).saturating_sub(layout.base_need_take_pnl as u128);
        let quote_reserve =
            (quote_token.amount as u128).saturating_sub(layout.quote_need_take_pnl as u128);

        let state = Arc::new(RaydiumPoolState {
            base_reserve,
            quote_reserve,
            trade_fee_numerator: layout.trade_fee_numerator,
            trade_fee_denominator: layout.trade_fee_denominator,
        });
        self.pool_state_cache.insert(pool.id.clone(), state.clone());
        Ok(state)
    }

    fn calculate_output(
        &self,
        amount_in: u128,
        pool: &RaydiumPoolInfo,
        state: &RaydiumPoolState,
        input_mint: &str,
    ) -> Result<(u128, u32, u32)> {
        let input_is_a = input_mint == pool.mint_a.address;
        let (reserve_in, reserve_out, _decimals_in, _decimals_out) = if input_is_a {
            (
                state.base_reserve,
                state.quote_reserve,
                pool.mint_a.decimals,
                pool.mint_b.decimals,
            )
        } else {
            (
                state.quote_reserve,
                state.base_reserve,
                pool.mint_b.decimals,
                pool.mint_a.decimals,
            )
        };

        if reserve_in == 0 || reserve_out == 0 {
            return Err(anyhow!("Radidium reserve data is invalid"));
        }

        let fee_den = if state.trade_fee_denominator == 0 {
            10_000_u64
        } else {
            state.trade_fee_denominator
        } as u128;
        let fee_num = if state.trade_fee_denominator == 0 {
            (pool.fee_rate * 10_000.0).round() as u64
        } else {
            state.trade_fee_numerator
        } as u128;

        let amount_in_after_fee =
            amount_in.saturating_mul(fee_den.saturating_sub(fee_num)) / fee_den;
        if amount_in_after_fee == 0 {
            return Ok((0, 0, fee_basis_points(fee_num, fee_den)));
        }

        let numerator = amount_in_after_fee
            .checked_mul(reserve_out)
            .ok_or_else(|| anyhow!("Radium numerator overflow"))?;
        let denominator = reserve_in
            .checked_add(amount_in_after_fee)
            .ok_or_else(|| anyhow!("Raydium denominator overflow"))?;
        if denominator == 0 {
            return Err(anyhow!("Radium pool is invalid"));
        }

        let amount_out = numerator / denominator;

        // Price impact hesapla (float kullanarak)
        let ideal_out = if reserve_in > 0 {
            (amount_in_after_fee as f64) * (reserve_out as f64) / (reserve_in as f64)
        } else {
            0.0
        };
        let actual_out = amount_out as f64;
        let impact = if ideal_out > 0.0 {
            (((ideal_out - actual_out).max(0.0)) / ideal_out * 10_000.0).round() as u32
        } else {
            0
        };

        Ok((amount_out, impact, fee_basis_points(fee_num, fee_den)))
    }

    async fn ensure_fresh_state(
        &self,
        pool: &RaydiumPoolInfo,
        current_state: Arc<RaydiumPoolState>,
        price_impact_bps: u32,
    ) -> Result<Arc<RaydiumPoolState>> {
        if price_impact_bps < PRICE_IMPACT_REFRESH_THRESHOLD_BPS {
            return Ok(current_state);
        }

        debug!(
            "Price impact {} bps high, Raydium state cache is being refreshed: {}",
            price_impact_bps, pool.id
        );
        self.pool_state_cache.invalidate(&pool.id);
        self.load_pool_state(pool).await
    }

    fn build_swap_instruction(
        &self,
        pool: &RaydiumPoolInfo,
        user_source: &Pubkey,
        user_destination: &Pubkey,
        user_owner: &Pubkey,
        amount_in: u64,
        min_amount_out: u64,
    ) -> Result<Instruction> {
        let amm_program = Pubkey::from_str(&pool.program_id).context("Program id parse error")?;
        let amm_pool = match Pubkey::from_str(&pool.id) {
            Ok(pk) => pk,
            Err(_) => {
                debug!(pool_id = %pool.id, "Invalid Raydium pool ID format");
                return Err(anyhow!("Invalid pool ID: {}", pool.id));
            }
        };
        let amm_authority =
            Pubkey::from_str(&pool.keys.authority).context("Authority parse error")?;
        let amm_open_orders =
            Pubkey::from_str(&pool.keys.open_orders).context("Open orders parse error")?;
        // Raydium `coin_vault` her zaman havuzdaki base mint'i, `pc_vault` ise quote mint'i temsil eder.
        // Swap direction is derived from user account mints by the program, so
        // changing the vault order based on the input mint would produce an error.
        let amm_coin_vault =
            Pubkey::from_str(&pool.keys.vault.a).context("Vault A parse error")?;
        let amm_pc_vault = Pubkey::from_str(&pool.keys.vault.b).context("Vault B parse error")?;

        let market_program = Pubkey::from_str(&pool.keys.market_program_id)
            .context("Market program parse error")?;
        let market = Pubkey::from_str(&pool.keys.market_id).context("Market id parse error")?;
        let market_bids =
            Pubkey::from_str(&pool.keys.market_bids).context("Market bids parse error")?;
        let market_asks =
            Pubkey::from_str(&pool.keys.market_asks).context("Market asks parse error")?;
        let market_event_queue = Pubkey::from_str(&pool.keys.market_event_queue)
            .context("Market event queue parse error")?;
        let market_coin_vault = Pubkey::from_str(&pool.keys.market_base_vault)
            .context("Market base vault parse error")?;
        let market_pc_vault = Pubkey::from_str(&pool.keys.market_quote_vault)
            .context("Market quote vault parse error")?;
        let market_vault_signer = Pubkey::from_str(&pool.keys.market_authority)
            .context("Market authority parse error")?;

        let data = AmmInstruction::SwapBaseIn(SwapInstructionBaseIn {
            amount_in,
            minimum_amount_out: min_amount_out,
        })
        .pack()
        .context("Raydium instruction encode error")?;

        let accounts = vec![
            // spl token
            AccountMeta::new_readonly(spl_token::id(), false),
            // amm
            AccountMeta::new(amm_pool, false),
            AccountMeta::new_readonly(amm_authority, false),
            AccountMeta::new(amm_open_orders, false),
            AccountMeta::new(amm_coin_vault, false),
            AccountMeta::new(amm_pc_vault, false),
            // market
            AccountMeta::new_readonly(market_program, false),
            AccountMeta::new(market, false),
            AccountMeta::new(market_bids, false),
            AccountMeta::new(market_asks, false),
            AccountMeta::new(market_event_queue, false),
            AccountMeta::new(market_coin_vault, false),
            AccountMeta::new(market_pc_vault, false),
            AccountMeta::new_readonly(market_vault_signer, false),
            // user
            AccountMeta::new(*user_source, false),
            AccountMeta::new(*user_destination, false),
            AccountMeta::new_readonly(*user_owner, true),
        ];

        Ok(Instruction {
            program_id: amm_program,
            accounts,
            data,
        })
    }

    fn build_native_swap_plan(
        &self,
        req: &SwapRequest,
        pool: &RaydiumPoolInfo,
    ) -> Result<NativeSwapPlan> {
        let user_pubkey =
            Pubkey::from_str(&req.user_public_key).context("User pubkey parse error")?;
        let input_mint =
            Pubkey::from_str(&req.quote_response.input_mint).context("Input mint parse error")?;
        let output_mint = Pubkey::from_str(&req.quote_response.output_mint)
            .context("Output mint parse error")?;

        let user_source = get_associated_token_address(&user_pubkey, &input_mint);
        let user_destination = get_associated_token_address(&user_pubkey, &output_mint);

        let amount_in = u64::try_from(req.quote_response.amount_in_base_units)
            .map_err(|_| anyhow!("Raydium swap amount_in u64 overflow"))?;
        let slippage_bps = req
            .slippage_bps
            .unwrap_or(self.default_slippage_bps)
            .min(10_000);
        let slippage_multiplier = 10_000_u128.saturating_sub(slippage_bps as u128);
        let min_out_u128 = req
            .quote_response
            .amount_out_base_units
            .saturating_mul(slippage_multiplier)
            / 10_000_u128;
        let min_out = std::cmp::max(1, u64::try_from(min_out_u128).unwrap_or(u64::MAX));

        let swap_ix = self.build_swap_instruction(
            pool,
            &user_source,
            &user_destination,
            &user_pubkey,
            amount_in,
            min_out,
        )?;

        let mut instructions = Vec::new();
        instructions.push(ComputeBudgetInstruction::set_compute_unit_limit(
            MIN_COMPUTE_UNIT_LIMIT,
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

    async fn ensure_native_source_account(
        &self,
        req: &SwapRequest,
        plan: &mut NativeSwapPlan,
    ) -> Result<()> {
        if req.quote_response.input_mint != SOL_MINT {
            return Ok(());
        }

        let user_pubkey =
            Pubkey::from_str(&req.user_public_key).context("User pubkey parse error")?;
        let sol_mint = Pubkey::from_str(SOL_MINT).expect("SOL mint static");
        let ata = get_associated_token_address(&user_pubkey, &sol_mint);

        let rent_lamports = self
            .rpc_client
            .get_minimum_balance_for_rent_exemption(TokenAccount::LEN)
            .await
            .context("Raydium SOL ATA rent account could not be obtained")?;
        let amount_in = u64::try_from(req.quote_response.amount_in_base_units)
            .map_err(|_| anyhow!("Raydium native SOL amount_in u64 overflow"))?;

        let existing_account = self.rpc_client.get_account(&ata).await.ok();

        let mut setup_ixs: Vec<Instruction> = Vec::new();

        let required_total = rent_lamports
            .checked_add(amount_in)
            .ok_or_else(|| anyhow!("Raydium SOL wrap lamport overflow"))?;

        match existing_account {
            Some(account) => {
                let current = account.lamports;
                let needed = required_total.saturating_sub(current);
                if needed > 0 {
                    setup_ixs.push(system_instruction::transfer(&user_pubkey, &ata, needed));
                }
            }
            None => {
                setup_ixs.push(create_associated_token_account(
                    &user_pubkey,
                    &user_pubkey,
                    &sol_mint,
                    &spl_token::id(),
                ));
                setup_ixs.push(system_instruction::transfer(
                    &user_pubkey,
                    &ata,
                    required_total,
                ));
            }
        }

        setup_ixs.push(
            spl_token::instruction::sync_native(&spl_token::id(), &ata)
                .context("Failed to create Raydium native SOL sync instruction")?,
        );

        if setup_ixs.is_empty() {
            return Ok(());
        }

        if let Some(swap_ix) = plan.instructions.pop() {
            plan.instructions.extend(setup_ixs);
            plan.instructions.push(swap_ix);
        } else {
            plan.instructions.extend(setup_ixs);
        }

        info!(
            "Preparing Raydium wrap SOL: owner={} ata={} amount_in={}",
            user_pubkey, ata, amount_in
        );

        Ok(())
    }

    async fn ensure_user_destination_account(
        &self,
        req: &SwapRequest,
        plan: &mut NativeSwapPlan,
    ) -> Result<()> {
        let user_pubkey =
            Pubkey::from_str(&req.user_public_key).context("User pubkey parse error")?;
        let output_mint = Pubkey::from_str(&req.quote_response.output_mint)
            .context("Output mint parse error")?;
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
            "Creating Raydium ATA: owner={} mint={}",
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
impl DexConnector for RaydiumConnector {
    fn source(&self) -> DexSource {
        DexSource::Raydium
    }

    async fn quote(&self, req: QuoteRequest) -> Result<QuoteResponse> {
        debug!(
            "Raydium quote request: {} -> {} ({})",
            req.input_mint, req.output_mint, req.amount_in_base_units
        );

        if req.input_mint.eq_ignore_ascii_case(&req.output_mint) {
            return Err(anyhow!(
                "Raydium swap is not supported between the same mint: {}",
                req.input_mint
            ));
        }

        let pool = self.find_pool(&req.input_mint, &req.output_mint).await?;
        let state = self.load_pool_state(pool.as_ref()).await?;

        let (amount_out, price_impact_bps, fees_total_bps) = self.calculate_output(
            req.amount_in_base_units,
            pool.as_ref(),
            state.as_ref(),
            &req.input_mint,
        )?;

        // If price impact high, refresh state once
        let (amount_out, price_impact_bps) =
            if price_impact_bps >= PRICE_IMPACT_REFRESH_THRESHOLD_BPS {
                let fresh_state = self
                    .ensure_fresh_state(pool.as_ref(), state.clone(), price_impact_bps)
                    .await?;
                let (fresh_out, fresh_impact, _fees) = self.calculate_output(
                    req.amount_in_base_units,
                    pool.as_ref(),
                    fresh_state.as_ref(),
                    &req.input_mint,
                )?;
                (fresh_out, fresh_impact)
            } else {
                (amount_out, price_impact_bps)
            };

        debug!(
            "Raydium quote result: {} -> {} lamports (pool: {}, impact={}bps, fees={}bps)",
            req.amount_in_base_units, amount_out, pool.id, price_impact_bps, fees_total_bps
        );

        Ok(QuoteResponse {
            input_mint: req.input_mint,
            output_mint: req.output_mint,
            amount_in_base_units: req.amount_in_base_units,
            amount_out_base_units: amount_out,
            price_impact_bps,
            fees_total_bps,
            source: DexSource::Raydium,
            route_plan: None,
        })
    }

    async fn swap_plan(&self, req: SwapRequest) -> Result<NativeSwapPlan> {
        if req
            .quote_response
            .input_mint
            .eq_ignore_ascii_case(&req.quote_response.output_mint)
        {
            return Err(anyhow!(
                "Raydium swap cannot be planned between the same mint: {}",
                req.quote_response.input_mint
            ));
        }

        let pool = self
            .find_pool(
                &req.quote_response.input_mint,
                &req.quote_response.output_mint,
            )
            .await?;
        let mut plan = self.build_native_swap_plan(&req, pool.as_ref())?;
        self.ensure_native_source_account(&req, &mut plan).await?;
        self.ensure_user_destination_account(&req, &mut plan)
            .await?;
        Ok(plan)
    }

    async fn swap(&self, req: SwapRequest) -> Result<SwapResponse> {
        info!(
            "🚀 Raydium native swap starts: {} -> {} ({})",
            req.quote_response.input_mint,
            req.quote_response.output_mint,
            req.quote_response.amount_in_base_units
        );
        let plan = self.swap_plan(req.clone()).await?;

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
            "✅ Raydium swap transaction ready: ix={}",
            plan.instructions.len()
        );

        Ok(SwapResponse {
            transaction_base64,
            signature: None,
            transaction_signature: None,
        })
    }
}

fn fee_basis_points(numerator: u128, denominator: u128) -> u32 {
    if denominator == 0 {
        return 0;
    }
    ((numerator as f64 / denominator as f64) * 10_000.0).round() as u32
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct SwapInstructionBaseIn {
    pub amount_in: u64,
    pub minimum_amount_out: u64,
}

#[repr(C)]
#[derive(Clone, Debug, PartialEq)]
enum AmmInstruction {
    SwapBaseIn(SwapInstructionBaseIn),
}

impl AmmInstruction {
    fn pack(&self) -> Result<Vec<u8>, anyhow::Error> {
        let mut buf = Vec::with_capacity(17);
        match self {
            AmmInstruction::SwapBaseIn(SwapInstructionBaseIn {
                amount_in,
                minimum_amount_out,
            }) => {
                buf.push(9);
                buf.extend_from_slice(&amount_in.to_le_bytes());
                buf.extend_from_slice(&minimum_amount_out.to_le_bytes());
            }
        }
        Ok(buf)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::app::{
        AppConfig, ExecutionMode, JitoConfig, JupConfig, Network, OrcaConfig, RaydiumConfig,
    };
    use httpmock::prelude::*;
    use solana_sdk::pubkey::Pubkey;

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
            priority_fee_microlamports: 1_000,
            max_slippage_bps: 200,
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

    fn test_connector() -> RaydiumConnector {
        let config = test_config();
        let metrics = Arc::new(Metrics::new().expect("metrics"));
        RaydiumConnector::new(&config, metrics).expect("connector")
    }

    fn sol_usdc_pool() -> RaydiumPoolInfo {
        let sol_mint = "So11111111111111111111111111111111111111112".to_string();
        let usdc_mint = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v".to_string();
        RaydiumPoolInfo {
            id: "SOL-USDC".to_string(),
            program_id: "RaydiumProgram".to_string(),
            mint_a: RaydiumMint {
                address: sol_mint,
                symbol: "SOL".into(),
                name: "Solana".into(),
                decimals: 9,
            },
            mint_b: RaydiumMint {
                address: usdc_mint,
                symbol: "USDC".into(),
                name: "USD Coin".into(),
                decimals: 6,
            },
            price: 20.0,
            mint_amount_a: 50.0,
            mint_amount_b: 1_000_000.0,
            fee_rate: 0.0025,
            tvl: 1_000_000.0,
            keys: Arc::new(RaydiumPoolKeys {
                program_id: String::new(),
                id: String::new(),
                authority: String::new(),
                open_orders: String::new(),
                target_orders: None,
                market_program_id: String::new(),
                market_id: String::new(),
                market_authority: String::new(),
                market_base_vault: String::new(),
                market_quote_vault: String::new(),
                market_bids: String::new(),
                market_asks: String::new(),
                market_event_queue: String::new(),
                lookup_table_account: None,
                vault: RaydiumVault {
                    a: String::new(),
                    b: String::new(),
                },
            }),
        }
    }

    fn sol_usdc_state() -> RaydiumPoolState {
        RaydiumPoolState {
            base_reserve: 50_000_000_000,     // 50 SOL
            quote_reserve: 1_000_000_000_000, // 1,000,000 USDC
            trade_fee_numerator: 25,
            trade_fee_denominator: 10_000,
        }
    }

    #[test]
    fn fee_bps_from_fraction() {
        assert_eq!(fee_basis_points(25, 10_000), 25);
        assert_eq!(fee_basis_points(0, 10_000), 0);
    }

    #[test]
    fn calculate_output_matches_constant_product_math() {
        let connector = test_connector();
        let pool = sol_usdc_pool();
        let state = sol_usdc_state();

        let amount_in = 5_000_000_000u128; // 5 SOL
        let (amount_out, price_impact_bps, fee_bps) = connector
            .calculate_output(amount_in, &pool, &state, &pool.mint_a.address)
            .expect("quote math");

        assert_eq!(amount_out, 90_702_432_370);
        assert_eq!(price_impact_bps, 907);
        assert_eq!(fee_bps, 25);
    }

    #[test]
    fn calculate_output_reverse_direction_consistency() {
        let connector = test_connector();
        let pool = sol_usdc_pool();
        let state = sol_usdc_state();

        let amount_in = 100_000_000_000u128; // 100,000 USDC
        let (amount_out, price_impact_bps, fee_bps) = connector
            .calculate_output(amount_in, &pool, &state, &pool.mint_b.address)
            .expect("quote math");

        assert_eq!(amount_out, 4_535_121_618);
        assert_eq!(price_impact_bps, 907);
        assert_eq!(fee_bps, 25);
        assert!(amount_out > 0);
    }

    #[test]
    fn swap_plan_contains_compute_budget_and_swap_ix() {
        let config = test_config();
        let metrics = Arc::new(Metrics::new().expect("metrics"));
        let connector = RaydiumConnector::new(&config, metrics).expect("connector");

        let user = Pubkey::new_unique();
        let amm_program = Pubkey::new_unique();
        let amm_pool = Pubkey::new_unique();
        let authority = Pubkey::new_unique();
        let open_orders = Pubkey::new_unique();
        let vault_a = Pubkey::new_unique();
        let vault_b = Pubkey::new_unique();
        let market_program = Pubkey::new_unique();
        let market = Pubkey::new_unique();
        let market_bids = Pubkey::new_unique();
        let market_asks = Pubkey::new_unique();
        let market_event_queue = Pubkey::new_unique();
        let market_base_vault = Pubkey::new_unique();
        let market_quote_vault = Pubkey::new_unique();
        let market_signer = Pubkey::new_unique();
        let mint_a = Pubkey::new_unique();
        let mint_b = Pubkey::new_unique();

        let pool = RaydiumPoolInfo {
            id: amm_pool.to_string(),
            program_id: amm_program.to_string(),
            mint_a: RaydiumMint {
                address: mint_a.to_string(),
                symbol: "TKNA".into(),
                name: "Token A".into(),
                decimals: 9,
            },
            mint_b: RaydiumMint {
                address: mint_b.to_string(),
                symbol: "TKNB".into(),
                name: "Token B".into(),
                decimals: 6,
            },
            price: 1.23,
            mint_amount_a: 0.0,
            mint_amount_b: 0.0,
            fee_rate: 0.003,
            tvl: 1_000_000.0,
            keys: Arc::new(RaydiumPoolKeys {
                program_id: amm_program.to_string(),
                id: amm_pool.to_string(),
                authority: authority.to_string(),
                open_orders: open_orders.to_string(),
                target_orders: None,
                market_program_id: market_program.to_string(),
                market_id: market.to_string(),
                market_authority: market_signer.to_string(),
                market_base_vault: market_base_vault.to_string(),
                market_quote_vault: market_quote_vault.to_string(),
                market_bids: market_bids.to_string(),
                market_asks: market_asks.to_string(),
                market_event_queue: market_event_queue.to_string(),
                lookup_table_account: None,
                vault: RaydiumVault {
                    a: vault_a.to_string(),
                    b: vault_b.to_string(),
                },
            }),
        };

        let quote_response = QuoteResponse {
            input_mint: mint_a.to_string(),
            output_mint: mint_b.to_string(),
            amount_in_base_units: 1_000_000,
            amount_out_base_units: 950_000,
            price_impact_bps: 20,
            fees_total_bps: 30,
            source: DexSource::Raydium,
            route_plan: None,
        };

        let swap_req = SwapRequest {
            quote_response,
            user_public_key: user.to_string(),
            compute_unit_price: Some(5_000),
            prioritization_fee_lamports: Some(5_000),
            slippage_bps: Some(100),
        };

        let plan = connector
            .build_native_swap_plan(&swap_req, &pool)
            .expect("swap plan");

        assert_eq!(plan.payer, user);
        assert!(plan.instructions.len() >= 3);
        assert_eq!(
            plan.instructions[0],
            ComputeBudgetInstruction::set_compute_unit_limit(MIN_COMPUTE_UNIT_LIMIT)
        );
        assert_eq!(
            plan.instructions[1],
            ComputeBudgetInstruction::set_compute_unit_price(5_000)
        );
        let swap_ix = plan.instructions.last().unwrap();
        assert_eq!(swap_ix.program_id, amm_program);
        assert_eq!(swap_ix.accounts.len(), 17);
    }

    #[tokio::test]
    async fn fetch_pool_from_api_uses_fixture() {
        let server = MockServer::start();
        let fixture = include_str!("../../tests/fixtures/external/raydium_pools_info.json");
        let keys_fixture = include_str!("../../tests/fixtures/external/raydium_pool_keys.json");
        let usdc = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v";
        let sol = "So11111111111111111111111111111111111111112";
        let pool_id = "7ZDDJqzGwdrDam6DCe4k74vNysGEKM2Sxkrs9jwELSeN";

        let mock = server.mock(|when, then| {
            when.method(GET)
                .path("/pools/info/mints")
                .query_param("mint1", usdc)
                .query_param("mint2", sol);
            then.status(200)
                .header("content-type", "application/json")
                .body(fixture);
        });

        let key_mock = server.mock(|when, then| {
            when.method(GET)
                .path("/pools/key/ids")
                .query_param("ids", pool_id);
            then.status(200)
                .header("content-type", "application/json")
                .body(keys_fixture);
        });

        let mut config = test_config();
        config.raydium.base_url = Some(server.base_url());
        let metrics = Arc::new(Metrics::new().expect("metrics"));
        let connector = RaydiumConnector::new(&config, metrics).expect("connector");

        let pool = connector
            .fetch_pool_from_api(usdc, sol)
            .await
            .expect("pool fetched");

        mock.assert();
        key_mock.assert();
        assert_eq!(pool.id, "7ZDDJqzGwdrDam6DCe4k74vNysGEKM2Sxkrs9jwELSeN");
        assert!((pool.price - 0.01045).abs() < f64::EPSILON);
        assert_eq!(pool.mint_a.symbol, "USDC");
        assert_eq!(pool.mint_b.symbol, "SOL");
    }

    #[tokio::test]
    async fn swap_plan_keeps_canonical_vault_order() {
        let metrics = Arc::new(Metrics::new().expect("metrics"));
        let config = test_config();
        let connector = RaydiumConnector::new(&config, metrics).expect("connector");

        let user = Pubkey::new_unique();
        let amm_program = Pubkey::new_unique();
        let amm_pool = Pubkey::new_unique();
        let authority = Pubkey::new_unique();
        let open_orders = Pubkey::new_unique();
        let vault_a = Pubkey::new_unique();
        let vault_b = Pubkey::new_unique();
        let market_program = Pubkey::new_unique();
        let market = Pubkey::new_unique();
        let market_bids = Pubkey::new_unique();
        let market_asks = Pubkey::new_unique();
        let market_event_queue = Pubkey::new_unique();
        let market_base_vault = Pubkey::new_unique();
        let market_quote_vault = Pubkey::new_unique();
        let market_signer = Pubkey::new_unique();
        let mint_a = Pubkey::new_unique();
        let mint_b = Pubkey::new_unique();

        let pool = RaydiumPoolInfo {
            id: amm_pool.to_string(),
            program_id: amm_program.to_string(),
            mint_a: RaydiumMint {
                address: mint_a.to_string(),
                symbol: "TKNA".into(),
                name: "Token A".into(),
                decimals: 9,
            },
            mint_b: RaydiumMint {
                address: mint_b.to_string(),
                symbol: "TKNB".into(),
                name: "Token B".into(),
                decimals: 6,
            },
            price: 1.0,
            mint_amount_a: 0.0,
            mint_amount_b: 0.0,
            fee_rate: 0.003,
            tvl: 1_000_000.0,
            keys: Arc::new(RaydiumPoolKeys {
                program_id: amm_program.to_string(),
                id: amm_pool.to_string(),
                authority: authority.to_string(),
                open_orders: open_orders.to_string(),
                target_orders: None,
                market_program_id: market_program.to_string(),
                market_id: market.to_string(),
                market_authority: market_signer.to_string(),
                market_base_vault: market_base_vault.to_string(),
                market_quote_vault: market_quote_vault.to_string(),
                market_bids: market_bids.to_string(),
                market_asks: market_asks.to_string(),
                market_event_queue: market_event_queue.to_string(),
                lookup_table_account: None,
                vault: RaydiumVault {
                    a: vault_a.to_string(),
                    b: vault_b.to_string(),
                },
            }),
        };

        let quote_response = QuoteResponse {
            input_mint: mint_b.to_string(),
            output_mint: mint_a.to_string(),
            amount_in_base_units: 1_000_000,
            amount_out_base_units: 950_000,
            price_impact_bps: 20,
            fees_total_bps: 30,
            source: DexSource::Raydium,
            route_plan: None,
        };

        let swap_req = SwapRequest {
            quote_response,
            user_public_key: user.to_string(),
            compute_unit_price: None,
            prioritization_fee_lamports: None,
            slippage_bps: Some(50),
        };

        let plan = connector
            .build_native_swap_plan(&swap_req, &pool)
            .expect("swap plan");
        let swap_ix = plan.instructions.last().expect("swap ix");

        let expected_coin_vault = Pubkey::from_str(&pool.keys.vault.a).unwrap();
        let expected_pc_vault = Pubkey::from_str(&pool.keys.vault.b).unwrap();

        // Account metas 4 and 5 must follow the coin/pc vault order.
        assert_eq!(swap_ix.accounts[4].pubkey, expected_coin_vault);
        assert_eq!(swap_ix.accounts[5].pubkey, expected_pc_vault);
    }

    #[tokio::test]
    async fn fetch_pool_falls_back_to_dataset() {
        let server = MockServer::start();
        let dataset = include_str!("../../tests/fixtures/external/raydium_dataset.json");
        let usdc = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v";
        let sol = "So11111111111111111111111111111111111111112";

        let _primary = server.mock(|when, then| {
            when.method(GET)
                .path("/pools/info/mints")
                .query_param("mint1", usdc)
                .query_param("mint2", sol);
            then.status(404);
        });

        let dataset_path = "/v2/sdk/liquidity/mainnet.json";
        let dataset_url = format!("{}{}", server.base_url(), dataset_path);
        let dataset_mock = server.mock(|when, then| {
            when.method(GET).path(dataset_path);
            then.status(200)
                .header("content-type", "application/json")
                .body(dataset);
        });

        let mut config = test_config();
        config.raydium.base_url = Some(server.base_url());
        let metrics = Arc::new(Metrics::new().expect("metrics"));
        let connector = RaydiumConnector::new(&config, metrics)
            .expect("connector")
            .with_dataset_url(dataset_url);

        let pool = connector
            .fetch_pool_from_api(usdc, sol)
            .await
            .expect("pool fetched from dataset");

        dataset_mock.assert();
        assert_eq!(pool.id, "DatasetSOLUSDC");
        assert!((pool.price - 0.01055).abs() < f64::EPSILON);
        assert_eq!(pool.mint_a.address, usdc);
        assert_eq!(pool.mint_b.address, sol);
    }
}
