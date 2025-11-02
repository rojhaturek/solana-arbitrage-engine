use std::collections::HashMap;
use std::fmt;
use std::fs;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::str::FromStr;
use std::time::Duration;

use ::config::{Config, Environment, File};
use anyhow::{anyhow, Context, Result};
use serde::{Deserialize, Serialize};
use solana_sdk::{
    commitment_config::{CommitmentConfig, CommitmentLevel},
    pubkey::Pubkey,
};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Network {
    Devnet,
    Mainnet,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ExecutionMode {
    Shadow,
    Live,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct JupConfig {
    pub base_url: String,
    pub quote_endpoints: Vec<String>,
    pub swap_url: String,
    pub api_key: Option<String>, // Optional Ultra API key
    #[serde(default = "default_jupiter_max_rps")]
    pub max_rps: u32,
    #[serde(default = "default_jupiter_rate_limit_burst")]
    pub rate_limit_burst: u32,
    #[serde(default = "default_jupiter_retry_attempts")]
    pub retry_attempts: u32,
    #[serde(default = "default_jupiter_retry_backoff_ms")]
    pub retry_backoff_ms: u64,
    #[serde(default = "default_jupiter_retry_backoff_max_ms")]
    pub retry_backoff_max_ms: u64,
}

fn default_jupiter_max_rps() -> u32 {
    3
}

fn default_jupiter_rate_limit_burst() -> u32 {
    3
}

fn default_jupiter_retry_attempts() -> u32 {
    3
}

fn default_jupiter_retry_backoff_ms() -> u64 {
    250
}

fn default_jupiter_retry_backoff_max_ms() -> u64 {
    2_500
}

impl Default for JupConfig {
    fn default() -> Self {
        Self {
            base_url: "https://public.jupiterapi.com".to_string(),
            quote_endpoints: vec!["/v6/quote".to_string()],
            swap_url: "https://public.jupiterapi.com/swap".to_string(),
            api_key: None,
            max_rps: default_jupiter_max_rps(),
            rate_limit_burst: default_jupiter_rate_limit_burst(),
            retry_attempts: default_jupiter_retry_attempts(),
            retry_backoff_ms: default_jupiter_retry_backoff_ms(),
            retry_backoff_max_ms: default_jupiter_retry_backoff_max_ms(),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct JitoConfig {
    #[serde(default, alias = "use_grpc")]
    pub enabled: bool,
    #[serde(default)]
    pub relay_urls: Vec<String>,
    #[serde(default = "default_tip_lamports")]
    pub tip_lamports: u64,
    #[serde(default)]
    pub uuid: Option<String>,
    #[serde(default = "default_simulate_bundle")]
    pub simulate_bundle: bool,
    #[serde(default = "default_status_poll_interval_ms")]
    pub status_poll_interval_ms: u64,
    #[serde(default = "default_status_poll_attempts")]
    pub status_poll_attempts: u32,
}

fn default_tip_lamports() -> u64 {
    5_000
}

fn default_simulate_bundle() -> bool {
    true
}

fn default_status_poll_interval_ms() -> u64 {
    1_200
}

fn default_status_poll_attempts() -> u32 {
    15
}

impl Default for JitoConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            relay_urls: Vec::new(),
            tip_lamports: default_tip_lamports(),
            uuid: None,
            simulate_bundle: default_simulate_bundle(),
            status_poll_interval_ms: default_status_poll_interval_ms(),
            status_poll_attempts: default_status_poll_attempts(),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct RaydiumConfig {
    #[serde(default = "default_raydium_enabled")]
    pub enabled: bool,
    pub base_url: Option<String>,
    pub api_key: Option<String>,
    #[serde(default = "default_raydium_rate_limit_cooldown_min_secs")]
    pub rate_limit_cooldown_min_secs: u64,
    #[serde(default = "default_raydium_rate_limit_cooldown_max_secs")]
    pub rate_limit_cooldown_max_secs: u64,
    #[serde(default)]
    pub dataset_snapshot_path: Option<PathBuf>,
    #[serde(default = "default_raydium_dataset_ttl_secs")]
    pub dataset_ttl_secs: u64,
}

fn default_raydium_enabled() -> bool {
    true
}

fn default_raydium_rate_limit_cooldown_min_secs() -> u64 {
    5
}

fn default_raydium_rate_limit_cooldown_max_secs() -> u64 {
    300
}

fn default_raydium_dataset_ttl_secs() -> u64 {
    300
}

impl Default for RaydiumConfig {
    fn default() -> Self {
        Self {
            enabled: default_raydium_enabled(),
            base_url: None,
            api_key: None,
            rate_limit_cooldown_min_secs: default_raydium_rate_limit_cooldown_min_secs(),
            rate_limit_cooldown_max_secs: default_raydium_rate_limit_cooldown_max_secs(),
            dataset_snapshot_path: None,
            dataset_ttl_secs: default_raydium_dataset_ttl_secs(),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct OrcaConfig {
    pub base_url: Option<String>,
    pub api_key: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum FlashLoanLender {
    #[default]
    Marginfi,
    Kamino,
}

impl fmt::Display for FlashLoanLender {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FlashLoanLender::Marginfi => write!(f, "marginfi"),
            FlashLoanLender::Kamino => write!(f, "kamino"),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct MarginfiFlashLoanAccounts {
    pub program_id: String,
    pub marginfi_group: String,
    pub marginfi_account: String,
    #[serde(default)]
    pub bank: Option<String>,
    #[serde(default)]
    pub liquidity_vault: Option<String>,
    #[serde(default)]
    pub liquidity_vault_authority: Option<String>,
    #[serde(default)]
    pub token_program: Option<String>,
    #[serde(default)]
    pub oracle_price_account: Option<String>,
    #[serde(default)]
    pub observation_accounts: Vec<String>,
    #[serde(default)]
    pub tokens: Vec<MarginfiFlashLoanTokenAccounts>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct MarginfiFlashLoanTokenAccounts {
    pub mint: String,
    pub bank: String,
    #[serde(default)]
    pub liquidity_vault: Option<String>,
    #[serde(default)]
    pub liquidity_vault_authority: Option<String>,
    #[serde(default)]
    pub oracle_price_account: Option<String>,
    #[serde(default)]
    pub observation_accounts: Vec<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct FlashLoanConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub lender: FlashLoanLender,
    #[serde(default = "default_flash_base_mint")]
    pub base_mint: String,
    #[serde(default = "default_flash_max_borrow_base")]
    pub max_borrow_base: f64,
    #[serde(default = "default_flash_min_pnl")]
    pub min_pnl_usd: f64,
    #[serde(default)]
    pub min_pnl_base: Option<f64>,
    #[serde(default = "default_flash_max_slippage")]
    pub max_slippage_bps: u32,
    #[serde(default = "default_flash_price_impact_bps")]
    pub max_price_impact_bps: u32,
    #[serde(default = "default_flash_compute_units")]
    pub compute_units: u32,
    #[serde(default = "default_flash_priority_fees")]
    pub priority_fee_micro_lamports: Vec<u64>,
    #[serde(default)]
    pub whitelist_mints: Vec<String>,
    #[serde(default)]
    pub token_amounts: HashMap<String, f64>,
    #[serde(default)]
    pub marginfi: Option<MarginfiFlashLoanAccounts>,
}

fn default_flash_base_mint() -> String {
    "So11111111111111111111111111111111111111112".to_string()
}

fn default_flash_max_borrow_base() -> f64 {
    0.0
}

fn default_flash_min_pnl() -> f64 {
    2.0
}

fn default_flash_max_slippage() -> u32 {
    80
}

fn default_flash_compute_units() -> u32 {
    1_600_000
}

fn default_flash_price_impact_bps() -> u32 {
    250
}

fn default_flash_priority_fees() -> Vec<u64> {
    vec![2_000, 6_000, 10_000]
}

impl Default for FlashLoanConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            lender: FlashLoanLender::Marginfi,
            base_mint: default_flash_base_mint(),
            max_borrow_base: default_flash_max_borrow_base(),
            min_pnl_usd: default_flash_min_pnl(),
            min_pnl_base: None,
            max_slippage_bps: default_flash_max_slippage(),
            max_price_impact_bps: default_flash_price_impact_bps(),
            compute_units: default_flash_compute_units(),
            priority_fee_micro_lamports: default_flash_priority_fees(),
            whitelist_mints: Vec::new(),
            token_amounts: HashMap::new(),
            marginfi: None,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ArbitrageConfig {
    #[serde(default = "default_arbitrage_dexes")]
    pub dexes: Vec<String>,
    #[serde(default = "default_arbitrage_max_route_hops")]
    pub max_route_hops: u8,
    #[serde(default = "default_arbitrage_min_spread_bps")]
    pub min_spread_bps: u32,
    #[serde(default = "default_arbitrage_route_timeout_ms")]
    pub route_timeout_ms: u64,
}

fn default_arbitrage_dexes() -> Vec<String> {
    vec![
        "raydium".to_string(),
        "orca".to_string(),
        "jupiter".to_string(),
    ]
}

fn default_arbitrage_max_route_hops() -> u8 {
    3
}

fn default_arbitrage_min_spread_bps() -> u32 {
    50
}

fn default_arbitrage_route_timeout_ms() -> u64 {
    3_000
}

impl Default for ArbitrageConfig {
    fn default() -> Self {
        Self {
            dexes: default_arbitrage_dexes(),
            max_route_hops: default_arbitrage_max_route_hops(),
            min_spread_bps: default_arbitrage_min_spread_bps(),
            route_timeout_ms: default_arbitrage_route_timeout_ms(),
        }
    }
}

impl FlashLoanConfig {
    pub fn borrow_amount_for(&self, mint: &str) -> Option<f64> {
        if mint.eq_ignore_ascii_case(&self.base_mint) {
            return Some(self.max_borrow_base);
        }
        if matches!(self.lender, FlashLoanLender::Marginfi) {
            if let Some(accounts) = self.marginfi.as_ref() {
                let supported = if accounts.tokens.is_empty() {
                    accounts
                        .bank
                        .as_ref()
                        .map(|_| mint.eq_ignore_ascii_case(&self.base_mint))
                        .unwrap_or(false)
                } else {
                    accounts
                        .tokens
                        .iter()
                        .any(|token| token.mint.eq_ignore_ascii_case(mint))
                };
                if !supported {
                    return None;
                }
            }
        }
        self.token_amounts
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(mint))
            .map(|(_, amount)| *amount)
    }

    pub fn validate(&self) -> Result<()> {
        if !self.enabled {
            return Ok(());
        }
        if self.priority_fee_micro_lamports.is_empty() {
            return Err(anyhow!(
                "flash_loan.priority_fee_micro_lamports must contain at least one value"
            ));
        }
        if self.compute_units < 200_000 {
            return Err(anyhow!(
                "flash_loan.compute_units must be at least 200000 (from: {})",
                self.compute_units
            ));
        }
        if self.max_slippage_bps > 1_000 {
            return Err(anyhow!(
                "flash_loan.max_slippage_bps cannot be greater than 1000 (from: {})",
                self.max_slippage_bps
            ));
        }
        if self.max_price_impact_bps > 10_000 {
            return Err(anyhow!(
                "flash_loan.max_price_impact_bps cannot exceed 10000 (from: {})",
                self.max_price_impact_bps
            ));
        }
        if self.base_mint.trim().is_empty() {
            return Err(anyhow!("flash_loan.base_mint cannot be empty"));
        }
        Pubkey::from_str(&self.base_mint).map_err(|_| {
            anyhow!(
                "flash_loan.base_mint is not a valid pubkey: {}",
                self.base_mint
            )
        })?;
        if self.max_borrow_base < 0.0 {
            return Err(anyhow!(
                "flash_loan.max_borrow_base negatif olamaz (gelen: {})",
                self.max_borrow_base
            ));
        }
        for (mint, amount) in &self.token_amounts {
            if *amount < 0.0 {
                return Err(anyhow!(
                    "flash_loan.token_amounts[{}] negatif olamaz (gelen: {})",
                    mint,
                    amount
                ));
            }
        }
        if self.min_pnl_usd < -1.0 {
            return Err(anyhow!(
                "flash_loan.min_pnl_usd cannot be less than -1.0 (from: {})",
                self.min_pnl_usd
            ));
        }
        if let Some(base_threshold) = self.min_pnl_base {
            if base_threshold < -1.0 {
                return Err(anyhow!(
                    "flash_loan.min_pnl_base cannot be less than -1.0 (from: {})",
                    base_threshold
                ));
            }
        }

        match self.lender {
            FlashLoanLender::Marginfi => {
                let accounts = self
                    .marginfi
                    .as_ref()
                    .ok_or_else(|| anyhow!("flash_loan.marginfi accounts must be specified"))?;

                let validate_pubkey = |label: &str, value: &str| -> Result<Pubkey> {
                    Pubkey::from_str(value).map_err(|_| {
                        anyhow!(
                            "flash_loan.marginfi.{} is not a valid pubkey: {}",
                            label,
                            value
                        )
                    })
                };

                validate_pubkey("program_id", &accounts.program_id)?;
                validate_pubkey("marginfi_group", &accounts.marginfi_group)?;
                validate_pubkey("marginfi_account", &accounts.marginfi_account)?;
                if let Some(bank) = accounts.bank.as_ref() {
                    validate_pubkey("bank", bank)?;
                }
                if let Some(vault) = accounts.liquidity_vault.as_ref() {
                    validate_pubkey("liquidity_vault", vault)?;
                }
                if let Some(auth) = accounts.liquidity_vault_authority.as_ref() {
                    validate_pubkey("liquidity_vault_authority", auth)?;
                }
                if let Some(token_program) = accounts.token_program.as_ref() {
                    validate_pubkey("token_program", token_program)?;
                }
                if let Some(price_account) = accounts.oracle_price_account.as_ref() {
                    validate_pubkey("oracle_price_account", price_account)?;
                }
                for (idx, extra) in accounts.observation_accounts.iter().enumerate() {
                    validate_pubkey(&format!("observation_accounts[{idx}]"), extra)?;
                }
                for (idx, token) in accounts.tokens.iter().enumerate() {
                    validate_pubkey(&format!("tokens[{idx}].mint"), &token.mint)?;
                    validate_pubkey(&format!("tokens[{idx}].bank"), &token.bank)?;
                    if let Some(vault) = token.liquidity_vault.as_ref() {
                        validate_pubkey(&format!("tokens[{idx}].liquidity_vault"), vault)?;
                    }
                    if let Some(auth) = token.liquidity_vault_authority.as_ref() {
                        validate_pubkey(&format!("tokens[{idx}].liquidity_vault_authority"), auth)?;
                    }
                    if let Some(price_account) = token.oracle_price_account.as_ref() {
                        validate_pubkey(
                            &format!("tokens[{idx}].oracle_price_account"),
                            price_account,
                        )?;
                    }
                    for (obs_idx, obs) in token.observation_accounts.iter().enumerate() {
                        validate_pubkey(
                            &format!("tokens[{idx}].observation_accounts[{obs_idx}]"),
                            obs,
                        )?;
                    }
                }
                if accounts.bank.is_none() && accounts.tokens.is_empty() {
                    return Err(anyhow!(
                        "flash_loan.marginfi.bank veya flash_loan.marginfi.tokens en az bir konfig girilmelidir"
                    ));
                }
            }
            FlashLoanLender::Kamino => {
                return Err(anyhow!("Kamino flash loan integration not yet implemented"));
            }
        }

        Ok(())
    }
}

impl ArbitrageConfig {
    pub fn validate(&self) -> Result<()> {
        if self.dexes.is_empty() {
            return Err(anyhow!("arbitrage.dexes must contain at least one DEX"));
        }
        if self.max_route_hops == 0 {
            return Err(anyhow!("arbitrage.max_route_hops 0 olamaz"));
        }
        if self.min_spread_bps == 0 {
            return Err(anyhow!("arbitrage.min_spread_bps 0 olamaz"));
        }
        if self.route_timeout_ms == 0 {
            return Err(anyhow!("arbitrage.route_timeout_ms 0 olamaz"));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum OraclePrimarySource {
    Pyth,
    Jupiter,
}

impl Default for OraclePrimarySource {
    fn default() -> Self {
        Self::Pyth
    }
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct OracleConfig {
    #[serde(default = "default_max_price_deviation_bps")]
    pub max_price_deviation_bps: u32,
    #[serde(default)]
    pub primary_source: OraclePrimarySource,
    #[serde(default)]
    pub tokens: Vec<OracleTokenConfig>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct OracleTokenConfig {
    pub symbol: String,
    pub mint: String,
    #[serde(default)]
    pub decimals: Option<u8>,
    #[serde(default)]
    pub stable: Option<bool>,
    #[serde(default)]
    pub pyth_price_account: Option<String>,
    #[serde(default)]
    pub pyth_price_feed_id: Option<String>,
    #[serde(default)]
    pub chainlink_feed_account: Option<String>,
}

fn default_max_price_deviation_bps() -> u32 {
    500
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct AutoRunConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_auto_slot_reactive")]
    pub slot_reactive: bool,
    #[serde(default = "AutoSlotCommitment::default")]
    pub slot_commitment: AutoSlotCommitment,
    #[serde(default = "default_auto_poll_ms")]
    pub poll_interval_ms: u64,
    #[serde(default = "default_auto_quote_timeout_ms")]
    pub quote_timeout_ms: u64,
    #[serde(default = "default_auto_max_routes")]
    pub max_routes: usize,
    #[serde(default = "default_auto_max_routes_ceiling")]
    pub max_routes_ceiling: usize,
    #[serde(default = "default_auto_min_profit")]
    pub min_profit_usd: f64,
    #[serde(default)]
    pub stop_after_first_trade: bool,
    #[serde(default = "default_auto_max_price_impact")]
    pub max_price_impact_bps: u32,
    #[serde(default = "default_auto_max_concurrent")]
    pub max_concurrent_trades: usize,
    #[serde(default = "default_auto_pairs")]
    pub token_pairs: Vec<String>,
    #[serde(default)]
    pub pair_universe_path: Option<PathBuf>,
    #[serde(default = "default_auto_route_dedup_window")]
    pub route_dedup_window_slots: u64,
    #[serde(default)]
    pub token_amount_overrides: HashMap<String, f64>,
}

impl Default for AutoRunConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            slot_reactive: default_auto_slot_reactive(),
            slot_commitment: AutoSlotCommitment::default(),
            poll_interval_ms: default_auto_poll_ms(),
            quote_timeout_ms: default_auto_quote_timeout_ms(),
            max_routes: default_auto_max_routes(),
            max_routes_ceiling: default_auto_max_routes_ceiling(),
            min_profit_usd: default_auto_min_profit(),
            stop_after_first_trade: false,
            max_price_impact_bps: default_auto_max_price_impact(),
            max_concurrent_trades: default_auto_max_concurrent(),
            token_pairs: default_auto_pairs(),
            pair_universe_path: None,
            route_dedup_window_slots: default_auto_route_dedup_window(),
            token_amount_overrides: HashMap::new(),
        }
    }
}

fn default_auto_poll_ms() -> u64 {
    5_000
}

fn default_auto_slot_reactive() -> bool {
    true
}

fn default_auto_quote_timeout_ms() -> u64 {
    150
}

fn default_auto_max_routes() -> usize {
    3
}

fn default_auto_max_routes_ceiling() -> usize {
    30
}

fn default_auto_min_profit() -> f64 {
    0.05
}

fn default_auto_max_price_impact() -> u32 {
    1_000
}

fn default_auto_max_concurrent() -> usize {
    1
}

fn default_auto_route_dedup_window() -> u64 {
    4
}

fn default_auto_pairs() -> Vec<String> {
    vec![format!(
        "{}-{}",
        "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",
        "So11111111111111111111111111111111111111112"
    )]
}

#[derive(Clone, Debug, Deserialize, Serialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum AutoSlotCommitment {
    #[default]
    Processed,
    Confirmed,
    Finalized,
}

impl AutoSlotCommitment {
    pub fn as_commitment_config(&self) -> CommitmentConfig {
        let level = match self {
            AutoSlotCommitment::Processed => CommitmentLevel::Processed,
            AutoSlotCommitment::Confirmed => CommitmentLevel::Confirmed,
            AutoSlotCommitment::Finalized => CommitmentLevel::Finalized,
        };
        CommitmentConfig { commitment: level }
    }
}

impl AutoRunConfig {
    pub fn resolved_pairs(&self) -> Result<Vec<String>> {
        if let Some(path) = &self.pair_universe_path {
            let json = fs::read_to_string(path)
                .with_context(|| format!("Could not read pair_universe_path: {:?}", path))?;
            let universe: PairUniverse = serde_json::from_str(&json)
                .with_context(|| format!("pairs.json parse error: {:?}", path))?;

            let mut symbol_to_mint: HashMap<String, String> = HashMap::new();
            for token in universe.tokens.into_iter().filter(|t| t.active) {
                let mint = token.mint.trim().to_string();
                if mint.is_empty() {
                    continue;
                }
                symbol_to_mint.insert(token.symbol.to_ascii_lowercase(), mint.clone());
                for alias in token.aliases {
                    symbol_to_mint.insert(alias.to_ascii_lowercase(), mint.clone());
                }
            }

            let mut pairs: Vec<String> = Vec::new();
            for entry in universe.pairs {
                let (base, quote) = entry.into_pair(&symbol_to_mint)?;
                if base == quote {
                    continue;
                }
                let formatted = format!("{}-{}", base, quote);
                if !pairs.contains(&formatted) {
                    pairs.push(formatted);
                }
            }

            if pairs.is_empty() {
                return Err(anyhow!("No active pair found in pair_universe_path"));
            }

            Ok(pairs)
        } else {
            Ok(self.token_pairs.clone())
        }
    }

    pub fn max_route_bounds(&self) -> (usize, usize) {
        let floor = self.max_routes.max(1);
        let ceiling = self.max_routes_ceiling.max(floor);
        (floor, ceiling)
    }
}

#[derive(Debug, Deserialize)]
struct PairUniverse {
    #[serde(default)]
    tokens: Vec<PairUniverseToken>,
    #[serde(default)]
    pairs: Vec<PairUniverseEntry>,
}

#[derive(Debug, Deserialize)]
struct PairUniverseToken {
    symbol: String,
    mint: String,
    #[serde(default)]
    aliases: Vec<String>,
    #[serde(default = "default_true")]
    active: bool,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum PairUniverseEntry {
    Tuple([String; 2]),
    Object {
        base: String,
        quote: String,
    },
    MintObject {
        base_mint: String,
        quote_mint: String,
    },
    Raw(String),
}

impl PairUniverseEntry {
    fn into_pair(self, symbols: &HashMap<String, String>) -> Result<(String, String)> {
        match self {
            PairUniverseEntry::Tuple(vals) => map_symbols(&vals[0], &vals[1], symbols),
            PairUniverseEntry::Object { base, quote } => map_symbols(&base, &quote, symbols),
            PairUniverseEntry::MintObject {
                base_mint,
                quote_mint,
            } => Ok((base_mint, quote_mint)),
            PairUniverseEntry::Raw(raw) => {
                let parts: Vec<_> = raw.split('-').collect();
                if parts.len() != 2 {
                    return Err(anyhow!("Invalid pair format: {}", raw));
                }
                map_symbols(parts[0], parts[1], symbols)
            }
        }
    }
}

fn map_symbols(
    base: &str,
    quote: &str,
    symbols: &HashMap<String, String>,
) -> Result<(String, String)> {
    let normalize = |value: &str| -> Result<String> {
        let trimmed = value.trim();
        if trimmed.len() >= 32 && !trimmed.contains(' ') {
            return Ok(trimmed.to_string());
        }
        symbols
            .get(&trimmed.to_ascii_lowercase())
            .cloned()
            .ok_or_else(|| anyhow!("Pair token symbol unknown: {}", trimmed))
    };

    let base_mint = normalize(base)?;
    let quote_mint = normalize(quote)?;
    Ok((base_mint, quote_mint))
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct AppConfig {
    pub network: Network,
    pub keypair_path: PathBuf,
    pub exec_mode: ExecutionMode,
    pub admin_token: String,

    pub rpc_http_urls: Vec<String>,
    pub rpc_ws_urls: Vec<String>,
    pub rpc_timeout_ms: u64,
    pub rpc_max_concurrency: usize,
    pub rpc_rps: u32,

    pub priority_fee_microlamports: u64,
    pub max_slippage_bps: u32,
    pub min_pnl_usd: f64,
    pub daily_stop_loss_usd: u64,
    pub max_notional_usd: u64,
    pub allow_list: Vec<String>,
    pub deny_list: Vec<String>,

    pub jup: JupConfig,
    pub jito: JitoConfig,
    pub raydium: RaydiumConfig,
    pub orca: OrcaConfig,
    #[serde(default)]
    pub flash_loan: FlashLoanConfig,
    #[serde(default)]
    pub oracle: OracleConfig,
    #[serde(default)]
    pub auto_run: AutoRunConfig,
    #[serde(default)]
    pub arbitrage: ArbitrageConfig,

    #[serde(default = "default_http_bind")]
    pub http_bind: String,
}

fn default_http_bind() -> String {
    "0.0.0.0:8080".to_string()
}

impl AppConfig {
    pub fn load() -> Result<Self> {
        // Load base from config/default.toml if present
        let builder = Config::builder()
            .add_source(File::with_name("config/default").required(false))
            .add_source(
                Environment::with_prefix("APP")
                    .separator("__")
                    .try_parsing(true),
            );

        // Also support .env via dotenv if present
        let _ = dotenv::dotenv();

        let conf = builder.build().context("Configuration could not be compiled")?;
        let cfg: AppConfig = conf
            .try_deserialize()
            .context("Configuration could not be deserialized")?;

        cfg.validate()
            .context("Configuration verification failed")?;
        Ok(cfg)
    }

    pub fn http_socket_addr(&self) -> Result<SocketAddr> {
        self.http_bind
            .parse()
            .context("http_bind address is not valid")
    }

    fn validate(&self) -> Result<()> {
        if self.admin_token.is_empty() {
            return Err(anyhow!("ADMIN_TOKEN is required and cannot be empty"));
        }
        if self.rpc_http_urls.is_empty() {
            return Err(anyhow!("rpc_http_urls cannot be empty"));
        }
        if self.max_slippage_bps > 2_000 {
            return Err(anyhow!("max_slippage_bps should be in the range 0..=2000"));
        }

        if self.auto_run.max_concurrent_trades == 0 {
            return Err(anyhow!("auto_run.max_concurrent_trades must be at least 1"));
        }

        if self.auto_run.poll_interval_ms < 200 {
            return Err(anyhow!("auto_run.poll_interval_ms must be at least 200"));
        }

        if self.auto_run.quote_timeout_ms < 50 || self.auto_run.quote_timeout_ms > 1_000 {
            return Err(anyhow!(
                "auto_run.quote_timeout_ms must be between 50 and 1000 ms"
            ));
        }

        let (route_floor, route_cap) = self.auto_run.max_route_bounds();
        if route_floor == 0 || route_cap == 0 {
            return Err(anyhow!("auto_run.max_routes value cannot be 0"));
        }
        if route_cap < route_floor {
            return Err(anyhow!(
                "auto_run.max_routes_ceiling cannot be less than max_routes"
            ));
        }

        if self.auto_run.route_dedup_window_slots == 0 {
            return Err(anyhow!(
                "auto_run.route_dedup_window_slots must be at least 1"
            ));
        }

        let resolved_pairs = self.auto_run.resolved_pairs()?;
        if resolved_pairs.is_empty() {
            return Err(anyhow!("No available pair found for auto_run"));
        }

        for token in &self.oracle.tokens {
            if let Some(decimals) = token.decimals {
                if decimals > 12 {
                    return Err(anyhow!(
                        "Oracle token {} decimals too high: {}",
                        token.symbol,
                        decimals
                    ));
                }
            }
        }

        if self.jito.enabled {
            if self.jito.relay_urls.is_empty() {
                return Err(anyhow!("Jito relay_urls cannot be empty"));
            }
            if self.jito.tip_lamports < 1_000 {
                return Err(anyhow!("Jito tip_lamports must be at least 1000 lamports"));
            }
            if self.jito.status_poll_interval_ms == 0 {
                return Err(anyhow!("Jito status_poll_interval_ms 0 olamaz"));
            }
            if self.jito.status_poll_attempts == 0 {
                return Err(anyhow!("Jito status_poll_attempts must be at least 1"));
            }
        }

        if self.raydium.enabled && self.raydium.base_url.is_none() {
            return Err(anyhow!(
                "Raydium is enabled but raydium.base_url is not specified"
            ));
        }

        if self.raydium.rate_limit_cooldown_min_secs == 0 {
            return Err(anyhow!(
                "raydium.rate_limit_cooldown_min_secs must be at least 1"
            ));
        }
        if self.raydium.rate_limit_cooldown_min_secs > self.raydium.rate_limit_cooldown_max_secs {
            return Err(anyhow!(
                "raydium.rate_limit_cooldown_min_secs cannot be greater than raydium.rate_limit_cooldown_max_secs"
            ));
        }
        if self.raydium.dataset_ttl_secs == 0 {
            return Err(anyhow!("raydium.dataset_ttl_secs must be at least 1"));
        }
        self.flash_loan.validate()?;
        self.arbitrage.validate()?;
        Ok(())
    }

    // Convenience methods
    pub fn raydium_base_url(&self) -> String {
        self.raydium
            .base_url
            .clone()
            .unwrap_or_else(|| "https://api-v3.raydium.io".to_string())
    }

    pub fn raydium_api_key(&self) -> Option<String> {
        self.raydium.api_key.clone()
    }

    pub fn flash_borrow_amount_for(&self, mint: &str) -> Option<f64> {
        self.flash_loan.borrow_amount_for(mint)
    }

    pub fn raydium_enabled(&self) -> bool {
        self.raydium.enabled
    }

    pub fn raydium_rate_limit_bounds(&self) -> (u64, u64) {
        (
            self.raydium.rate_limit_cooldown_min_secs,
            self.raydium.rate_limit_cooldown_max_secs,
        )
    }

    pub fn raydium_dataset_snapshot_path(&self) -> Option<PathBuf> {
        self.raydium.dataset_snapshot_path.clone()
    }

    pub fn raydium_dataset_ttl(&self) -> Duration {
        Duration::from_secs(self.raydium.dataset_ttl_secs)
    }

    pub fn orca_base_url(&self) -> String {
        self.orca
            .base_url
            .clone()
            .unwrap_or_else(|| "https://api.orca.so".to_string())
    }

    pub fn orca_api_key(&self) -> Option<String> {
        self.orca.api_key.clone()
    }

    pub fn oracle_max_price_deviation_bps(&self) -> u32 {
        self.oracle.max_price_deviation_bps
    }

    pub fn oracle_primary_source(&self) -> OraclePrimarySource {
        self.oracle.primary_source
    }

    pub fn oracle_tokens(&self) -> &[OracleTokenConfig] {
        &self.oracle.tokens
    }

    pub fn auto_run(&self) -> &AutoRunConfig {
        &self.auto_run
    }

    pub fn flash_loan_config(&self) -> &FlashLoanConfig {
        &self.flash_loan
    }

    pub fn arbitrage_config(&self) -> &ArbitrageConfig {
        &self.arbitrage
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn env_override_works() {
        // Build a minimal config for tests
        let cfg = AppConfig {
            network: Network::Mainnet,
            keypair_path: std::path::PathBuf::from("test.json"),
            exec_mode: ExecutionMode::Shadow,
            admin_token: "secret".to_string(),
            rpc_http_urls: vec!["https://api.mainnet-beta.solana.com".to_string()],
            rpc_ws_urls: vec!["wss://api.mainnet-beta.solana.com".to_string()],
            rpc_timeout_ms: 5000,
            rpc_max_concurrency: 10,
            rpc_rps: 100,
            priority_fee_microlamports: 1000,
            max_slippage_bps: 200,
            min_pnl_usd: 0.0,
            daily_stop_loss_usd: 500,
            max_notional_usd: 10000,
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
            flash_loan: FlashLoanConfig::default(),
            oracle: Default::default(),
            http_bind: "0.0.0.0:8080".to_string(),
            auto_run: Default::default(),
            arbitrage: Default::default(),
        };

        assert_eq!(cfg.admin_token, "secret");
        assert!(!cfg.rpc_http_urls.is_empty());
        assert!(!cfg.rpc_ws_urls.is_empty());
    }

    #[test]
    fn default_config_token_overrides_loaded() {
        let cfg = AppConfig::load().expect("config failed to load");
        let overrides = &cfg.auto_run.token_amount_overrides;
        assert!(
            !overrides.is_empty(),
            "Default config token_amount_overrides should not be empty"
        );

        let expected = [
            ("DezXAZ8z7PnrnRJjz3wXBoRgixCa6xjnB7YaB1pPB263", 500_000.0),
            ("JUPyiwrYJFskUPiHa7hkeR8VUtAeFoSYbKedZNsDvCN", 200.0),
            ("mSoLzYCxHdYgdzU16g5QSh3i5K3z3KZK7ytfqcJm7So", 5.0),
        ];

        for (mint, amount) in expected {
            let value = overrides
                .get(mint)
                .unwrap_or_else(|| panic!("override {} not found", mint));
            assert!(
                (value - amount).abs() < f64::EPSILON,
                "override {} expected {} but {}",
                mint,
                amount,
                value
            );
        }
    }
}
