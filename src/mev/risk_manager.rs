#![forbid(unsafe_code)]

#[cfg(test)]
use anyhow::anyhow;
use anyhow::{Context, Result};
use async_trait::async_trait;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use serde::{Deserialize, Serialize};
use solana_client::rpc_client::RpcClient;
use solana_sdk::pubkey::Pubkey;
use spl_associated_token_account::get_associated_token_address;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;
use tokio::fs;
use tokio::sync::RwLock;
use tracing::{debug, error, info, warn};

use crate::oracle::types::AsyncPriceOracle;
use crate::risk::{PriceFallbackReporter, PythFallbackReport};

const SOL_MINT: &str = "So11111111111111111111111111111111111111112";
const USDC_MINT: &str = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v";
const LAMPORTS_PER_SOL: f64 = 1_000_000_000.0;
const MAX_PYTH_FALLBACK_REPORTS: usize = 64;

#[derive(Clone)]
pub struct RiskManagerInit {
    pub config: RiskManagerConfig,
    pub wallet_pubkey: Pubkey,
    pub rpc_client: Arc<RpcClient>,
    pub price_oracle: Arc<dyn AsyncPriceOracle>,
    pub state_path: PathBuf,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RiskManagerConfig {
    pub max_daily_loss_usd: f64,
    pub max_consecutive_errors: u32,
    pub error_cooldown_secs: u64,
    pub daily_loss_cooldown_secs: u64,
    /// Global position limit as percentage of total wallet value (0.0-1.0)
    pub max_position_percent: f64,
    /// Absolute USD cap per trade regardless of wallet size
    pub max_trade_notional_usd: f64,
    /// Hard slippage ceiling in basis points
    pub max_slippage_bps: u32,
    /// Hard price impact ceiling in basis points
    pub max_price_impact_bps: u32,
    /// Maximum ratio between expected profit margin (bps) and allowed slippage
    pub max_slippage_profit_ratio: f64,
    /// Minimum net profit required to attempt a trade
    pub min_expected_profit_usd: f64,
    /// Minimum profit required in base units (e.g. SOL, USDC)
    pub min_expected_profit_base: f64,
    #[serde(default)]
    pub tracked_tokens: Vec<TrackedTokenConfig>,
}

impl Default for RiskManagerConfig {
    fn default() -> Self {
        Self {
            max_daily_loss_usd: 100.0,
            max_consecutive_errors: 5,
            error_cooldown_secs: 300,
            daily_loss_cooldown_secs: 0,
            max_position_percent: 0.20,
            max_trade_notional_usd: 250.0,
            max_slippage_bps: 150,
            max_price_impact_bps: 400,
            max_slippage_profit_ratio: 0.6,
            min_expected_profit_usd: 0.25,
            min_expected_profit_base: 0.0,
            tracked_tokens: vec![
                TrackedTokenConfig {
                    symbol: "SOL".to_string(),
                    mint: SOL_MINT.to_string(),
                },
                TrackedTokenConfig {
                    symbol: "USDC".to_string(),
                    mint: USDC_MINT.to_string(),
                },
            ],
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TrackedTokenConfig {
    pub symbol: String,
    pub mint: String,
}

#[derive(Debug, Clone)]
struct TrackedToken {
    symbol: String,
    mint: Pubkey,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TokenBalanceSnapshot {
    pub symbol: String,
    pub mint: String,
    pub amount: f64,
    pub amount_usd: f64,
    #[serde(default)]
    pub native_amount: Option<f64>,
    #[serde(default)]
    pub wrapped_amount: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WalletSnapshot {
    pub timestamp: DateTime<Utc>,
    pub total_value_usd: f64,
    pub tokens: Vec<TokenBalanceSnapshot>,
}

impl WalletSnapshot {
    fn as_map(&self) -> HashMap<String, &TokenBalanceSnapshot> {
        let mut map = HashMap::new();
        for snapshot in &self.tokens {
            map.insert(snapshot.mint.clone(), snapshot);
        }
        map
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct RiskState {
    pub date: String,
    pub realized_pnl_usd: f64,
    pub unrealized_pnl_usd: f64,
    pub trade_count: u32,
    pub total_volume_usd: f64,
    pub consecutive_errors: u32,
    pub last_successful_trade: Option<DateTime<Utc>>,
    pub circuit_breaker_active: bool,
    pub error_cooldown_until: Option<DateTime<Utc>>,
    pub trading_paused_until: Option<DateTime<Utc>>,
    pub daily_loss_triggered: bool,
    pub wallet_snapshot: Option<WalletSnapshot>,
    #[serde(default)]
    pub pyth_fallback_reports: Vec<PythFallbackReport>,
}

impl RiskState {
    fn new_for_today() -> Self {
        Self {
            date: Self::current_ymd(),
            realized_pnl_usd: 0.0,
            unrealized_pnl_usd: 0.0,
            trade_count: 0,
            total_volume_usd: 0.0,
            consecutive_errors: 0,
            last_successful_trade: None,
            circuit_breaker_active: false,
            error_cooldown_until: None,
            trading_paused_until: None,
            daily_loss_triggered: false,
            wallet_snapshot: None,
            pyth_fallback_reports: Vec::new(),
        }
    }

    fn current_ymd() -> String {
        Utc::now().format("%Y-%m-%d").to_string()
    }

    fn rollover_if_needed(&mut self) -> bool {
        let today = Self::current_ymd();
        if self.date != today {
            self.date = today;
            self.realized_pnl_usd = 0.0;
            self.unrealized_pnl_usd = 0.0;
            self.trade_count = 0;
            self.total_volume_usd = 0.0;
            self.consecutive_errors = 0;
            self.error_cooldown_until = None;
            self.trading_paused_until = None;
            self.daily_loss_triggered = false;
            self.pyth_fallback_reports.clear();
            true
        } else {
            false
        }
    }
}

#[derive(Debug, Clone)]
pub struct TokenRequirement {
    pub mint: Pubkey,
    /// Amount in token units (not base units)
    pub amount: f64,
    pub decimals: u8,
    pub description: Option<String>,
}

impl TokenRequirement {
    pub fn with_lamports(
        mint: Pubkey,
        lamports: u128,
        decimals: u8,
        description: Option<String>,
    ) -> Self {
        let scale = 10u128.pow(decimals as u32) as f64;
        Self {
            mint,
            amount: lamports as f64 / scale,
            decimals,
            description,
        }
    }
}

#[derive(Debug, Clone)]
pub struct TradeContext {
    pub amount_usd: f64,
    pub expected_profit_usd: f64,
    pub estimated_slippage_bps: u32,
    pub slippage_tolerance_bps: u32,
    pub expected_profit_base: f64,
    pub price_impact_bps: u32,
    pub token_requirements: Vec<TokenRequirement>,
    pub price_validations: Vec<PriceValidationContext>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PriceValidationContext {
    pub dex: String,
    pub input_mint: String,
    pub output_mint: String,
    pub dex_price: f64,
    pub reference_price: f64,
    pub deviation_bps: f64,
    pub threshold_bps: u32,
    pub within_threshold: bool,
    pub source_count: usize,
}

pub struct RiskManager {
    config: RiskManagerConfig,
    state: Arc<RwLock<RiskState>>,
    rpc_client: Arc<RpcClient>,
    price_oracle: Arc<dyn AsyncPriceOracle>,
    wallet_pubkey: Pubkey,
    tracked_tokens: Vec<TrackedToken>,
    state_path: PathBuf,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RiskAssessment {
    pub approved: bool,
    pub risk_score: f64,
    pub risk_factors: Vec<RiskFactor>,
    pub recommendations: Vec<String>,
    #[serde(default)]
    pub wallet_snapshot: Option<WalletSnapshot>,
    #[serde(default)]
    pub realized_pnl_today: f64,
    #[serde(default)]
    pub unrealized_pnl_today: f64,
    #[serde(default)]
    pub consecutive_errors: u32,
    #[serde(default)]
    pub price_validations: Vec<PriceValidationContext>,
}

#[async_trait]
pub trait RiskEvaluator: Send + Sync {
    async fn assess_risk(&self, ctx: TradeContext) -> Result<RiskAssessment>;
    async fn record_successful_trade(&self, trade_amount_usd: f64, pnl_usd: f64) -> Result<()>;
    async fn record_failed_trade(&self, trade_amount_usd: f64, error_type: &str) -> Result<()>;
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RiskFactor {
    pub factor_type: RiskFactorType,
    pub severity: RiskSeverity,
    pub message: String,
    pub value: f64,
    pub threshold: f64,
}

#[async_trait]
impl RiskEvaluator for RiskManager {
    async fn assess_risk(&self, ctx: TradeContext) -> Result<RiskAssessment> {
        RiskManager::assess_risk(self, ctx).await
    }

    async fn record_successful_trade(&self, trade_amount_usd: f64, pnl_usd: f64) -> Result<()> {
        RiskManager::record_successful_trade(self, trade_amount_usd, pnl_usd).await
    }

    async fn record_failed_trade(&self, trade_amount_usd: f64, error_type: &str) -> Result<()> {
        RiskManager::record_failed_trade(self, trade_amount_usd, error_type).await
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RiskFactorType {
    CircuitBreaker,
    ConsecutiveErrors,
    DailyLoss,
    SlippageExceeded,
    PriceImpactExceeded,
    InsufficientLiquidity,
    HighVolatility,
    TradingPaused,
    BalanceTooLow,
    PositionLimit,
    ProfitTooLow,
    SlippageVsProfit,
    ReferencePriceDeviation,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RiskSeverity {
    Low,
    Medium,
    High,
    Critical,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RiskMetrics {
    pub consecutive_errors: u32,
    pub daily_pnl_usd: f64,
    pub circuit_breaker_active: bool,
    pub last_successful_trade: Option<DateTime<Utc>>,
    pub max_daily_loss_usd: f64,
    pub max_consecutive_errors: u32,
    pub cooldown_active: bool,
    pub wallet_snapshot: Option<WalletSnapshot>,
    pub trading_paused_until: Option<DateTime<Utc>>,
    pub pyth_fallback_reports: Vec<PythFallbackReport>,
}

impl RiskMetrics {
    pub fn compute_risk_score(&self) -> f64 {
        let mut risk_score: f64 = if self.circuit_breaker_active {
            1.0
        } else {
            0.0
        };

        if risk_score < 1.0 {
            if self.max_daily_loss_usd > 0.0 && self.daily_pnl_usd < 0.0 {
                let loss_ratio = (self.daily_pnl_usd.abs() / self.max_daily_loss_usd).min(1.0);
                risk_score += loss_ratio * 0.5;
            }

            if self.max_consecutive_errors > 0 {
                let error_ratio =
                    (self.consecutive_errors as f64 / self.max_consecutive_errors as f64).min(1.0);
                risk_score += error_ratio * 0.4;
            }

            let cooldown_active = self.cooldown_active
                || self
                    .trading_paused_until
                    .map(|until| until > Utc::now())
                    .unwrap_or(false);

            if cooldown_active {
                risk_score = risk_score.max(0.8);
            }

            if self
                .pyth_fallback_reports
                .iter()
                .any(|report| !report.valid)
            {
                risk_score = risk_score.max(0.75);
            }
        }

        risk_score.min(1.0)
    }
}

impl RiskManager {
    pub fn config(&self) -> RiskManagerConfig {
        self.config.clone()
    }

    pub async fn new(init: RiskManagerInit) -> Result<Self> {
        if let Some(parent) = init.state_path.parent() {
            if !parent.exists() {
                fs::create_dir_all(parent)
                    .await
                    .with_context(|| format!("Failed to create risk state directory: {:?}", parent))?;
            }
        }

        let tracked_tokens = init
            .config
            .tracked_tokens
            .iter()
            .map(|cfg| {
                let mint = Pubkey::from_str(&cfg.mint)
                    .with_context(|| format!("Invalid mint: {}", cfg.mint))?;
                Ok(TrackedToken {
                    symbol: cfg.symbol.clone(),
                    mint,
                })
            })
            .collect::<Result<Vec<_>>>()?;

        let mut state = Self::load_state(&init.state_path).await?;
        let _rolled = state.rollover_if_needed();

        Ok(Self {
            config: init.config,
            state: Arc::new(RwLock::new(state)),
            rpc_client: init.rpc_client,
            price_oracle: init.price_oracle,
            wallet_pubkey: init.wallet_pubkey,
            tracked_tokens,
            state_path: init.state_path,
        })
    }

    async fn load_state(path: &Path) -> Result<RiskState> {
        if fs::metadata(path).await.is_err() {
            return Ok(RiskState::new_for_today());
        }

        let data = fs::read_to_string(path)
            .await
            .with_context(|| format!("Failed to read risk state file: {:?}", path))?;
        let mut state: RiskState = serde_json::from_str(&data)
            .with_context(|| format!("Risk state parse edilemedi: {:?}", path))?;
        state.rollover_if_needed();
        Ok(state)
    }

    async fn persist_state(&self, state: &RiskState) -> Result<()> {
        let serialized = serde_json::to_string_pretty(state)?;
        fs::write(&self.state_path, serialized)
            .await
            .with_context(|| format!("Failed to write risk state: {:?}", self.state_path))
    }

    async fn refresh_wallet_snapshot(&self) -> Result<WalletSnapshot> {
        let now = Utc::now();
        let mut tokens = Vec::new();
        let mut total_usd = 0.0;

        for token in &self.tracked_tokens {
            let mut native_amount = None;
            let mut wrapped_amount = None;

            let amount = if token.mint.to_string() == SOL_MINT {
                let lamports = self
                    .rpc_client
                    .get_balance(&self.wallet_pubkey)
                    .with_context(|| "Could not get SOL balance")?;
                let sol_amount = lamports as f64 / LAMPORTS_PER_SOL;
                native_amount = Some(sol_amount);

                let ata = get_associated_token_address(&self.wallet_pubkey, &token.mint);
                let wrapped = match self.rpc_client.get_token_account_balance(&ata) {
                    Ok(balance) => balance.ui_amount.unwrap_or(0.0),
                    Err(err) => {
                        debug!(mint = %token.mint, error = %err, "Could not get WSOL balance");
                        0.0
                    }
                };
                if wrapped > 0.0 {
                    wrapped_amount = Some(wrapped);
                }
                sol_amount + wrapped
            } else {
                let ata = get_associated_token_address(&self.wallet_pubkey, &token.mint);
                match self.rpc_client.get_token_account_balance(&ata) {
                    Ok(balance) => balance.ui_amount.unwrap_or(0.0),
                    Err(err) => {
                        debug!(mint = %token.mint, error = %err, "Could not get token balance");
                        0.0
                    }
                }
            };

            let mint_str = token.mint.to_string();
            let price = match self
                .price_oracle
                .get_usd_price_with_fallback(&mint_str)
                .await
            {
                Ok(p) => Some(p),
                Err(err) => {
                    warn!(mint = %mint_str, error = %err, "Price could not be received");
                    None
                }
            };

            let amount_usd = price.map(|p| amount * p).unwrap_or(0.0);
            total_usd += amount_usd;

            tokens.push(TokenBalanceSnapshot {
                symbol: token.symbol.clone(),
                mint: mint_str,
                amount,
                amount_usd,
                native_amount,
                wrapped_amount,
            });
        }

        let snapshot = WalletSnapshot {
            timestamp: now,
            total_value_usd: total_usd,
            tokens,
        };

        let mut state = self.state.write().await;
        state.rollover_if_needed();
        state.wallet_snapshot = Some(snapshot.clone());
        let cloned_state = state.clone();
        drop(state);
        self.persist_state(&cloned_state).await?;

        Ok(snapshot)
    }

    async fn assess_with_snapshot(
        &self,
        ctx: TradeContext,
        snapshot: WalletSnapshot,
    ) -> Result<RiskAssessment> {
        let profit_margin_bps = if ctx.amount_usd.abs() < f64::EPSILON {
            0.0
        } else {
            (ctx.expected_profit_usd / ctx.amount_usd) * 10_000.0
        };

        let mut risk_factors = Vec::new();
        let mut recommendations = Vec::new();
        let mut risk_score: f64 = 0.0;
        let now = Utc::now();
        let token_map = snapshot.as_map();

        {
            let mut state = self.state.write().await;
            state.rollover_if_needed();

            if state.circuit_breaker_active {
                risk_factors.push(RiskFactor {
                    factor_type: RiskFactorType::CircuitBreaker,
                    severity: RiskSeverity::Critical,
                    message: "Circuit breaker active - operations stopped".to_string(),
                    value: 1.0,
                    threshold: 0.0,
                });
            }

            if let Some(until) = state.trading_paused_until {
                if until > now {
                    risk_factors.push(RiskFactor {
                        factor_type: RiskFactorType::TradingPaused,
                        severity: RiskSeverity::Critical,
                        message: format!(
                            "Must wait {} more seconds due to risk limit violation",
                            (until - now).num_seconds()
                        ),
                        value: (until - now).num_seconds() as f64,
                        threshold: 0.0,
                    });
                }
            }

            if let Some(until) = state.error_cooldown_until {
                if until > now {
                    risk_factors.push(RiskFactor {
                        factor_type: RiskFactorType::ConsecutiveErrors,
                        severity: RiskSeverity::High,
                        message: format!(
                            "Consecutive error limit exceeded, {} seconds must be waited",
                            (until - now).num_seconds()
                        ),
                        value: state.consecutive_errors as f64,
                        threshold: self.config.max_consecutive_errors as f64,
                    });
                }
            }

            if state.realized_pnl_usd <= -self.config.max_daily_loss_usd {
                risk_factors.push(RiskFactor {
                    factor_type: RiskFactorType::DailyLoss,
                    severity: RiskSeverity::Critical,
                    message: format!(
                        "Daily loss limit exceeded: {:.2} USD",
                        state.realized_pnl_usd
                    ),
                    value: state.realized_pnl_usd,
                    threshold: -self.config.max_daily_loss_usd,
                });
            }

            if state.consecutive_errors >= self.config.max_consecutive_errors {
                risk_factors.push(RiskFactor {
                    factor_type: RiskFactorType::ConsecutiveErrors,
                    severity: RiskSeverity::High,
                    message: format!(
                        "Number of consecutive errors too high: {}",
                        state.consecutive_errors
                    ),
                    value: state.consecutive_errors as f64,
                    threshold: self.config.max_consecutive_errors as f64,
                });
            }

            // Absolute and relative position sizing constraints
            if ctx.amount_usd > self.config.max_trade_notional_usd {
                risk_factors.push(RiskFactor {
                    factor_type: RiskFactorType::PositionLimit,
                    severity: RiskSeverity::High,
                    message: format!(
                        "Transaction exceeds notion limit: {:.2} USD > {:.2} USD",
                        ctx.amount_usd, self.config.max_trade_notional_usd
                    ),
                    value: ctx.amount_usd,
                    threshold: self.config.max_trade_notional_usd,
                });
            }

            let max_position_usd = snapshot.total_value_usd * self.config.max_position_percent;
            if !self.tracked_tokens.is_empty() && snapshot.total_value_usd <= f64::EPSILON {
                risk_factors.push(RiskFactor {
                    factor_type: RiskFactorType::BalanceTooLow,
                    severity: RiskSeverity::Critical,
                    message: "Wallet value too low or empty".to_string(),
                    value: snapshot.total_value_usd,
                    threshold: 10.0,
                });
            } else if snapshot.total_value_usd > f64::EPSILON && ctx.amount_usd > max_position_usd {
                risk_factors.push(RiskFactor {
                    factor_type: RiskFactorType::PositionLimit,
                    severity: RiskSeverity::High,
                    message: format!(
                        "Exceeds transaction size limit: {:.2} USD > {:.2} USD",
                        ctx.amount_usd, max_position_usd
                    ),
                    value: ctx.amount_usd,
                    threshold: max_position_usd,
                });
            }

            // Token level requirements
            for requirement in &ctx.token_requirements {
                let mint_str = requirement.mint.to_string();
                let available = token_map
                    .get(&mint_str)
                    .map(|snapshot| snapshot.amount)
                    .unwrap_or(0.0);

                if available + 1e-9 < requirement.amount {
                    risk_factors.push(RiskFactor {
                        factor_type: RiskFactorType::BalanceTooLow,
                        severity: RiskSeverity::High,
                        message: requirement
                            .description
                            .clone()
                            .unwrap_or_else(|| format!("Insufficient balance for {}", mint_str)),
                        value: available,
                        threshold: requirement.amount,
                    });
                }
            }

            for validation in &ctx.price_validations {
                if validation.within_threshold {
                    debug!(
                        dex = %validation.dex,
                        input = %validation.input_mint,
                        output = %validation.output_mint,
                        deviation_bps = validation.deviation_bps,
                        "Price verification is within the threshold"
                    );
                } else {
                    warn!(
                        dex = %validation.dex,
                        input = %validation.input_mint,
                        output = %validation.output_mint,
                        deviation_bps = validation.deviation_bps,
                        threshold_bps = validation.threshold_bps,
                        "DEX price deviates from reference oracle"
                    );
                    risk_factors.push(RiskFactor {
                        factor_type: RiskFactorType::ReferencePriceDeviation,
                        severity: RiskSeverity::High,
                        message: format!(
                            "{} price deviates {:.1} bps from reference oracle (limit {} bps)",
                            validation.dex, validation.deviation_bps, validation.threshold_bps
                        ),
                        value: validation.deviation_bps,
                        threshold: validation.threshold_bps as f64,
                    });
                }
            }

            // Profit vs slippage evaluation
            if ctx.expected_profit_usd < self.config.min_expected_profit_usd {
                risk_factors.push(RiskFactor {
                    factor_type: RiskFactorType::ProfitTooLow,
                    severity: RiskSeverity::Medium,
                    message: format!("Expected profit is too low: {:.4} USD", ctx.expected_profit_usd),
                    value: ctx.expected_profit_usd,
                    threshold: self.config.min_expected_profit_usd,
                });
            }

            if self.config.min_expected_profit_base > 0.0
                && ctx.expected_profit_base + f64::EPSILON < self.config.min_expected_profit_base
            {
                risk_factors.push(RiskFactor {
                    factor_type: RiskFactorType::ProfitTooLow,
                    severity: RiskSeverity::Medium,
                    message: format!(
                        "Expected profit too low: {:.6} base (limit {:.6})",
                        ctx.expected_profit_base, self.config.min_expected_profit_base
                    ),
                    value: ctx.expected_profit_base,
                    threshold: self.config.min_expected_profit_base,
                });
            }

            if self.config.max_price_impact_bps > 0
                && ctx.price_impact_bps > self.config.max_price_impact_bps
            {
                risk_factors.push(RiskFactor {
                    factor_type: RiskFactorType::PriceImpactExceeded,
                    severity: RiskSeverity::High,
                    message: format!(
                        "Price impact limit exceeded: {} bps (limit {} bps)",
                        ctx.price_impact_bps, self.config.max_price_impact_bps
                    ),
                    value: ctx.price_impact_bps as f64,
                    threshold: self.config.max_price_impact_bps as f64,
                });
            }

            if ctx.estimated_slippage_bps > self.config.max_slippage_bps {
                risk_factors.push(RiskFactor {
                    factor_type: RiskFactorType::SlippageExceeded,
                    severity: RiskSeverity::High,
                    message: format!(
                        "Slippage tolerance exceeded: {} bps (limit {} bps)",
                        ctx.estimated_slippage_bps, self.config.max_slippage_bps
                    ),
                    value: ctx.estimated_slippage_bps as f64,
                    threshold: self.config.max_slippage_bps as f64,
                });
            }

            if profit_margin_bps > 0.0
                && (ctx.estimated_slippage_bps as f64)
                    > profit_margin_bps * self.config.max_slippage_profit_ratio
            {
                risk_factors.push(RiskFactor {
                    factor_type: RiskFactorType::SlippageVsProfit,
                    severity: RiskSeverity::High,
                    message: format!(
                        "Slippage ({:.1} bps) more than {:.0}% of profit margin",
                        ctx.estimated_slippage_bps as f64,
                        self.config.max_slippage_profit_ratio * 100.0
                    ),
                    value: ctx.estimated_slippage_bps as f64,
                    threshold: profit_margin_bps * self.config.max_slippage_profit_ratio,
                });
            }

            // Update state snapshot before drop
            state.wallet_snapshot = Some(snapshot.clone());
            let clone = state.clone();
            drop(state);
            self.persist_state(&clone).await?;
        }

        // Derive risk score
        for factor in &risk_factors {
            let weight = match factor.severity {
                RiskSeverity::Low => 0.1,
                RiskSeverity::Medium => 0.25,
                RiskSeverity::High => 0.6,
                RiskSeverity::Critical => 1.0,
            };
            risk_score += weight;
        }
        risk_score = risk_score.min(1.0);

        let block_trade = risk_factors
            .iter()
            .any(|f| matches!(f.severity, RiskSeverity::High | RiskSeverity::Critical));
        let approved = !block_trade && risk_score < 0.8;

        if approved {
            recommendations.push("Transaction approved - within risk tolerance".to_string());
        } else {
            recommendations.push("Transaction rejected - risk limits exceeded".to_string());
            if risk_factors
                .iter()
                .any(|f| matches!(f.factor_type, RiskFactorType::PositionLimit))
            {
                recommendations.push("Reduce transaction size".to_string());
            }
            if risk_factors
                .iter()
                .any(|f| matches!(f.factor_type, RiskFactorType::ProfitTooLow))
            {
                recommendations.push("Look for opportunities with higher profit margins".to_string());
            }
            if risk_factors.iter().any(|f| {
                matches!(
                    f.factor_type,
                    RiskFactorType::SlippageExceeded
                        | RiskFactorType::SlippageVsProfit
                        | RiskFactorType::PriceImpactExceeded
                )
            }) {
                recommendations
                    .push("Reduce slip tolerance or change route selection".to_string());
            }
        }

        let state = self.state.read().await;
        Ok(RiskAssessment {
            approved,
            risk_score,
            risk_factors,
            recommendations,
            wallet_snapshot: Some(snapshot),
            realized_pnl_today: state.realized_pnl_usd,
            unrealized_pnl_today: state.unrealized_pnl_usd,
            consecutive_errors: state.consecutive_errors,
            price_validations: ctx.price_validations.clone(),
        })
    }

    pub async fn assess_risk(&self, ctx: TradeContext) -> Result<RiskAssessment> {
        let snapshot = self.refresh_wallet_snapshot().await?;
        self.assess_with_snapshot(ctx, snapshot).await
    }

    #[cfg(test)]
    pub async fn assess_risk_with_snapshot(
        &self,
        ctx: TradeContext,
        snapshot: WalletSnapshot,
    ) -> Result<RiskAssessment> {
        self.assess_with_snapshot(ctx, snapshot).await
    }

    pub async fn record_successful_trade(&self, trade_amount_usd: f64, pnl_usd: f64) -> Result<()> {
        let mut state = self.state.write().await;
        state.rollover_if_needed();
        state.consecutive_errors = 0;
        state.last_successful_trade = Some(Utc::now());
        state.circuit_breaker_active = false;
        state.error_cooldown_until = None;
        state.daily_loss_triggered = false;
        state.trade_count = state.trade_count.saturating_add(1);
        state.total_volume_usd += trade_amount_usd.max(0.0);
        state.realized_pnl_usd += pnl_usd;
        let cloned = state.clone();
        drop(state);
        self.persist_state(&cloned).await
    }

    pub async fn record_failed_trade(&self, trade_amount_usd: f64, error_type: &str) -> Result<()> {
        let mut state = self.state.write().await;
        state.rollover_if_needed();
        state.total_volume_usd += trade_amount_usd.max(0.0);
        state.consecutive_errors = state.consecutive_errors.saturating_add(1);
        warn!(
            consecutive_errors = state.consecutive_errors,
            error = %error_type,
            "Failed transaction logged"
        );

        if state.consecutive_errors >= self.config.max_consecutive_errors {
            let cooldown = ChronoDuration::seconds(self.config.error_cooldown_secs as i64);
            state.error_cooldown_until = Some(Utc::now() + cooldown);
            state.circuit_breaker_active = true;
        }

        let cloned = state.clone();
        drop(state);
        self.persist_state(&cloned).await
    }

    pub async fn record_pyth_fallback(&self, report: PythFallbackReport) -> Result<()> {
        let mut state = self.state.write().await;
        state.rollover_if_needed();
        state.pyth_fallback_reports.push(report.clone());
        if state.pyth_fallback_reports.len() > MAX_PYTH_FALLBACK_REPORTS {
            let excess = state.pyth_fallback_reports.len() - MAX_PYTH_FALLBACK_REPORTS;
            state.pyth_fallback_reports.drain(0..excess);
        }
        let cloned = state.clone();
        drop(state);
        self.persist_state(&cloned).await
    }

    pub async fn record_unrealized_pnl(&self, unrealized_pnl_usd: f64) -> Result<()> {
        let mut state = self.state.write().await;
        state.rollover_if_needed();
        state.unrealized_pnl_usd = unrealized_pnl_usd;
        let cloned = state.clone();
        drop(state);
        self.persist_state(&cloned).await
    }

    pub async fn check_daily_loss_limit(&self) -> Result<()> {
        let mut state = self.state.write().await;
        state.rollover_if_needed();
        if !state.daily_loss_triggered && state.realized_pnl_usd <= -self.config.max_daily_loss_usd
        {
            state.daily_loss_triggered = true;
            state.circuit_breaker_active = true;
            let cooldown = if self.config.daily_loss_cooldown_secs == 0 {
                None
            } else {
                Some(
                    Utc::now()
                        + ChronoDuration::seconds(self.config.daily_loss_cooldown_secs as i64),
                )
            };
            state.trading_paused_until = cooldown;
            warn!(
                "Daily loss limit triggered: {:.2}",
                state.realized_pnl_usd
            );
        }
        let cloned = state.clone();
        drop(state);
        self.persist_state(&cloned).await
    }

    pub async fn activate_circuit_breaker(&self, reason: &str) -> Result<()> {
        let mut state = self.state.write().await;
        state.circuit_breaker_active = true;
        state.trading_paused_until = Some(Utc::now() + ChronoDuration::minutes(5));
        error!("Circuit breaker activated: {}", reason);
        let cloned = state.clone();
        drop(state);
        self.persist_state(&cloned).await
    }

    pub async fn deactivate_circuit_breaker(&self) -> Result<()> {
        let mut state = self.state.write().await;
        state.circuit_breaker_active = false;
        state.error_cooldown_until = None;
        state.trading_paused_until = None;
        state.consecutive_errors = 0;
        info!("Circuit breaker deactivated");
        let cloned = state.clone();
        drop(state);
        self.persist_state(&cloned).await
    }

    pub async fn is_circuit_breaker_active(&self) -> bool {
        let state = self.state.read().await;
        state.circuit_breaker_active
    }

    pub async fn reset_daily_pnl(&self) -> Result<()> {
        let mut state = self.state.write().await;
        state.realized_pnl_usd = 0.0;
        state.unrealized_pnl_usd = 0.0;
        state.daily_loss_triggered = false;
        let cloned = state.clone();
        drop(state);
        self.persist_state(&cloned).await
    }

    pub async fn get_risk_metrics(&self) -> Result<RiskMetrics> {
        let state = self.state.read().await;
        Ok(RiskMetrics {
            consecutive_errors: state.consecutive_errors,
            daily_pnl_usd: state.realized_pnl_usd,
            circuit_breaker_active: state.circuit_breaker_active,
            last_successful_trade: state.last_successful_trade,
            max_daily_loss_usd: self.config.max_daily_loss_usd,
            max_consecutive_errors: self.config.max_consecutive_errors,
            cooldown_active: state
                .error_cooldown_until
                .map(|until| until > Utc::now())
                .unwrap_or(false),
            wallet_snapshot: state.wallet_snapshot.clone(),
            trading_paused_until: state.trading_paused_until,
            pyth_fallback_reports: state.pyth_fallback_reports.clone(),
        })
    }

    pub async fn get_wallet_snapshot(&self) -> Result<WalletSnapshot> {
        if let Some(snapshot) = self.state.read().await.wallet_snapshot.clone() {
            return Ok(snapshot);
        }
        self.refresh_wallet_snapshot().await
    }
}

#[async_trait]
impl PriceFallbackReporter for RiskManager {
    async fn report_pyth_fallback(&self, report: PythFallbackReport) -> Result<()> {
        self.record_pyth_fallback(report).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::oracle::types::AsyncPriceOracle;
    use async_trait::async_trait;
    use std::sync::Arc;

    struct MockOracle;

    #[async_trait]
    impl AsyncPriceOracle for MockOracle {
        async fn get_usd_price_async(&self, mint: &str) -> Result<f64> {
            self.get_usd_price_with_fallback(mint).await
        }

        async fn get_usd_price_with_fallback(&self, mint: &str) -> Result<f64> {
            match mint {
                SOL_MINT => Ok(100.0),
                USDC_MINT => Ok(1.0),
                _ => Err(anyhow!("unknown mint")),
            }
        }

        async fn get_price_confidence(&self, _mint: &str) -> Result<f64> {
            Ok(0.9)
        }
    }

    fn temp_state_path(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join("mevbot-risk-tests");
        std::fs::create_dir_all(&dir).unwrap();
        let unique = format!("{}_{}", name, Utc::now().timestamp_nanos_opt().unwrap_or(0));
        dir.join(unique)
    }

    async fn build_manager(config: RiskManagerConfig) -> RiskManager {
        let rpc_client = Arc::new(RpcClient::new("http://localhost:8899".to_string()));
        let oracle: Arc<dyn AsyncPriceOracle> = Arc::new(MockOracle);
        let init = RiskManagerInit {
            config,
            wallet_pubkey: Pubkey::default(),
            rpc_client,
            price_oracle: oracle,
            state_path: temp_state_path("risk_state.json"),
        };
        RiskManager::new(init).await.unwrap()
    }

    fn sample_snapshot() -> WalletSnapshot {
        WalletSnapshot {
            timestamp: Utc::now(),
            total_value_usd: 500.0,
            tokens: vec![
                TokenBalanceSnapshot {
                    symbol: "SOL".to_string(),
                    mint: SOL_MINT.to_string(),
                    amount: 2.0,
                    amount_usd: 200.0,
                    native_amount: Some(2.0),
                    wrapped_amount: None,
                },
                TokenBalanceSnapshot {
                    symbol: "USDC".to_string(),
                    mint: USDC_MINT.to_string(),
                    amount: 300.0,
                    amount_usd: 300.0,
                    native_amount: None,
                    wrapped_amount: None,
                },
            ],
        }
    }

    #[tokio::test]
    async fn rejects_when_slippage_exceeds_profit() {
        let manager = build_manager(RiskManagerConfig::default()).await;
        let ctx = TradeContext {
            amount_usd: 100.0,
            expected_profit_usd: 0.4,
            estimated_slippage_bps: 120,
            slippage_tolerance_bps: 200,
            expected_profit_base: 0.0,
            price_impact_bps: 120,
            token_requirements: vec![TokenRequirement {
                mint: Pubkey::from_str(SOL_MINT).unwrap(),
                amount: 1.0,
                decimals: 9,
                description: Some("amount of SOL".to_string()),
            }],
            price_validations: Vec::new(),
        };

        let assessment = manager
            .assess_risk_with_snapshot(ctx, sample_snapshot())
            .await
            .unwrap();
        assert!(!assessment.approved);
        assert!(assessment
            .risk_factors
            .iter()
            .any(|f| matches!(f.factor_type, RiskFactorType::SlippageVsProfit)));
    }

    #[tokio::test]
    async fn rejects_when_base_profit_too_low() {
        let config = RiskManagerConfig {
            min_expected_profit_base: 1.0,
            ..Default::default()
        };
        let manager = build_manager(config).await;
        let ctx = TradeContext {
            amount_usd: 400.0,
            expected_profit_usd: 4.0,
            estimated_slippage_bps: 25,
            slippage_tolerance_bps: 200,
            expected_profit_base: 0.2,
            price_impact_bps: 25,
            token_requirements: Vec::new(),
            price_validations: Vec::new(),
        };

        let assessment = manager
            .assess_risk_with_snapshot(ctx, sample_snapshot())
            .await
            .unwrap();
        assert!(!assessment.approved);
        assert!(assessment
            .risk_factors
            .iter()
            .any(|f| matches!(f.factor_type, RiskFactorType::ProfitTooLow)));
    }

    #[tokio::test]
    async fn consecutive_errors_trigger_cooldown() {
        let config = RiskManagerConfig::default();
        let max_errors = config.max_consecutive_errors;
        let manager = build_manager(config).await;
        manager
            .record_failed_trade(50.0, "network_error")
            .await
            .unwrap();
        manager
            .record_failed_trade(50.0, "network_error")
            .await
            .unwrap();
        manager
            .record_failed_trade(50.0, "network_error")
            .await
            .unwrap();
        manager
            .record_failed_trade(50.0, "network_error")
            .await
            .unwrap();
        manager
            .record_failed_trade(50.0, "network_error")
            .await
            .unwrap();

        let metrics = manager.get_risk_metrics().await.unwrap();
        assert!(metrics.circuit_breaker_active || metrics.cooldown_active);
        assert!(metrics.consecutive_errors >= max_errors);
    }

    #[tokio::test]
    async fn consecutive_errors_disable_trading_flag() {
        let config = RiskManagerConfig {
            max_consecutive_errors: 3,
            error_cooldown_secs: 90,
            ..Default::default()
        };
        let manager = build_manager(config).await;

        for _ in 0..3 {
            manager
                .record_failed_trade(25.0, "network_error")
                .await
                .unwrap();
        }

        assert!(manager.is_circuit_breaker_active().await);
        let metrics = manager.get_risk_metrics().await.unwrap();
        assert!(metrics.circuit_breaker_active);
        assert!(metrics.cooldown_active);
        assert!(metrics.consecutive_errors >= 3);
    }

    #[tokio::test]
    async fn daily_loss_limit_triggers_pause() {
        let config = RiskManagerConfig {
            max_daily_loss_usd: 100.0,
            daily_loss_cooldown_secs: 600,
            ..Default::default()
        };
        let manager = build_manager(config).await;

        manager
            .record_successful_trade(5_000.0, -120.0)
            .await
            .unwrap();
        manager.check_daily_loss_limit().await.unwrap();

        assert!(manager.is_circuit_breaker_active().await);
        let metrics = manager.get_risk_metrics().await.unwrap();
        assert!(metrics.circuit_breaker_active);
        assert!(metrics.trading_paused_until.is_some());
        assert!(metrics.daily_pnl_usd <= -100.0);
    }
}
