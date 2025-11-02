#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::fs::OpenOptions;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use chrono::{DateTime, Utc};
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use solana_client::nonblocking::rpc_client::RpcClient as AsyncRpcClient;
use solana_program::program_pack::Pack;
use solana_sdk::commitment_config::CommitmentConfig;
use solana_sdk::pubkey::Pubkey;
use solana_sdk::signature::Signature as SolSignature;
use solana_transaction_status::{TransactionConfirmationStatus, TransactionStatus};
use tokio::fs;
use tokio::sync::Mutex;
use tokio::time::sleep;
use tracing::{debug, error, info, warn};
use uuid::Uuid;

use crate::config::AppConfig;
use crate::dex::types::DexSource;
use crate::metrics::Metrics;
use crate::mev::engine::RouteType;
use crate::mev::risk_manager::RiskManager;
use crate::oracle::types::AsyncPriceOracle;

const SOL_MINT: &str = "So11111111111111111111111111111111111111112";
const USDC_MINT: &str = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v";
const USDT_MINT: &str = "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB";

/// Configuration values that steer lifecycle orchestration.
#[derive(Clone, Debug)]
pub struct LifecycleConfig {
    pub journal_path: PathBuf,
    pub inflight_state_path: PathBuf,
    pub min_confirmations: u8,
    pub balance_tolerance_bps: u32,
    pub confirmation_poll_interval_ms: u64,
    pub confirmation_timeout_secs: u64,
    pub finality_wait_slots: u64,
}

impl LifecycleConfig {
    pub fn from_app_config(cfg: &AppConfig) -> Self {
        let journal_path = PathBuf::from("data").join("trade_journal.csv");
        let inflight_state_path = PathBuf::from("data").join("inflight_state.json");
        let balance_tolerance_bps = cfg.max_slippage_bps.max(50);
        Self {
            journal_path,
            inflight_state_path,
            min_confirmations: 1,
            balance_tolerance_bps,
            confirmation_poll_interval_ms: 500,
            confirmation_timeout_secs: 45,
            finality_wait_slots: 32,
        }
    }

    pub fn ensure_paths(&self) -> Result<()> {
        if let Some(dir) = self.journal_path.parent() {
            std::fs::create_dir_all(dir)
                .with_context(|| format!("Could not create Journal folder: {:?}", dir))?;
        }
        if let Some(dir) = self.inflight_state_path.parent() {
            std::fs::create_dir_all(dir)
                .with_context(|| format!("Could not create in-flight state folder: {:?}", dir))?;
        }
        Ok(())
    }
}

/// Status of an opportunity in the lifecycle pipeline.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum OpportunityStatus {
    Detected,
    Accepted,
    InFlight,
    Submitted,
    Confirmed,
    Finalized,
    Failed,
    Aborted,
}

impl OpportunityStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            OpportunityStatus::Detected => "detected",
            OpportunityStatus::Accepted => "accepted",
            OpportunityStatus::InFlight => "in_flight",
            OpportunityStatus::Submitted => "submitted",
            OpportunityStatus::Confirmed => "confirmed",
            OpportunityStatus::Finalized => "finalized",
            OpportunityStatus::Failed => "failed",
            OpportunityStatus::Aborted => "aborted",
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum LifecycleEventLevel {
    Info,
    Warn,
    Error,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct LifecycleEvent {
    timestamp: DateTime<Utc>,
    level: LifecycleEventLevel,
    message: String,
    #[serde(default)]
    details: Option<String>,
}

impl LifecycleEvent {
    fn new(
        level: LifecycleEventLevel,
        message: impl Into<String>,
        details: Option<String>,
    ) -> Self {
        Self {
            timestamp: Utc::now(),
            level,
            message: message.into(),
            details,
        }
    }

    fn at(
        level: LifecycleEventLevel,
        message: impl Into<String>,
        details: Option<String>,
        timestamp: DateTime<Utc>,
    ) -> Self {
        Self {
            timestamp,
            level,
            message: message.into(),
            details,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StatusChange {
    status: OpportunityStatus,
    timestamp: DateTime<Utc>,
}

impl StatusChange {
    fn at(status: OpportunityStatus, timestamp: DateTime<Utc>) -> Self {
        Self { status, timestamp }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct OpportunityMetadata {
    pub strategy: Option<String>,
    pub pools: Vec<String>,
    pub detection_latency_ms: Option<u64>,
    pub detection_slot: Option<u64>,
    pub source_descriptions: Vec<String>,
    pub notes: Option<String>,
}

/// Runtime representation of an arbitrage or swap opportunity.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TradeOpportunity {
    pub id: String,
    pub detected_at: DateTime<Utc>,
    pub route_path: Vec<String>,
    pub amount_in: u128,
    pub expected_out: u128,
    pub source_chain: Vec<DexSource>,
    pub route_type: String,
    pub estimated_pnl_usd: f64,
    pub metadata: OpportunityMetadata,
}

impl TradeOpportunity {
    pub fn new(
        amount_in: u128,
        expected_out: u128,
        path: Vec<String>,
        source_chain: Vec<DexSource>,
        route_type: RouteType,
        estimated_pnl_usd: f64,
    ) -> Self {
        Self {
            id: Uuid::new_v4().to_string(),
            detected_at: Utc::now(),
            route_path: path,
            amount_in,
            expected_out,
            source_chain,
            route_type: format!("{:?}", route_type),
            estimated_pnl_usd,
            metadata: OpportunityMetadata::default(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TradeSettlement {
    pub pnl_usd: f64,
    pub spent_input: u128,
    pub received_output: u128,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct OpportunityPersisted {
    id: String,
    detected_at: DateTime<Utc>,
    last_update: DateTime<Utc>,
    status: OpportunityStatus,
    amount_in: u128,
    expected_out: u128,
    path: Vec<String>,
    source_chain: Vec<DexSource>,
    route_type: String,
    estimated_pnl_usd: f64,
    metadata: OpportunityMetadata,
    signature: Option<String>,
    #[serde(default)]
    status_history: Vec<StatusChange>,
    #[serde(default)]
    lifecycle_events: Vec<LifecycleEvent>,
    #[serde(default)]
    retry_count: u32,
    #[serde(default)]
    last_error: Option<String>,
    #[serde(default)]
    input_mint: Option<String>,
    #[serde(default)]
    output_mint: Option<String>,
    #[serde(default)]
    pre_input_balance: Option<u128>,
    #[serde(default)]
    pre_output_balance: Option<u128>,
    #[serde(default)]
    post_input_balance: Option<u128>,
    #[serde(default)]
    post_output_balance: Option<u128>,
    #[serde(default)]
    submitted_at: Option<DateTime<Utc>>,
    #[serde(default)]
    confirmed_at: Option<DateTime<Utc>>,
    #[serde(default)]
    finalized_at: Option<DateTime<Utc>>,
    #[serde(default)]
    last_tx_base64: Option<String>,
}

#[derive(Debug, Clone)]
struct OpportunityEntry {
    persisted: OpportunityPersisted,
    pre_balances: Option<TokenBalanceSnapshot>,
    post_balances: Option<TokenBalanceSnapshot>,
    submitted_at: Option<DateTime<Utc>>,
    confirmed_at: Option<DateTime<Utc>>,
    finalized_at: Option<DateTime<Utc>>,
}

impl OpportunityEntry {
    fn new(opportunity: TradeOpportunity) -> Self {
        let now = Utc::now();
        let source_chain = opportunity
            .source_chain
            .iter()
            .map(|dex| format!("{:?}", dex))
            .collect::<Vec<_>>()
            .join(" -> ");
        let detection_details = format!(
            "route_type={}, sources={}, amount_in={}, expected_out={}",
            opportunity.route_type,
            if source_chain.is_empty() {
                "UNKNOWN".to_string()
            } else {
                source_chain
            },
            opportunity.amount_in,
            opportunity.expected_out
        );
        Self {
            persisted: OpportunityPersisted {
                id: opportunity.id,
                detected_at: opportunity.detected_at,
                last_update: now,
                status: OpportunityStatus::Detected,
                amount_in: opportunity.amount_in,
                expected_out: opportunity.expected_out,
                path: opportunity.route_path,
                source_chain: opportunity.source_chain,
                route_type: opportunity.route_type,
                estimated_pnl_usd: opportunity.estimated_pnl_usd,
                metadata: opportunity.metadata,
                signature: None,
                status_history: vec![StatusChange::at(
                    OpportunityStatus::Detected,
                    opportunity.detected_at,
                )],
                lifecycle_events: vec![LifecycleEvent::at(
                    LifecycleEventLevel::Info,
                    "Opportunity detected",
                    Some(detection_details),
                    opportunity.detected_at,
                )],
                retry_count: 0,
                last_error: None,
                input_mint: None,
                output_mint: None,
                pre_input_balance: None,
                pre_output_balance: None,
                post_input_balance: None,
                post_output_balance: None,
                submitted_at: None,
                confirmed_at: None,
                finalized_at: None,
                last_tx_base64: None,
            },
            pre_balances: None,
            post_balances: None,
            submitted_at: None,
            confirmed_at: None,
            finalized_at: None,
        }
    }

    fn transition_to(&mut self, status: OpportunityStatus, note: Option<&str>) {
        if self.persisted.status == status {
            return;
        }
        let previous = self.persisted.status;
        let now = Utc::now();
        self.persisted.status = status;
        self.persisted.last_update = now;
        self.persisted
            .status_history
            .push(StatusChange::at(status, now));
        let message = format!(
            "Status updated: {} -> {}",
            previous.as_str(),
            status.as_str()
        );
        self.persisted.lifecycle_events.push(LifecycleEvent {
            timestamp: now,
            level: LifecycleEventLevel::Info,
            message,
            details: note.map(|s| s.to_string()),
        });
    }

    fn set_signature(&mut self, signature: String) {
        self.persisted.signature = Some(signature);
        self.persisted.last_update = Utc::now();
        self.record_event(
            LifecycleEventLevel::Info,
            "Transaction signature assigned",
            self.persisted.signature.clone(),
        );
    }

    fn record_event(
        &mut self,
        level: LifecycleEventLevel,
        message: impl Into<String>,
        details: Option<String>,
    ) {
        self.persisted
            .lifecycle_events
            .push(LifecycleEvent::new(level, message, details));
    }

    fn record_error(&mut self, error: impl Into<String>) {
        let message = error.into();
        self.persisted.last_error = Some(message.clone());
        self.record_event(LifecycleEventLevel::Error, "transaction error", Some(message));
    }

    fn set_transaction_payload(&mut self, payload: &str) {
        self.persisted.last_tx_base64 = Some(payload.to_string());
        self.persisted.last_update = Utc::now();
        self.record_event(
            LifecycleEventLevel::Info,
            "Transaction payload updated",
            Some(format!("base64_len={}", payload.len())),
        );
    }
}

#[derive(Debug, Clone)]
struct OpportunityJournalContext {
    persisted: OpportunityPersisted,
    submitted_at: Option<DateTime<Utc>>,
    confirmed_at: Option<DateTime<Utc>>,
    finalized_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone)]
pub struct TokenBalanceSnapshot {
    pub wallet: Pubkey,
    pub input_mint: String,
    pub output_mint: String,
    pub input_amount: u128,
    pub output_amount: u128,
    pub captured_at: DateTime<Utc>,
}

impl TokenBalanceSnapshot {
    fn delta(&self, other: &TokenBalanceSnapshot) -> BalanceDelta {
        BalanceDelta {
            spent_input: self.input_amount.saturating_sub(other.input_amount),
            received_output: other.output_amount.saturating_sub(self.output_amount),
        }
    }
}

#[derive(Debug, Clone)]
pub struct BalanceDelta {
    pub spent_input: u128,
    pub received_output: u128,
}

/// Structured record for CSV journal output.
#[derive(Debug, Clone)]
pub struct TradeJournalEntry {
    pub timestamp: DateTime<Utc>,
    pub opportunity_id: String,
    pub transaction_signature: Option<String>,
    pub status: OpportunityStatus,
    pub input_mint: String,
    pub output_mint: String,
    pub amount_in: u128,
    pub amount_out: u128,
    pub spent_input: u128,
    pub received_output: u128,
    pub pnl_usd: f64,
    pub dexes: Vec<String>,
    pub pools: Vec<String>,
    pub detected_at: DateTime<Utc>,
    pub submitted_at: Option<DateTime<Utc>>,
    pub confirmed_at: Option<DateTime<Utc>>,
    pub finalized_at: Option<DateTime<Utc>>,
    pub duration_ms: Option<u128>,
    pub confirmation_ms: Option<u128>,
    pub error: Option<String>,
}

/// CSV backed trade journal.
struct TradeJournal {
    path: PathBuf,
    file_lock: Mutex<()>,
    header_written: Mutex<bool>,
}

impl TradeJournal {
    fn new(path: PathBuf) -> Self {
        Self {
            path,
            file_lock: Mutex::new(()),
            header_written: Mutex::new(false),
        }
    }

    async fn record(&self, entry: TradeJournalEntry) -> Result<()> {
        let _guard = self.file_lock.lock().await;
        let file_exists = Path::new(&self.path).exists();
        let mut file = tokio::task::spawn_blocking({
            let path = self.path.clone();
            move || {
                OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(path)
                    .context("Journal file could not be opened")
            }
        })
        .await??;

        {
            let mut header_guard = self.header_written.lock().await;
            if !*header_guard {
                if !file_exists || file.metadata().map(|m| m.len()).unwrap_or(1) == 0 {
                    writeln!(
                        file,
                        "timestamp,opportunity_id,status,signature,input_mint,output_mint,amount_in,amount_out,spent_input,received_output,pnl_usd,dexes,pools,detected_at,submitted_at,confirmed_at,finalized_at,duration_ms,confirmation_ms,error"
                    )
                    .context("Journal title could not be written")?;
                }
                *header_guard = true;
            }
        }

        let line = format!(
            "{},{},{},{},{},{},{},{},{},{},{:.6},{},{},{},{},{},{},{},{},{}\n",
            entry.timestamp.to_rfc3339(),
            entry.opportunity_id,
            entry.status.as_str(),
            entry.transaction_signature.as_deref().unwrap_or_default(),
            entry.input_mint,
            entry.output_mint,
            entry.amount_in,
            entry.amount_out,
            entry.spent_input,
            entry.received_output,
            entry.pnl_usd,
            entry.dexes.join("|"),
            entry.pools.join("|"),
            entry.detected_at.to_rfc3339(),
            entry
                .submitted_at
                .map(|ts| ts.to_rfc3339())
                .unwrap_or_default(),
            entry
                .confirmed_at
                .map(|ts| ts.to_rfc3339())
                .unwrap_or_default(),
            entry
                .finalized_at
                .map(|ts| ts.to_rfc3339())
                .unwrap_or_default(),
            entry.duration_ms.map(|v| v.to_string()).unwrap_or_default(),
            entry
                .confirmation_ms
                .map(|v| v.to_string())
                .unwrap_or_default(),
            entry.error.unwrap_or_default()
        );

        tokio::task::spawn_blocking(move || {
            file.write_all(line.as_bytes())
                .and_then(|_| file.flush())
                .context("Journal line could not be written")
        })
        .await??;

        Ok(())
    }
}

/// Central coordinator for transaction lifecycle, journaling, and post-trade checks.
pub struct TradeLifecycleManager {
    config: LifecycleConfig,
    rpc_client: Arc<AsyncRpcClient>,
    price_oracle: Arc<dyn AsyncPriceOracle>,
    risk_manager: Option<Arc<RiskManager>>,
    wallet_pubkey: Pubkey,
    journal: Arc<TradeJournal>,
    metrics: Arc<Metrics>,
    opportunities: DashMap<String, OpportunityEntry>,
}

impl TradeLifecycleManager {
    pub async fn new(
        config: LifecycleConfig,
        rpc_client: Arc<AsyncRpcClient>,
        price_oracle: Arc<dyn AsyncPriceOracle>,
        risk_manager: Option<Arc<RiskManager>>,
        wallet_pubkey: Pubkey,
        metrics: Arc<Metrics>,
    ) -> Result<Self> {
        config.ensure_paths()?;
        let journal = Arc::new(TradeJournal::new(config.journal_path.clone()));
        let manager = Self {
            config,
            rpc_client,
            price_oracle,
            risk_manager,
            wallet_pubkey,
            journal,
            metrics,
            opportunities: DashMap::new(),
        };
        manager.recover_inflight().await?;
        Ok(manager)
    }

    pub fn wallet_pubkey(&self) -> Pubkey {
        self.wallet_pubkey
    }

    pub fn in_flight(&self) -> usize {
        self.opportunities.len()
    }

    pub fn has_opportunity(&self, id: &str) -> bool {
        self.opportunities.contains_key(id)
    }

    pub async fn register(&self, opportunity: TradeOpportunity) -> Result<bool> {
        if self.opportunities.contains_key(&opportunity.id) {
            warn!(id = %opportunity.id, "Opportunity already registered, skipping");
            return Ok(false);
        }
        let entry = OpportunityEntry::new(opportunity.clone());
        self.opportunities.insert(opportunity.id.clone(), entry);
        self.persist_inflight().await?;
        self.metrics
            .opportunities_detected_total
            .with_label_values(&[OpportunityStatus::Detected.as_str()])
            .inc();
        info!(
            id = %opportunity.id,
            amount_in = opportunity.amount_in,
            expected_out = opportunity.expected_out,
            route = %opportunity.route_type,
            dexes = ?opportunity.source_chain,
            "Opportunity registered"
        );
        Ok(true)
    }

    pub async fn mark_accepted(&self, id: &str) -> Result<()> {
        self.log_event(id, LifecycleEventLevel::Info, "Opportunity accepted", None);
        self.transition_status(id, OpportunityStatus::Accepted, None)
            .await
    }

    pub async fn mark_in_flight(&self, id: &str) -> Result<()> {
        let (strategy_detail, pools, dex_chain) = {
            if let Some(entry) = self.opportunities.get(id) {
                (
                    entry.persisted.metadata.strategy.clone(),
                    entry.persisted.path.clone(),
                    entry
                        .persisted
                        .source_chain
                        .iter()
                        .map(|dex| format!("{:?}", dex))
                        .collect::<Vec<_>>(),
                )
            } else {
                (None, Vec::new(), Vec::new())
            }
        };
        if let Some(strategy) = strategy_detail {
            self.log_event(
                id,
                LifecycleEventLevel::Info,
                "Chosen strategy",
                Some(strategy),
            );
        }
        if !pools.is_empty() || !dex_chain.is_empty() {
            let details = format!(
                "pools={} dexes={}",
                if pools.is_empty() {
                    "-".to_string()
                } else {
                    pools.join(" -> ")
                },
                if dex_chain.is_empty() {
                    "-".to_string()
                } else {
                    dex_chain.join(" -> ")
                }
            );
            self.log_event(
                id,
                LifecycleEventLevel::Info,
                "Swap instructions have been prepared",
                Some(details),
            );
        }
        self.transition_status(id, OpportunityStatus::InFlight, None)
            .await
    }

    pub fn log_event(
        &self,
        id: &str,
        level: LifecycleEventLevel,
        message: impl Into<String>,
        details: Option<String>,
    ) {
        let message = message.into();
        if let Some(mut entry) = self.opportunities.get_mut(id) {
            entry.record_event(level, message.clone(), details.clone());
        } else {
            warn!(%id, "record_event call for undefined event");
            return;
        }

        match level {
            LifecycleEventLevel::Info => {
                if let Some(details) = &details {
                    info!(%id, details = %details, "{}", message);
                } else {
                    info!(%id, "{}", message);
                }
            }
            LifecycleEventLevel::Warn => {
                if let Some(details) = &details {
                    warn!(%id, details = %details, "{}", message);
                } else {
                    warn!(%id, "{}", message);
                }
            }
            LifecycleEventLevel::Error => {
                if let Some(details) = &details {
                    error!(%id, details = %details, "{}", message);
                } else {
                    error!(%id, "{}", message);
                }
            }
        }
    }

    async fn transition_status(
        &self,
        id: &str,
        status: OpportunityStatus,
        note: Option<&str>,
    ) -> Result<()> {
        if let Some(mut entry) = self.opportunities.get_mut(id) {
            let previous = entry.persisted.status;
            entry.transition_to(status, note);
            if previous != status {
                self.metrics
                    .opportunities_detected_total
                    .with_label_values(&[status.as_str()])
                    .inc();
                if let Some(note) = note {
                    info!(%id, from = previous.as_str(), to = status.as_str(), note, "Deal status updated");
                } else {
                    info!(%id, from = previous.as_str(), to = status.as_str(), "Deal status updated");
                }
            } else {
                debug!(%id, status = status.as_str(), "Opportunity status has not changed");
            }
        } else {
            warn!(%id, status = status.as_str(), "State transition for unknown opportunity");
        }
        self.persist_inflight().await
    }

    pub async fn capture_pre_balances(
        &self,
        id: &str,
        input_mint: &str,
        output_mint: &str,
    ) -> Result<TokenBalanceSnapshot> {
        let snapshot = self
            .fetch_balances(input_mint, output_mint)
            .await
            .with_context(|| format!("Failed to get pre-balance: {}", id))?;
        if let Some(mut entry) = self.opportunities.get_mut(id) {
            entry.pre_balances = Some(snapshot.clone());
            entry.persisted.input_mint = Some(input_mint.to_string());
            entry.persisted.output_mint = Some(output_mint.to_string());
            entry.persisted.pre_input_balance = Some(snapshot.input_amount);
            entry.persisted.pre_output_balance = Some(snapshot.output_amount);
        }
        Ok(snapshot)
    }

    pub async fn mark_submitted(&self, id: &str, signature: &str) -> Result<()> {
        let signature_str = signature.to_string();
        if let Some(mut entry) = self.opportunities.get_mut(id) {
            entry.set_signature(signature_str.clone());
            let now = Utc::now();
            entry.submitted_at = Some(now);
            entry.persisted.submitted_at = Some(now);
            entry.record_event(
                LifecycleEventLevel::Info,
                "Transaction sent to broadcast",
                Some(signature_str.clone()),
            );
        } else {
            warn!(%id, "mark_submitted called for unknown opportunity");
        }
        let note = format!("signature={}", signature);
        self.transition_status(id, OpportunityStatus::Submitted, Some(note.as_str()))
            .await
    }

    pub async fn mark_failed(&self, id: &str, error: &str) -> Result<()> {
        if let Some(mut entry) = self.opportunities.get_mut(id) {
            entry.record_error(error.to_string());
        }
        self.transition_status(id, OpportunityStatus::Failed, Some(error))
            .await
    }

    pub async fn mark_confirmed(&self, id: &str) -> Result<()> {
        if let Some(mut entry) = self.opportunities.get_mut(id) {
            let now = Utc::now();
            entry.confirmed_at = Some(now);
            entry.persisted.confirmed_at = Some(now);
        }
        self.transition_status(id, OpportunityStatus::Confirmed, Some("confirmations met"))
            .await
    }

    pub async fn mark_finalized(&self, id: &str) -> Result<()> {
        if let Some(mut entry) = self.opportunities.get_mut(id) {
            let now = Utc::now();
            entry.finalized_at = Some(now);
            entry.persisted.finalized_at = Some(now);
        }
        self.transition_status(id, OpportunityStatus::Finalized, Some("finality observed"))
            .await
    }

    pub async fn record_transaction_payload(&self, id: &str, payload_base64: &str) -> Result<()> {
        if let Some(mut entry) = self.opportunities.get_mut(id) {
            entry.set_transaction_payload(payload_base64);
        } else {
            warn!(%id, "record_transaction_payload call for unknown opportunity");
        }
        self.persist_inflight().await
    }

    pub async fn increment_retry(&self, id: &str) -> Result<()> {
        if let Some(mut entry) = self.opportunities.get_mut(id) {
            entry.persisted.retry_count = entry.persisted.retry_count.saturating_add(1);
            entry.persisted.last_update = Utc::now();
            let retry_count = entry.persisted.retry_count;
            entry.record_event(
                LifecycleEventLevel::Warn,
                "The operation is being retried",
                Some(format!("retry_count={retry_count}")),
            );
        }
        self.persist_inflight().await
    }

    pub async fn capture_post_balances(
        &self,
        id: &str,
        input_mint: &str,
        output_mint: &str,
    ) -> Result<(TokenBalanceSnapshot, BalanceDelta)> {
        let post = self
            .fetch_balances(input_mint, output_mint)
            .await
            .with_context(|| format!("Failed to get post-balance: {}", id))?;
        let delta = if let Some(entry) = self.opportunities.get(id) {
            if let Some(pre) = &entry.pre_balances {
                pre.delta(&post)
            } else {
                BalanceDelta {
                    spent_input: 0,
                    received_output: 0,
                }
            }
        } else {
            BalanceDelta {
                spent_input: 0,
                received_output: 0,
            }
        };
        if let Some(mut entry) = self.opportunities.get_mut(id) {
            entry.post_balances = Some(post.clone());
            entry.persisted.post_input_balance = Some(post.input_amount);
            entry.persisted.post_output_balance = Some(post.output_amount);
        }
        Ok((post, delta))
    }

    pub async fn verify_balance_change(
        &self,
        id: &str,
        expected_in: u128,
        min_expected_out: u128,
        delta: &BalanceDelta,
    ) -> Result<()> {
        let tolerance_in =
            (expected_in.saturating_mul(self.config.balance_tolerance_bps as u128) / 10_000).max(1);
        let tolerance_out =
            (min_expected_out.saturating_mul(self.config.balance_tolerance_bps as u128) / 10_000)
                .max(1);

        if delta.spent_input + tolerance_in < expected_in {
            let msg = format!(
                "Input spent is lower than expected: {} < {}",
                delta.spent_input, expected_in
            );
            self.mark_failed(id, &msg).await?;
            self.log_event(
                id,
                LifecycleEventLevel::Error,
                "Balance discrepancy",
                Some(msg.clone()),
            );
            return Err(anyhow!(msg));
        }

        if delta.received_output + tolerance_out < min_expected_out {
            let msg = format!(
                "The received output is below the expected minimum: {} < {}",
                delta.received_output, min_expected_out
            );
            self.mark_failed(id, &msg).await?;
            self.log_event(
                id,
                LifecycleEventLevel::Error,
                "Balance discrepancy",
                Some(msg.clone()),
            );
            return Err(anyhow!(msg));
        }

        info!(
            %id,
            expected_in,
            spent_input = delta.spent_input,
            expected_out = min_expected_out,
            received_output = delta.received_output,
            "Balance verification successful"
        );
        self.log_event(
            id,
            LifecycleEventLevel::Info,
            "Balance verification successful",
            Some(format!(
                "spent={} received={}",
                delta.spent_input, delta.received_output
            )),
        );
        Ok(())
    }

    pub async fn finalize_successful_trade(
        &self,
        id: &str,
        input_mint: &str,
        output_mint: &str,
        expected_in: u128,
        min_expected_out: u128,
    ) -> Result<TradeSettlement> {
        let pre_snapshot = {
            self.opportunities.get(id).and_then(|entry| {
                entry.pre_balances.clone().or_else(|| {
                    if let (
                        Some(ref input_mint),
                        Some(ref output_mint),
                        Some(pre_in),
                        Some(pre_out),
                    ) = (
                        entry.persisted.input_mint.as_ref(),
                        entry.persisted.output_mint.as_ref(),
                        entry.persisted.pre_input_balance,
                        entry.persisted.pre_output_balance,
                    ) {
                        Some(TokenBalanceSnapshot {
                            wallet: self.wallet_pubkey,
                            input_mint: input_mint.to_string(),
                            output_mint: output_mint.to_string(),
                            input_amount: pre_in,
                            output_amount: pre_out,
                            captured_at: entry.persisted.detected_at,
                        })
                    } else {
                        None
                    }
                })
            })
        };

        let (post_snapshot, delta) = self
            .capture_post_balances(id, input_mint, output_mint)
            .await?;
        self.verify_balance_change(id, expected_in, min_expected_out, &delta)
            .await?;

        let input_decimals = self.estimate_decimals(input_mint).await;
        let output_decimals = self.estimate_decimals(output_mint).await;
        let spent_input_ui = Self::amount_to_ui(delta.spent_input, input_decimals);
        let received_output_ui = Self::amount_to_ui(delta.received_output, output_decimals);
        let post_input_ui = Self::amount_to_ui(post_snapshot.input_amount, input_decimals);
        let post_output_ui = Self::amount_to_ui(post_snapshot.output_amount, output_decimals);
        let (pre_input_ui, pre_output_ui) = if let Some(pre) = pre_snapshot.as_ref() {
            (
                Self::amount_to_ui(pre.input_amount, input_decimals),
                Self::amount_to_ui(pre.output_amount, output_decimals),
            )
        } else {
            (post_input_ui, post_output_ui)
        };

        let input_label = Self::mint_label(input_mint);
        let output_label = Self::mint_label(output_mint);

        let execution_message = format!(
            "Transaction confirmed, {:.6} {} received, {:.6} {} spent",
            received_output_ui,
            output_label.as_str(),
            spent_input_ui,
            input_label.as_str(),
        );
        self.log_event(id, LifecycleEventLevel::Info, execution_message, None);

        let balance_details = format!(
            "{}: {:.6} -> {:.6}, {}: {:.6} -> {:.6}",
            input_label.as_str(),
            pre_input_ui,
            post_input_ui,
            output_label.as_str(),
            pre_output_ui,
            post_output_ui,
        );
        self.log_event(
            id,
            LifecycleEventLevel::Info,
            "Balance verified, new balances updated",
            Some(balance_details),
        );

        let pnl_usd = self
            .compute_pnl_usd(
                input_mint,
                output_mint,
                delta.spent_input,
                delta.received_output,
            )
            .await?;
        let trade_amount_usd = self.amount_to_usd(input_mint, delta.spent_input).await?;

        self.log_event(
            id,
            LifecycleEventLevel::Info,
            "Transaction volume",
            Some(format!("{:.6} USD", trade_amount_usd)),
        );

        self.log_event(
            id,
            LifecycleEventLevel::Info,
            "Net profit/loss calculated",
            Some(format!("{:.6} USD", pnl_usd)),
        );

        self.record_success_metrics(pnl_usd);
        self.notify_risk_manager_success(trade_amount_usd, pnl_usd)
            .await?;

        self.mark_finalized(id).await?;
        self.write_journal_entry(
            id,
            input_mint,
            output_mint,
            OpportunityStatus::Finalized,
            delta.spent_input,
            delta.received_output,
            pnl_usd,
            None,
        )
        .await?;
        self.complete_and_cleanup(id).await?;

        Ok(TradeSettlement {
            pnl_usd,
            spent_input: delta.spent_input,
            received_output: delta.received_output,
        })
    }

    pub async fn finalize_failed_trade(
        &self,
        id: &str,
        input_mint: &str,
        output_mint: &str,
        spent_input: u128,
        received_output: u128,
        error: &str,
    ) -> Result<()> {
        let already_failed = self
            .opportunities
            .get(id)
            .map(|entry| entry.persisted.status == OpportunityStatus::Failed)
            .unwrap_or(false);
        if !already_failed {
            self.mark_failed(id, error).await?;
        }

        self.log_event(
            id,
            LifecycleEventLevel::Error,
            "Operation failed",
            Some(error.to_string()),
        );

        self.record_failure_metrics("lifecycle");

        let trade_amount_usd = if spent_input > 0 {
            match self.amount_to_usd(input_mint, spent_input).await {
                Ok(value) => value,
                Err(err) => {
                    warn!(%id, error = %err, "Could not calculate USD amount for failed transaction");
                    0.0
                }
            }
        } else {
            0.0
        };

        if let Err(err) = self
            .notify_risk_manager_failure(trade_amount_usd, error)
            .await
        {
            warn!(%id, error = %err, "Failed to report failed transaction to risk manager");
        }

        let pnl_usd = if spent_input > 0 || received_output > 0 {
            self.compute_pnl_usd(input_mint, output_mint, spent_input, received_output)
                .await
                .unwrap_or(-trade_amount_usd)
        } else {
            0.0
        };

        self.write_journal_entry(
            id,
            input_mint,
            output_mint,
            OpportunityStatus::Failed,
            spent_input,
            received_output,
            pnl_usd,
            Some(error.to_string()),
        )
        .await?;

        self.complete_and_cleanup(id).await
    }

    pub async fn wait_for_min_confirmations(&self, signature: &str) -> Result<TransactionStatus> {
        let mut elapsed = 0u64;
        let poll_interval = Duration::from_millis(self.config.confirmation_poll_interval_ms);
        let timeout_ms = self.config.confirmation_timeout_secs * 1_000;
        let signature_obj = SolSignature::from_str(signature)
            .map_err(|e| anyhow!("Signature parse edilemedi: {}", e))?;

        loop {
            let response = self
                .rpc_client
                .get_signature_statuses(std::slice::from_ref(&signature_obj))
                .await?;

            if let Some(Some(status)) = response.value.into_iter().next() {
                let confirmations = status.confirmations.map(|c| c as u8).unwrap_or(u8::MAX);
                if confirmations >= self.config.min_confirmations {
                    if let Some(err) = &status.err {
                        return Err(anyhow!("Transaction error: {:?}", err));
                    }
                    return Ok(status);
                }
            }

            if elapsed >= timeout_ms {
                return Err(anyhow!(
                    "Transaction confirmation timeout: signature {}",
                    signature
                ));
            }
            sleep(poll_interval).await;
            elapsed += self.config.confirmation_poll_interval_ms;
        }
    }

    pub async fn wait_for_finality(&self, signature: &str) -> Result<()> {
        let poll_interval = Duration::from_millis(self.config.confirmation_poll_interval_ms);
        let mut attempts = 0u64;
        let signature_obj = SolSignature::from_str(signature)
            .map_err(|e| anyhow!("Signature parse edilemedi: {}", e))?;
        loop {
            let response = self
                .rpc_client
                .get_signature_statuses(std::slice::from_ref(&signature_obj))
                .await?;
            if let Some(Some(status)) = response.value.into_iter().next() {
                if status.confirmations.is_none()
                    || matches!(
                        status.confirmation_status(),
                        TransactionConfirmationStatus::Finalized
                    )
                {
                    return Ok(());
                }
            }

            attempts += 1;
            if attempts > self.config.finality_wait_slots {
                warn!(%signature, "Finality waiting period exceeded");
                return Ok(());
            }
            sleep(poll_interval).await;
        }
    }

    pub async fn record_to_journal(&self, entry: TradeJournalEntry) -> Result<()> {
        self.journal.record(entry).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn write_journal_entry(
        &self,
        id: &str,
        input_mint: &str,
        output_mint: &str,
        status: OpportunityStatus,
        spent_input: u128,
        received_output: u128,
        pnl_usd: f64,
        error: Option<String>,
    ) -> Result<()> {
        let mut context = match self.journal_context(id) {
            Some(ctx) => ctx,
            None => {
                warn!(%id, "No opportunity data found for Journal record");
                return Ok(());
            }
        };
        if status == OpportunityStatus::Finalized && context.finalized_at.is_none() {
            context.finalized_at = Some(Utc::now());
        }

        let dexes = context
            .persisted
            .source_chain
            .iter()
            .map(|dex| format!("{:?}", dex))
            .collect::<Vec<_>>();
        let pools = context.persisted.path.clone();
        let duration_ms = context
            .submitted_at
            .map(|submitted| Self::millis_between(context.persisted.detected_at, submitted));
        let confirmation_ms = context.confirmed_at.and_then(|confirmed| {
            context
                .submitted_at
                .map(|submitted| Self::millis_between(submitted, confirmed))
        });

        let entry = TradeJournalEntry {
            timestamp: Utc::now(),
            opportunity_id: context.persisted.id.clone(),
            transaction_signature: context.persisted.signature.clone(),
            status,
            input_mint: input_mint.to_string(),
            output_mint: output_mint.to_string(),
            amount_in: context.persisted.amount_in,
            amount_out: context.persisted.expected_out,
            spent_input,
            received_output,
            pnl_usd,
            dexes,
            pools,
            detected_at: context.persisted.detected_at,
            submitted_at: context.submitted_at,
            confirmed_at: context.confirmed_at,
            finalized_at: context.finalized_at,
            duration_ms,
            confirmation_ms,
            error,
        };

        self.record_to_journal(entry).await
    }

    pub async fn complete_and_cleanup(&self, id: &str) -> Result<()> {
        self.opportunities.remove(id);
        self.persist_inflight().await
    }

    async fn fetch_balances(
        &self,
        input_mint: &str,
        output_mint: &str,
    ) -> Result<TokenBalanceSnapshot> {
        let wallet = self.wallet_pubkey;
        let input_amount = self.fetch_token_balance(wallet, input_mint).await?;
        let output_amount = self.fetch_token_balance(wallet, output_mint).await?;
        Ok(TokenBalanceSnapshot {
            wallet,
            input_mint: input_mint.to_string(),
            output_mint: output_mint.to_string(),
            input_amount,
            output_amount,
            captured_at: Utc::now(),
        })
    }

    async fn fetch_token_balance(&self, wallet: Pubkey, mint: &str) -> Result<u128> {
        if mint == SOL_MINT {
            let balance = self
                .rpc_client
                .get_balance_with_commitment(&wallet, CommitmentConfig::processed())
                .await?
                .value;
            return Ok(balance as u128);
        }

        let mint_pubkey = Pubkey::from_str(mint).context("Mint pubkey parse edilemedi")?;
        let ata = spl_associated_token_account::get_associated_token_address(&wallet, &mint_pubkey);
        match self
            .rpc_client
            .get_token_account_balance(&ata)
            .await
            .context("Token account balance could not be received")
        {
            Ok(ui_balance) => ui_balance
                .amount
                .parse::<u128>()
                .context("Token balance parse edilemedi"),
            Err(err) => {
                warn!(%mint, %ata, error = %err, "Token balance query failed");
                Ok(0)
            }
        }
    }

    async fn recover_inflight(&self) -> Result<()> {
        let path = &self.config.inflight_state_path;
        if !path.exists() {
            return Ok(());
        }
        let data = fs::read(path).await?;
        if data.is_empty() {
            return Ok(());
        }
        let entries: Vec<OpportunityPersisted> = serde_json::from_slice(&data)
            .with_context(|| "In-flight state JSON parse edilemedi")?;
        let mut to_reconcile: Vec<(String, String)> = Vec::new();
        let mut recovered = 0usize;
        for persisted in entries {
            if matches!(
                persisted.status,
                OpportunityStatus::Finalized
                    | OpportunityStatus::Failed
                    | OpportunityStatus::Aborted
            ) {
                debug!(id = %persisted.id, status = persisted.status.as_str(), "Completed opportunity was skipped during recovery");
                continue;
            }
            let mut entry = OpportunityEntry {
                persisted,
                pre_balances: None,
                post_balances: None,
                submitted_at: None,
                confirmed_at: None,
                finalized_at: None,
            };

            entry.submitted_at = entry.persisted.submitted_at;
            entry.confirmed_at = entry.persisted.confirmed_at;
            entry.finalized_at = entry.persisted.finalized_at;

            if let (Some(ref input_mint), Some(ref output_mint), Some(pre_in), Some(pre_out)) = (
                entry.persisted.input_mint.as_ref(),
                entry.persisted.output_mint.as_ref(),
                entry.persisted.pre_input_balance,
                entry.persisted.pre_output_balance,
            ) {
                entry.pre_balances = Some(TokenBalanceSnapshot {
                    wallet: self.wallet_pubkey,
                    input_mint: input_mint.to_string(),
                    output_mint: output_mint.to_string(),
                    input_amount: pre_in,
                    output_amount: pre_out,
                    captured_at: entry.persisted.detected_at,
                });
            }

            if let (Some(ref input_mint), Some(ref output_mint), Some(post_in), Some(post_out)) = (
                entry.persisted.input_mint.as_ref(),
                entry.persisted.output_mint.as_ref(),
                entry.persisted.post_input_balance,
                entry.persisted.post_output_balance,
            ) {
                entry.post_balances = Some(TokenBalanceSnapshot {
                    wallet: self.wallet_pubkey,
                    input_mint: input_mint.to_string(),
                    output_mint: output_mint.to_string(),
                    input_amount: post_in,
                    output_amount: post_out,
                    captured_at: entry.persisted.last_update,
                });
            }

            if let Some(signature) = entry.persisted.signature.clone() {
                to_reconcile.push((entry.persisted.id.clone(), signature));
            }

            let id = entry.persisted.id.clone();
            self.opportunities.insert(id, entry);
            recovered += 1;
        }
        if recovered > 0 {
            warn!(count = recovered, "In-flight deals loaded");
            for (id, signature) in to_reconcile {
                if let Err(err) = self.reconcile_signature(&id, &signature).await {
                    warn!(%id, %signature, error = %err, "Signature status could not be queried during recovery");
                }
            }
            self.persist_inflight().await?;
        }
        Ok(())
    }

    async fn persist_inflight(&self) -> Result<()> {
        let mut persisted: Vec<OpportunityPersisted> = Vec::new();
        for entry in self.opportunities.iter() {
            persisted.push(entry.persisted.clone());
        }
        persisted.sort_by(|a, b| a.detected_at.cmp(&b.detected_at));
        let payload = serde_json::to_vec_pretty(&persisted)?;
        fs::write(&self.config.inflight_state_path, payload).await?;
        Ok(())
    }

    fn journal_context(&self, id: &str) -> Option<OpportunityJournalContext> {
        self.opportunities
            .get(id)
            .map(|entry| OpportunityJournalContext {
                persisted: entry.persisted.clone(),
                submitted_at: entry.persisted.submitted_at,
                confirmed_at: entry.persisted.confirmed_at,
                finalized_at: entry.persisted.finalized_at,
            })
    }

    async fn reconcile_signature(&self, id: &str, signature: &str) -> Result<()> {
        let signature_obj = match SolSignature::from_str(signature) {
            Ok(sig) => sig,
            Err(err) => {
                self.log_event(
                    id,
                    LifecycleEventLevel::Warn,
                    "Recovery: imza parse edilemedi",
                    Some(err.to_string()),
                );
                return Ok(());
            }
        };

        let response = self
            .rpc_client
            .get_signature_statuses(std::slice::from_ref(&signature_obj))
            .await?;

        if let Some(Some(status)) = response.value.into_iter().next() {
            if let Some(err) = status.err.clone() {
                let message = format!("Recovery: chain error {:?}", err);
                self.log_event(
                    id,
                    LifecycleEventLevel::Error,
                    "The previous operation resulted in an error",
                    Some(message.clone()),
                );
                self.transition_status(id, OpportunityStatus::Failed, Some(message.as_str()))
                    .await?;
                return Ok(());
            }

            let mut notes: Vec<String> = Vec::new();
            if let Some(confirmations) = status.confirmations {
                notes.push(format!("confirmations={}", confirmations));
                if confirmations as u8 >= self.config.min_confirmations {
                    self.transition_status(
                        id,
                        OpportunityStatus::Confirmed,
                        Some("recovery_confirmed"),
                    )
                    .await?;
                }
            }

            if matches!(
                status.confirmation_status(),
                TransactionConfirmationStatus::Finalized
            ) {
                notes.push("finalized".to_string());
                self.transition_status(
                    id,
                    OpportunityStatus::Finalized,
                    Some("recovery_finalized"),
                )
                .await?;
            }

            if !notes.is_empty() {
                self.log_event(
                    id,
                    LifecycleEventLevel::Info,
                    "Recovery: chain status updated",
                    Some(notes.join(" ")),
                );
            }
        } else {
            self.log_event(
                id,
                LifecycleEventLevel::Warn,
                "Recovery: signature status not found",
                Some(signature.to_string()),
            );
        }

        Ok(())
    }

    pub async fn compute_pnl_usd(
        &self,
        input_mint: &str,
        output_mint: &str,
        spent_input: u128,
        received_output: u128,
    ) -> Result<f64> {
        let spent_input_usd = self.amount_to_usd(input_mint, spent_input).await?;
        let received_output_usd = self.amount_to_usd(output_mint, received_output).await?;
        Ok(received_output_usd - spent_input_usd)
    }

    async fn estimate_decimals(&self, mint: &str) -> u32 {
        const DEFAULT_DECIMALS: u32 = 9;
        match mint {
            SOL_MINT => 9,
            USDC_MINT => 6,
            USDT_MINT => 6,
            other => {
                let mint_key = match Pubkey::from_str(other) {
                    Ok(pk) => pk,
                    Err(_) => return DEFAULT_DECIMALS,
                };
                if let Ok(account) = self.rpc_client.get_account(&mint_key).await {
                    if let Ok(mint_state) = spl_token::state::Mint::unpack(&account.data) {
                        return mint_state.decimals as u32;
                    }
                }
                DEFAULT_DECIMALS
            }
        }
    }

    async fn amount_to_usd(&self, mint: &str, amount: u128) -> Result<f64> {
        let price = self.price_oracle.get_usd_price_with_fallback(mint).await?;
        let decimals = self.estimate_decimals(mint).await;
        Ok(Self::amount_to_ui(amount, decimals) * price)
    }

    fn amount_to_ui(amount: u128, decimals: u32) -> f64 {
        let scale = 10f64.powi(decimals as i32);
        (amount as f64) / scale
    }

    fn mint_label(mint: &str) -> String {
        match mint {
            SOL_MINT => "SOL".to_string(),
            USDC_MINT => "USDC".to_string(),
            USDT_MINT => "USDT".to_string(),
            _ => Self::abbreviate_mint(mint),
        }
    }

    fn abbreviate_mint(mint: &str) -> String {
        if mint.len() <= 8 {
            mint.to_string()
        } else {
            format!("{}...{}", &mint[..4], &mint[mint.len() - 4..])
        }
    }

    fn millis_between(start: DateTime<Utc>, end: DateTime<Utc>) -> u128 {
        let diff = end.signed_duration_since(start);
        if diff.num_milliseconds() < 0 {
            0
        } else {
            diff.num_milliseconds() as u128
        }
    }

    pub async fn notify_risk_manager_success(
        &self,
        trade_amount_usd: f64,
        pnl_usd: f64,
    ) -> Result<()> {
        if let Some(risk) = &self.risk_manager {
            risk.record_successful_trade(trade_amount_usd, pnl_usd)
                .await?;
        }
        Ok(())
    }

    pub async fn notify_risk_manager_failure(
        &self,
        trade_amount_usd: f64,
        error_type: &str,
    ) -> Result<()> {
        if let Some(risk) = &self.risk_manager {
            risk.record_failed_trade(trade_amount_usd, error_type)
                .await?;
        }
        Ok(())
    }

    fn record_success_metrics(&self, pnl_usd: f64) {
        self.metrics.executed_trades_total.inc();
        self.metrics
            .arbitrage_attempts_total
            .with_label_values(&["success"])
            .inc();
        self.metrics.pnl_realized_usd.set(pnl_usd);
        if pnl_usd >= 0.0 {
            self.metrics
                .arbitrage_profit_total_usd
                .inc_by(pnl_usd.max(0.0));
        } else {
            self.metrics
                .arbitrage_loss_total_usd
                .inc_by((-pnl_usd).max(0.0));
        }
    }

    fn record_failure_metrics(&self, category: &str) {
        self.metrics
            .arbitrage_attempts_total
            .with_label_values(&["failure"])
            .inc();
        self.metrics
            .error_total
            .with_label_values(&[category])
            .inc();
    }

    pub fn opportunity_ids(&self) -> Vec<String> {
        self.opportunities
            .iter()
            .map(|entry| entry.persisted.id.clone())
            .collect()
    }

    pub fn dump_state(&self) -> Vec<BTreeMap<String, String>> {
        self.opportunities
            .iter()
            .map(|entry| {
                let persisted = &entry.persisted;
                let mut map = BTreeMap::new();
                map.insert("id".to_string(), persisted.id.clone());
                map.insert("status".to_string(), persisted.status.as_str().to_string());
                map.insert(
                    "detected_at".to_string(),
                    persisted.detected_at.to_rfc3339(),
                );
                if let Some(sig) = &persisted.signature {
                    map.insert("signature".to_string(), sig.clone());
                }
                map
            })
            .collect()
    }
}

use std::str::FromStr;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mev::engine::RouteType;

    #[test]
    fn opportunity_entry_tracks_status_and_errors() {
        let opportunity = TradeOpportunity::new(
            1_000,
            2_000,
            vec!["SOL/USDC".to_string()],
            vec![DexSource::Jupiter],
            RouteType::Direct,
            0.85,
        );

        let mut entry = OpportunityEntry::new(opportunity);
        assert_eq!(entry.persisted.status, OpportunityStatus::Detected);
        assert_eq!(entry.persisted.status_history.len(), 1);
        assert_eq!(entry.persisted.lifecycle_events.len(), 1);

        entry.transition_to(OpportunityStatus::Accepted, Some("accepted"));
        assert_eq!(entry.persisted.status, OpportunityStatus::Accepted);
        assert_eq!(entry.persisted.status_history.len(), 2);

        entry.record_error("slippage");
        assert_eq!(entry.persisted.last_error.as_deref(), Some("slippage"));
        assert!(entry
            .persisted
            .lifecycle_events
            .iter()
            .any(|event| matches!(event.level, LifecycleEventLevel::Error)));
    }

    #[test]
    fn abbreviate_mint_shortens_long_keys() {
        let short = TradeLifecycleManager::abbreviate_mint("EPjFWdd5");
        assert_eq!(short, "EPjFWdd5");

        let long =
            TradeLifecycleManager::abbreviate_mint("So11111111111111111111111111111111111111112");
        assert_eq!(long, "So11...1112");
    }
}
