#![forbid(unsafe_code)]

use std::{
    fs,
    str::FromStr,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};

use anyhow::{anyhow, Context, Result};
use base64::{engine::general_purpose, Engine as _};
use solana_sdk::{
    compute_budget::ComputeBudgetInstruction,
    hash::Hash,
    instruction::Instruction,
    message::{v0::Message, VersionedMessage},
    pubkey::Pubkey,
    signature::Keypair,
    signer::Signer,
    transaction::{Transaction, VersionedTransaction},
};
use tokio::time::sleep;
use tracing::{debug, info, warn};

use crate::config::{AppConfig, ExecutionMode};
use crate::dex::traits::{DexConnector, QuoteRequest, QuoteResponse, SwapRequest};
use crate::dex::types::{DexSource, NativeSwapPlan};
use crate::metrics::Metrics;
use crate::mev::action_pipeline::ActionPipeline;
use crate::mev::bundle::{BundleService, BundleSubmitSuccess, BundleTx};
use crate::mev::engine::{RouteCandidate, RouteType};
use crate::mev::flash_loan::{FlashAccounts, FlashLoan, MarginfiFlashLoan};
use crate::mev::inventory::{InventoryManager, InventoryView};
use crate::orchestrator::lifecycle::{
    LifecycleEventLevel, OpportunityMetadata, TradeLifecycleManager, TradeOpportunity,
    TradeSettlement,
};
use crate::utils::rpc::RpcClient;
use spl_associated_token_account::get_associated_token_address;

pub struct Executor<C: RpcClient + 'static> {
    config: Arc<AppConfig>,
    rpc: Arc<C>,
    bundle: BundleService,
    dex_connectors: Vec<Arc<dyn DexConnector>>,
    signer: Arc<Keypair>,
    lifecycle: Option<Arc<TradeLifecycleManager>>,
    inventory: Option<Arc<dyn InventoryView>>,
    metrics: Arc<Metrics>,
    flash_inflight: AtomicBool,
}

const BUNDLE_VARIANT_MULTIPLIERS: [f64; 3] = [1.0, 1.25, 1.5];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LifecycleSubmission {
    Submit,
    Skip,
}

#[derive(Debug, Clone, Default)]
pub struct ExecutionSummary {
    pub realized_pnl_usd: Option<f64>,
    pub spent_input: Option<u128>,
    pub received_output: Option<u128>,
    pub signatures: Vec<String>,
}

#[derive(Debug, Clone)]
struct SubmissionReceipt {
    handle: String,
    via_bundle: bool,
}

impl<C: RpcClient> Executor<C> {
    pub fn new(
        metrics: Arc<Metrics>,
        config: Arc<AppConfig>,
        rpc: Arc<C>,
        dex_connectors: Vec<Arc<dyn DexConnector>>,
        lifecycle: Option<Arc<TradeLifecycleManager>>,
    ) -> Self {
        let bundle = BundleService::new(config.clone(), metrics.clone());
        let signer = Self::load_signer(&config)
            .expect("Failed to load keypair - check config keypair_path");
        let inventory = match InventoryManager::new(config.clone(), signer.clone()) {
            Ok(manager) => Some(Arc::new(manager) as Arc<dyn InventoryView>),
            Err(err) => {
                warn!(
                    error = %err,
                    "Failed to start inventory management, ATA staging is disabled"
                );
                None
            }
        };
        Self {
            config,
            rpc,
            bundle,
            dex_connectors,
            signer,
            lifecycle,
            inventory,
            metrics,
            flash_inflight: AtomicBool::new(false),
        }
    }

    fn load_signer(config: &AppConfig) -> Result<Arc<Keypair>> {
        let data = fs::read_to_string(&config.keypair_path)
            .with_context(|| format!("Could not read keypair file: {:?}", config.keypair_path))?;
        let bytes: Vec<u8> = serde_json::from_str(&data).context("keypair JSON parse failed")?;
        let keypair = Keypair::from_bytes(&bytes).context("keypair deserialize error")?;
        Ok(Arc::new(keypair))
    }

    fn signer_pubkey(&self) -> solana_sdk::pubkey::Pubkey {
        self.signer.pubkey()
    }

    pub fn inventory_manager(&self) -> Option<Arc<dyn InventoryView>> {
        self.inventory.clone()
    }

    fn connector_for(&self, source: DexSource) -> Result<Arc<dyn DexConnector>> {
        self.dex_connectors
            .iter()
            .find(|c| c.source() == source)
            .cloned()
            .ok_or_else(|| anyhow!("connector {:?} not registered", source))
    }

    pub async fn execute(
        &self,
        route: &RouteCandidate,
        mode: ExecutionMode,
    ) -> Result<ExecutionSummary> {
        if route.total_price_impact_bps > self.config.max_slippage_bps {
            return Err(anyhow!("slippage limit exceeded"));
        }
        if self.config.priority_fee_microlamports > 10_000_000 {
            return Err(anyhow!("priority fee too high"));
        }

        if matches!(mode, ExecutionMode::Live) {
            if let Some(manager) = &self.inventory {
                manager.prepare_route(route).await?;
            }
        }

        match route.route_type {
            RouteType::Direct => self.execute_direct(route, mode).await,
            RouteType::TwoHop { .. } => self.execute_two_leg(route, mode).await,
            RouteType::ThreeHop { .. } => {
                Err(anyhow!("three-hop execution is not yet implemented"))
            }
        }
    }

    async fn execute_direct(
        &self,
        route: &RouteCandidate,
        mode: ExecutionMode,
    ) -> Result<ExecutionSummary> {
        let primary_source = route
            .source_chain
            .first()
            .copied()
            .unwrap_or(DexSource::Jupiter);

        match primary_source {
            DexSource::Raydium | DexSource::Orca => {
                self.execute_native(route, primary_source, mode).await
            }
            _ => self.execute_via_jupiter(route, mode).await,
        }
    }

    async fn execute_two_leg(
        &self,
        route: &RouteCandidate,
        mode: ExecutionMode,
    ) -> Result<ExecutionSummary> {
        if route.path.len() != 3 || route.source_chain.len() != 2 {
            return Err(anyhow!(
                "two-leg execution expects 3 path entries and 2 dex sources (route={:?})",
                route.path
            ));
        }

        let mut summary = ExecutionSummary::default();
        let input_mint = route.path[0].clone();
        let intermediate_mint = route.path[1].clone();
        let output_mint = route.path[2].clone();

        let first_source = route.source_chain[0];
        let second_source = route.source_chain[1];

        let first_connector = self.connector_for(first_source)?;
        let second_connector = self.connector_for(second_source)?;

        let leg1_request = QuoteRequest {
            input_mint: input_mint.clone(),
            output_mint: intermediate_mint.clone(),
            amount_in_base_units: route.amount_in,
            max_slippage_bps: self.config.max_slippage_bps,
            max_accounts: Some(24),
            only_direct_routes: Some(true),
        };
        let leg1_quote = first_connector.quote(leg1_request).await?;
        if leg1_quote.amount_out_base_units == 0 {
            return Err(anyhow!("first leg returned zero output"));
        }

        let leg2_request = QuoteRequest {
            input_mint: intermediate_mint.clone(),
            output_mint: output_mint.clone(),
            amount_in_base_units: leg1_quote.amount_out_base_units,
            max_slippage_bps: self.config.max_slippage_bps,
            max_accounts: Some(24),
            only_direct_routes: Some(true),
        };
        let leg2_quote = second_connector.quote(leg2_request).await?;
        if leg2_quote.amount_out_base_units == 0 {
            return Err(anyhow!("second leg returned zero output"));
        }

        let aggregate_quote = QuoteResponse {
            input_mint: input_mint.clone(),
            output_mint: output_mint.clone(),
            amount_in_base_units: route.amount_in,
            amount_out_base_units: leg2_quote.amount_out_base_units,
            price_impact_bps: leg1_quote
                .price_impact_bps
                .saturating_add(leg2_quote.price_impact_bps),
            fees_total_bps: leg1_quote
                .fees_total_bps
                .saturating_add(leg2_quote.fees_total_bps),
            source: first_source,
            route_plan: None,
        };

        if let Some(flash_summary) = self
            .try_execute_flash_arbitrage(
                route,
                &aggregate_quote,
                &input_mint,
                &output_mint,
                leg1_quote.clone(),
                leg2_quote.clone(),
                first_connector.clone(),
                second_connector.clone(),
                mode.clone(),
            )
            .await?
        {
            return Ok(flash_summary);
        }

        let strategy_label = format!("cross_dex::{:?}->{:?}", first_source, second_source);
        let lifecycle_ctx = self
            .prepare_lifecycle_context(
                route,
                &aggregate_quote,
                &input_mint,
                &output_mint,
                mode.clone(),
                &strategy_label,
            )
            .await?;

        if let Some(ctx) = lifecycle_ctx.as_ref() {
            ctx.log_event(
                LifecycleEventLevel::Info,
                "Starting cross DEX execution",
                Some(format!(
                    "legs={:?}->{:?} amount_in={} est_out={}",
                    first_source, second_source, route.amount_in, leg2_quote.amount_out_base_units
                )),
            );
        }

        let lifecycle_ctx_ref = lifecycle_ctx.as_ref();
        let leg1_stage = format!("cross_dex_leg1::{:?}", first_source);
        let leg2_stage = format!("cross_dex_leg2::{:?}", second_source);

        match mode {
            ExecutionMode::Shadow => {
                let _ = self
                    .execute_leg(
                        first_connector.clone(),
                        leg1_quote.clone(),
                        ExecutionMode::Shadow,
                        lifecycle_ctx_ref,
                        LifecycleSubmission::Skip,
                        &leg1_stage,
                    )
                    .await?;

                let _ = self
                    .execute_leg(
                        second_connector.clone(),
                        leg2_quote.clone(),
                        ExecutionMode::Shadow,
                        lifecycle_ctx_ref,
                        LifecycleSubmission::Skip,
                        &leg2_stage,
                    )
                    .await?;

                Ok(summary)
            }
            ExecutionMode::Live => {
                let priority_base = self.config.priority_fee_microlamports as f64;
                let tip_base = self.config.jito.tip_lamports as f64;
                let priority_levels: Vec<u64> = if priority_base == 0.0 {
                    vec![0; BUNDLE_VARIANT_MULTIPLIERS.len()]
                } else {
                    BUNDLE_VARIANT_MULTIPLIERS
                        .iter()
                        .map(|mult| ((priority_base * mult).round() as u64).max(1))
                        .collect()
                };

                let tip_levels: Vec<u64> = if tip_base == 0.0 {
                    vec![0; BUNDLE_VARIANT_MULTIPLIERS.len()]
                } else {
                    BUNDLE_VARIANT_MULTIPLIERS
                        .iter()
                        .map(|mult| ((tip_base * mult).round() as u64).max(1))
                        .collect()
                };

                let mut bundle_success: Option<BundleSubmitSuccess> = None;
                let mut last_error: Option<anyhow::Error> = None;

                for (idx, priority_level) in priority_levels.iter().enumerate() {
                    let tip_level = tip_levels
                        .get(idx)
                        .copied()
                        .unwrap_or(self.config.jito.tip_lamports);

                    let leg1_tx = match self
                        .prepare_leg_bundle_tx_with_priority(
                            first_connector.clone(),
                            leg1_quote.clone(),
                            *priority_level,
                        )
                        .await
                    {
                        Ok(tx) => tx,
                        Err(err) => {
                            warn!(
                                variant = idx,
                                priority_microlamports = *priority_level,
                                "Failed to prepare Leg1 bundle: {err}"
                            );
                            last_error = Some(err);
                            continue;
                        }
                    };

                    let leg2_tx = match self
                        .prepare_leg_bundle_tx_with_priority(
                            second_connector.clone(),
                            leg2_quote.clone(),
                            *priority_level,
                        )
                        .await
                    {
                        Ok(tx) => tx,
                        Err(err) => {
                            warn!(
                                variant = idx,
                                priority_microlamports = *priority_level,
                                "Failed to prepare Leg2 bundle: {err}"
                            );
                            last_error = Some(err);
                            continue;
                        }
                    };

                    if let Some(ctx) = lifecycle_ctx_ref {
                        ctx.log_event(
                            LifecycleEventLevel::Info,
                            "Jito bundle variant is being prepared",
                            Some(format!(
                                "variant={} priority={} tip={}",
                                idx, priority_level, tip_level
                            )),
                        );
                    }

                    let variant_label = format!("{}", idx);
                    self.metrics
                        .bundle_sent_total
                        .with_label_values(&[variant_label.as_str()])
                        .inc();
                    match self
                        .bundle
                        .submit_bundle_with_tip(
                            vec![
                                BundleTx {
                                    tx_base64: leg1_tx.clone(),
                                },
                                BundleTx {
                                    tx_base64: leg2_tx.clone(),
                                },
                            ],
                            Some(tip_level),
                        )
                        .await
                    {
                        Ok(Some(success)) => {
                            self.metrics.bundle_win_total.inc();
                            bundle_success = Some(success);
                            if let Some(ctx) = lifecycle_ctx_ref {
                                ctx.log_event(
                                    LifecycleEventLevel::Info,
                                    "Jito bundle variant sent",
                                    Some(format!(
                                        "variant={} priority={} tip={}",
                                        idx, priority_level, tip_level
                                    )),
                                );
                            }
                            break;
                        }
                        Ok(None) => {
                            self.metrics
                                .bundle_fail_total
                                .with_label_values(&["disabled"])
                                .inc();
                            continue;
                        }
                        Err(err) => {
                            warn!(
                                variant = idx,
                                priority_microlamports = *priority_level,
                                tip_lamports = tip_level,
                                "Jito bundle variant fails: {err}"
                            );
                            self.metrics
                                .bundle_fail_total
                                .with_label_values(&["submit_error"])
                                .inc();
                            last_error = Some(err);
                        }
                    }
                }

                let bundle_success = match bundle_success {
                    Some(success) => success,
                    None => {
                        let err = last_error
                            .unwrap_or_else(|| anyhow!("All bundle variants failed"));
                        self.metrics
                            .bundle_fail_total
                            .with_label_values(&["exhausted"])
                            .inc();
                        if let Some(ctx) = lifecycle_ctx_ref {
                            let _ = ctx.finalize_failure(&err.to_string()).await;
                        }
                        return Err(err);
                    }
                };

                let bundle_handle = format!("bundle::{}", bundle_success.bundle_id);
                summary.signatures.push(format!("{bundle_handle}#leg1"));
                summary.signatures.push(format!("{bundle_handle}#leg2"));

                if let Some(ctx) = lifecycle_ctx_ref {
                    ctx.mark_submitted(Some(&bundle_handle)).await?;
                    let details = bundle_success
                        .tip_account
                        .as_deref()
                        .map(|acc| {
                            format!("bundle_id={} tip_account={acc}", bundle_success.bundle_id)
                        })
                        .unwrap_or_else(|| format!("bundle_id={}", bundle_success.bundle_id));
                    ctx.log_event(
                        LifecycleEventLevel::Info,
                        "Cross DEX bundle completed successfully",
                        Some(details),
                    );
                    match ctx.finalize_success().await {
                        Ok(settlement) => {
                            summary.realized_pnl_usd = Some(settlement.pnl_usd);
                            summary.spent_input = Some(settlement.spent_input);
                            summary.received_output = Some(settlement.received_output);
                        }
                        Err(err) => {
                            let err_str = err.to_string();
                            let _ = ctx.finalize_failure(&err_str).await;
                            return Err(err);
                        }
                    }
                }

                Ok(summary)
            }
        }
    }

    async fn prepare_leg_bundle_tx_with_priority(
        &self,
        connector: Arc<dyn DexConnector>,
        quote_resp: QuoteResponse,
        priority_microlamports: u64,
    ) -> Result<String> {
        match connector.source() {
            DexSource::Raydium | DexSource::Orca => {
                let swap_req = SwapRequest {
                    quote_response: quote_resp,
                    user_public_key: self.signer_pubkey().to_string(),
                    compute_unit_price: Some(priority_microlamports),
                    prioritization_fee_lamports: Some(priority_microlamports),
                    slippage_bps: Some(self.config.max_slippage_bps),
                };

                let plan = connector.swap_plan(swap_req).await?;
                if plan.payer != self.signer_pubkey() {
                    return Err(anyhow!(
                        "swap plan payer {} expected {}",
                        plan.payer,
                        self.signer_pubkey()
                    ));
                }

                let (_, tx_base64) = self.build_signed_transaction_base64(&plan).await?;
                Ok(tx_base64)
            }
            DexSource::Jupiter => {
                let swap_req = SwapRequest {
                    quote_response: quote_resp,
                    user_public_key: self.signer_pubkey().to_string(),
                    compute_unit_price: Some(priority_microlamports),
                    prioritization_fee_lamports: Some(priority_microlamports),
                    slippage_bps: Some(self.config.max_slippage_bps),
                };
                let swap_resp = connector.swap(swap_req).await?;
                let signed_b64 = self.sign_jupiter_transaction(&swap_resp.transaction_base64)?;
                Ok(signed_b64)
            }
            other => Err(anyhow!(
                "connector {:?} not supported for cross-dex bundle leg",
                other
            )),
        }
    }

    async fn execute_leg(
        &self,
        connector: Arc<dyn DexConnector>,
        quote_resp: QuoteResponse,
        mode: ExecutionMode,
        lifecycle_ctx: Option<&LifecycleExecutionContext>,
        submission: LifecycleSubmission,
        stage_label: &str,
    ) -> Result<Option<SubmissionReceipt>> {
        match connector.source() {
            DexSource::Raydium | DexSource::Orca => {
                let swap_req = SwapRequest {
                    quote_response: quote_resp.clone(),
                    user_public_key: self.signer_pubkey().to_string(),
                    compute_unit_price: Some(self.config.priority_fee_microlamports),
                    prioritization_fee_lamports: Some(self.config.priority_fee_microlamports),
                    slippage_bps: Some(self.config.max_slippage_bps),
                };

                let plan = connector.swap_plan(swap_req).await?;
                if plan.payer != self.signer_pubkey() {
                    return Err(anyhow!(
                        "swap plan payer {} expected {}",
                        plan.payer,
                        self.signer_pubkey()
                    ));
                }

                match mode {
                    ExecutionMode::Shadow => {
                        self.simulate_plan(&plan).await?;
                        Ok(None)
                    }
                    ExecutionMode::Live => {
                        let receipt = self
                            .send_plan_with_lifecycle(&plan, lifecycle_ctx, submission, stage_label)
                            .await?;
                        Ok(Some(receipt))
                    }
                }
            }
            DexSource::Jupiter => {
                let swap_req = SwapRequest {
                    quote_response: quote_resp.clone(),
                    user_public_key: self.signer_pubkey().to_string(),
                    compute_unit_price: Some(self.config.priority_fee_microlamports),
                    prioritization_fee_lamports: Some(self.config.priority_fee_microlamports),
                    slippage_bps: Some(self.config.max_slippage_bps),
                };
                let swap_resp = connector.swap(swap_req).await?;
                let signed_b64 = self.sign_jupiter_transaction(&swap_resp.transaction_base64)?;

                match mode {
                    ExecutionMode::Shadow => {
                        let sim_result = self.rpc.simulate_transaction(&signed_b64).await?;
                        if !sim_result.success {
                            return Err(anyhow!("Simulation failed: {:?}", sim_result.error));
                        }
                        info!(
                            stage = stage_label,
                            compute_units = sim_result.compute_units_consumed,
                            logs_count = sim_result.logs.len(),
                            "Simulation successful",
                        );
                        Ok(None)
                    }
                    ExecutionMode::Live => {
                        let receipt = self
                            .send_transaction_with_lifecycle(
                                &signed_b64,
                                lifecycle_ctx,
                                submission,
                                stage_label,
                            )
                            .await?;
                        Ok(Some(receipt))
                    }
                }
            }
            other => Err(anyhow!(
                "connector {:?} not supported for cross-dex leg",
                other
            )),
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn try_execute_flash_arbitrage(
        &self,
        route: &RouteCandidate,
        aggregate_quote: &QuoteResponse,
        input_mint: &str,
        output_mint: &str,
        leg1_quote: QuoteResponse,
        leg2_quote: QuoteResponse,
        first_connector: Arc<dyn DexConnector>,
        second_connector: Arc<dyn DexConnector>,
        mode: ExecutionMode,
    ) -> Result<Option<ExecutionSummary>> {
        if !self.config.flash_loan.enabled {
            return Ok(None);
        }

        let guard = match FlashLoanGuard::acquire(&self.flash_inflight) {
            Ok(guard) => guard,
            Err(err) => {
                debug!(error = %err, "Flash loan guard could not be obtained, fallback route will be used");
                return Ok(None);
            }
        };

        let adapter = match MarginfiFlashLoan::try_new(&self.config) {
            Ok(adapter) => adapter,
            Err(err) => {
                warn!(error = %err, "Failed to create marginfi flash loan adapter");
                return Ok(None);
            }
        };

        for mint in &route.path {
            if !adapter.whitelist_contains(mint) {
                debug!(mint, "Flash loan non-whitelist mint detected");
                return Ok(None);
            }
        }

        let input_mint_pubkey =
            Pubkey::from_str(input_mint).context("Flash loan input mint parse edilemedi")?;
        if !adapter.supports_mint(&input_mint_pubkey) {
            debug!(
                input_mint,
                "Flash loan adapter is not configured for this mint"
            );
            return Ok(None);
        }

        let pipeline_builder = ActionPipeline::new(self.signer_pubkey());
        let pipeline = match pipeline_builder
            .build_two_leg_arbitrage(
                first_connector.clone(),
                second_connector.clone(),
                leg1_quote.clone(),
                leg2_quote.clone(),
                self.config.flash_loan.max_slippage_bps,
            )
            .await
        {
            Ok(pipeline) => pipeline,
            Err(err) => {
                warn!(error = %err, "Flash loan action pipeline could not be created");
                return Ok(None);
            }
        };

        let input_decimals = self.decimals_for_mint(input_mint);
        if let Some(limit_tokens) = adapter.borrow_limit_tokens(&input_mint_pubkey) {
            if limit_tokens > 0.0 {
                let scale = 10f64.powi(input_decimals as i32);
                let max_units = (limit_tokens * scale).floor().max(0.0) as u128;
                if route.amount_in > max_units {
                    debug!(
                        requested = route.amount_in,
                        max = max_units,
                        mint = input_mint,
                        "Flash loan borrowing limit exceeded"
                    );
                    return Ok(None);
                }
            }
        }

        let borrow_amount = match u64::try_from(route.amount_in) {
            Ok(amount) => amount,
            Err(_) => {
                warn!(
                    amount = route.amount_in,
                    "Flash loan amount exceeds u64 range"
                );
                return Ok(None);
            }
        };

        let repay_amount = borrow_amount;
        let final_out = leg2_quote.amount_out_base_units;
        if final_out < repay_amount as u128 {
            debug!(
                final_out,
                repay_amount, "Flash loan repayment cannot be met by expected output"
            );
            return Ok(None);
        }

        let total_slippage = leg1_quote
            .price_impact_bps
            .saturating_add(leg2_quote.price_impact_bps);
        if total_slippage > self.config.flash_loan.max_slippage_bps {
            self.metrics.slippage_violation_total.inc();
            debug!(
                total_slippage,
                max = self.config.flash_loan.max_slippage_bps,
                "Flash loan slippage limit exceeded"
            );
            return Ok(None);
        }

        if route.total_price_impact_bps > adapter.max_price_impact_bps() {
            self.metrics.slippage_violation_total.inc();
            debug!(
                total_price_impact = route.total_price_impact_bps,
                max = adapter.max_price_impact_bps(),
                "Flash loan price-impact limit exceeded"
            );
            return Ok(None);
        }

        let profit_base_units = final_out.saturating_sub(repay_amount as u128);
        let profit_base = self.base_units_to_ui(profit_base_units, input_decimals);
        if let Some(min_base) = self.config.flash_loan.min_pnl_base {
            if profit_base < min_base {
                debug!(
                    profit_base,
                    min = min_base,
                    "Flash loan does not meet the profitability threshold (base)"
                );
                return Ok(None);
            }
        }

        let profit_usd_estimate = route.estimated_pnl_usd.max(0.0);
        if profit_usd_estimate < self.config.flash_loan.min_pnl_usd {
            debug!(
                profit_usd_estimate,
                min = self.config.flash_loan.min_pnl_usd,
                "Flash loan does not meet profitability threshold"
            );
            return Ok(None);
        }

        let borrower_ata = get_associated_token_address(&self.signer_pubkey(), &input_mint_pubkey);

        let extra_accounts = adapter
            .default_remaining_accounts(&input_mint_pubkey)
            .context("Flash loan remaining accounts could not be resolved")?;
        let flash_accounts = FlashAccounts {
            user_token_account: borrower_ata,
            signer: self.signer_pubkey(),
            remaining: extra_accounts.clone(),
        };

        let pipeline_len = pipeline.instructions.len() as u64;
        let body_len = pipeline_len + 4;
        let compute_budget_ix_count = 2u64;
        let end_index = compute_budget_ix_count + body_len - 1;

        self.metrics.flash_borrow_total.inc();
        let borrow_ix = adapter
            .build_borrow_ix(input_mint_pubkey, borrow_amount, &flash_accounts)
            .context("Failed to create flash loan borrow ix")?;
        let repay_ix = adapter
            .build_repay_ix(input_mint_pubkey, repay_amount, &flash_accounts)
            .context("Failed to create flash loan repay ix")?;
        let start_ix = adapter.start_flashloan_ix(end_index, self.signer_pubkey());
        let end_ix = adapter
            .end_flashloan_ix(self.signer_pubkey(), extra_accounts, &input_mint_pubkey)
            .context("Failed to create flash loan end ix")?;

        let mut body_instructions = Vec::with_capacity(body_len as usize);
        body_instructions.push(start_ix);
        body_instructions.push(borrow_ix);
        body_instructions.extend(pipeline.instructions.clone());
        body_instructions.push(repay_ix);
        body_instructions.push(end_ix);

        let first_source = route.source_chain[0];
        let second_source = route.source_chain[1];

        let lifecycle_ctx = if matches!(mode, ExecutionMode::Live) {
            let label = format!("flash_cross_dex::{:?}->{:?}", first_source, second_source);
            let ctx = self
                .prepare_lifecycle_context(
                    route,
                    aggregate_quote,
                    input_mint,
                    output_mint,
                    mode.clone(),
                    &label,
                )
                .await?;
            if let Some(ctx_ref) = ctx.as_ref() {
                ctx_ref.log_event(
                    LifecycleEventLevel::Info,
                    "Marginfi flash loan pipeline is being prepared",
                    Some(format!(
                        "borrow={} expected_profit_usd={:.6} expected_profit_base={:.6}",
                        borrow_amount, profit_usd_estimate, profit_base
                    )),
                );
            }
            ctx
        } else {
            None
        };

        let blockhash_str = self.rpc.get_latest_blockhash().await?;
        let blockhash =
            Hash::from_str(&blockhash_str).context("Flash loan blockhash parse error")?;

        let variants = self.build_flash_variants(&body_instructions, &adapter, blockhash)?;
        if variants.is_empty() {
            if let Some(ctx_ref) = lifecycle_ctx.as_ref() {
                let _ = ctx_ref
                    .finalize_failure("Could not create transaction to send for flash loan")
                    .await;
            }
            return Ok(None);
        }

        let (first_priority, first_tx) = &variants[0];
        let sim_result = self.rpc.simulate_transaction(first_tx).await?;
        if !sim_result.success {
            if let Some(ctx_ref) = lifecycle_ctx.as_ref() {
                let _ = ctx_ref
                    .finalize_failure("Flash loan simulation failed")
                    .await;
            }
            return Err(anyhow!(
                "Flash loan simulation failed: {:?}",
                sim_result.error
            ));
        }

        if let Some(ctx_ref) = lifecycle_ctx.as_ref() {
            ctx_ref.log_event(
                LifecycleEventLevel::Info,
                "Flash loan simulation successful",
                Some(format!(
                    "priority={} compute_units={}",
                    first_priority, sim_result.compute_units_consumed
                )),
            );
        }

        let mut summary = ExecutionSummary {
            spent_input: Some(route.amount_in),
            received_output: Some(final_out),
            realized_pnl_usd: Some(profit_usd_estimate),
            ..Default::default()
        };

        if matches!(mode, ExecutionMode::Shadow) {
            return Ok(Some(summary));
        }

        let tip_lamports = self.config.jito.tip_lamports.max(1);
        let lifecycle_ctx_ref = lifecycle_ctx.as_ref();
        let mut recorded_signature: Option<String> = None;
        let mut last_error_msg: Option<String> = None;
        let mut bundle_success: Option<BundleSubmitSuccess> = None;

        for (idx, (priority, tx_base64)) in variants.iter().enumerate() {
            if let Some(ctx_ref) = lifecycle_ctx_ref {
                ctx_ref.log_event(
                    LifecycleEventLevel::Info,
                    "Flash loan bundle sending attempt",
                    Some(format!(
                        "variant={} priority={} tip={}",
                        idx, priority, tip_lamports
                    )),
                );
            }

            self.metrics
                .bundle_sent_total
                .with_label_values(&[&idx.to_string()])
                .inc();

            match self
                .bundle
                .submit_bundle_with_tip(
                    vec![BundleTx {
                        tx_base64: tx_base64.clone(),
                    }],
                    Some(tip_lamports),
                )
                .await
            {
                Ok(Some(success)) => {
                    self.metrics.bundle_win_total.inc();
                    self.metrics.flash_repay_total.inc();
                    if profit_usd_estimate > 0.0 {
                        self.metrics
                            .flash_arbitrage_pnl_total_usd
                            .inc_by(profit_usd_estimate);
                    }
                    let handle = format!("bundle::{}#flash", success.bundle_id);
                    if let Some(ctx_ref) = lifecycle_ctx_ref {
                        ctx_ref.log_event(
                            LifecycleEventLevel::Info,
                            "Flash loan bundle submission successful",
                            Some(format!(
                                "bundle_id={} tip_account={:?}",
                                success.bundle_id, success.tip_account
                            )),
                        );
                    }
                    recorded_signature = Some(handle);
                    bundle_success = Some(success);
                    break;
                }
                Ok(None) => match self.rpc.send_transaction(tx_base64).await {
                    Ok(sig) => {
                        if let Some(ctx_ref) = lifecycle_ctx_ref {
                            ctx_ref.log_event(
                                LifecycleEventLevel::Info,
                                "Flash loan RPC sending successful",
                                Some(format!("signature={sig}")),
                            );
                        }
                        recorded_signature = Some(sig);
                        break;
                    }
                    Err(err) => {
                        warn!(
                            variant = idx,
                            error = %err,
                            "Flash loan RPC send failed"
                        );
                        self.metrics
                            .bundle_fail_total
                            .with_label_values(&["rpc"])
                            .inc();
                        last_error_msg = Some(err.to_string());
                    }
                },
                Err(err) => {
                    warn!(
                        variant = idx,
                        priority = priority,
                        error = %err,
                        "Flash loan bundle submission failed"
                    );
                    self.metrics
                        .bundle_fail_total
                        .with_label_values(&["submit_error"])
                        .inc();
                    last_error_msg = Some(err.to_string());
                }
            }
        }

        let signature_value = match recorded_signature.clone() {
            Some(value) => value,
            None => {
                let reason = last_error_msg
                    .clone()
                    .unwrap_or_else(|| "Flash loan bundle submission failed".to_string());
                if let Some(ctx_ref) = lifecycle_ctx_ref {
                    let _ = ctx_ref.finalize_failure(&reason).await;
                }
                return Err(anyhow!(reason));
            }
        };

        if let Some(ctx_ref) = lifecycle_ctx_ref {
            ctx_ref.mark_submitted(Some(&signature_value)).await?;
            if let Some(success) = bundle_success {
                ctx_ref.log_event(
                    LifecycleEventLevel::Info,
                    "Flash loan Jito bundle approved",
                    Some(format!(
                        "bundle_id={} tip_account={:?}",
                        success.bundle_id, success.tip_account
                    )),
                );
            }
            let settlement = ctx_ref.finalize_success().await?;
            summary.realized_pnl_usd = Some(settlement.pnl_usd);
            summary.spent_input = Some(settlement.spent_input);
            summary.received_output = Some(settlement.received_output);
        }

        summary.signatures.push(signature_value);
        drop(guard);
        Ok(Some(summary))
    }

    async fn execute_native(
        &self,
        route: &RouteCandidate,
        dex: DexSource,
        mode: ExecutionMode,
    ) -> Result<ExecutionSummary> {
        if route.path.len() < 2 {
            return Err(anyhow!(
                "native execution requires at least input/output mints (route={:?})",
                route.path
            ));
        }

        let mut summary = ExecutionSummary::default();
        let connector = self.connector_for(dex)?;

        let input_mint = route.path.first().unwrap().clone();
        let output_mint = route.path.last().unwrap().clone();

        let quote_req = QuoteRequest {
            input_mint: input_mint.clone(),
            output_mint: output_mint.clone(),
            amount_in_base_units: route.amount_in,
            max_slippage_bps: self.config.max_slippage_bps,
            max_accounts: Some(24),
            only_direct_routes: Some(true),
        };

        let quote_resp = connector.quote(quote_req).await?;
        let stage_label = format!("native::{:?}", dex);

        let lifecycle_ctx = self
            .prepare_lifecycle_context(
                route,
                &quote_resp,
                &input_mint,
                &output_mint,
                mode.clone(),
                &stage_label,
            )
            .await?;

        let swap_req = SwapRequest {
            quote_response: quote_resp.clone(),
            user_public_key: self.signer_pubkey().to_string(),
            compute_unit_price: Some(self.config.priority_fee_microlamports),
            prioritization_fee_lamports: Some(self.config.priority_fee_microlamports),
            slippage_bps: Some(self.config.max_slippage_bps),
        };

        let plan = connector.swap_plan(swap_req).await?;
        if plan.payer != self.signer_pubkey() {
            return Err(anyhow!(
                "swap plan payer {} did not match expected {}",
                plan.payer,
                self.signer_pubkey()
            ));
        }

        match mode {
            ExecutionMode::Shadow => {
                self.simulate_plan(&plan).await?;
                Ok(summary)
            }
            ExecutionMode::Live => {
                let receipt = match self
                    .send_plan_with_lifecycle(
                        &plan,
                        lifecycle_ctx.as_ref(),
                        LifecycleSubmission::Submit,
                        &stage_label,
                    )
                    .await
                {
                    Ok(receipt) => receipt,
                    Err(err) => {
                        if let Some(ctx) = lifecycle_ctx.as_ref() {
                            let _ = ctx.finalize_failure(&err.to_string()).await;
                        }
                        return Err(err);
                    }
                };

                summary.signatures.push(receipt.handle.clone());

                if let Some(ctx) = lifecycle_ctx.as_ref() {
                    if receipt.via_bundle {
                        ctx.log_event(
                            LifecycleEventLevel::Info,
                            "Delivered via Jito bundle",
                            Some(receipt.handle.clone()),
                        );
                    } else if let Err(err) = ctx.await_confirmation(&receipt.handle).await {
                        let _ = ctx.finalize_failure(&err.to_string()).await;
                        return Err(err);
                    }
                    match ctx.finalize_success().await {
                        Ok(settlement) => {
                            summary.realized_pnl_usd = Some(settlement.pnl_usd);
                            summary.spent_input = Some(settlement.spent_input);
                            summary.received_output = Some(settlement.received_output);
                        }
                        Err(err) => {
                            let _ = ctx.finalize_failure(&err.to_string()).await;
                            return Err(err);
                        }
                    }
                }
                Ok(summary)
            }
        }
    }

    async fn simulate_plan(&self, plan: &NativeSwapPlan) -> Result<()> {
        let (_, tx_base64) = self.build_signed_transaction_base64(plan).await?;
        let sim = self.rpc.simulate_transaction(&tx_base64).await?;
        if !sim.success {
            return Err(anyhow!("Simulation failed: {:?}", sim.error));
        }
        info!(
            compute_units = sim.compute_units_consumed,
            logs = sim.logs.len(),
            "Simulation successful"
        );
        Ok(())
    }

    async fn try_submit_via_jito(
        &self,
        tx_base64: &str,
        stage_label: &str,
        lifecycle_ctx: Option<&LifecycleExecutionContext>,
        submission: LifecycleSubmission,
    ) -> Result<Option<SubmissionReceipt>> {
        if !self.config.jito.enabled {
            return Ok(None);
        }

        match self
            .bundle
            .submit_bundle(vec![BundleTx {
                tx_base64: tx_base64.to_string(),
            }])
            .await
        {
            Ok(Some(bundle)) => {
                let placeholder = format!("bundle::{}", bundle.bundle_id);
                if let Some(ctx) = lifecycle_ctx {
                    let details = bundle
                        .tip_account
                        .as_deref()
                        .map(|acc| {
                            format!(
                                "stage={} bundle_id={} tip_account={acc}",
                                stage_label, bundle.bundle_id
                            )
                        })
                        .unwrap_or_else(|| {
                            format!("stage={} bundle_id={}", stage_label, bundle.bundle_id)
                        });
                    ctx.log_event(
                        LifecycleEventLevel::Info,
                        "Jito bundle sent",
                        Some(details),
                    );
                    if submission == LifecycleSubmission::Submit {
                        ctx.mark_submitted(Some(&placeholder)).await?;
                    }
                }
                info!(bundle_id = %bundle.bundle_id, endpoint = %bundle.endpoint, "Transaction submitted via Jito bundle");
                Ok(Some(SubmissionReceipt {
                    handle: placeholder,
                    via_bundle: true,
                }))
            }
            Ok(None) => {
                warn!(
                    stage = stage_label,
                    "Jito bundle module not available, falling back to standard RPC dispatch"
                );
                Ok(None)
            }
            Err(err) => {
                let err_str = err.to_string();
                if let Some(ctx) = lifecycle_ctx {
                    let _ = ctx.finalize_failure(&err_str).await;
                }
                Err(err)
            }
        }
    }

    async fn send_plan_with_lifecycle(
        &self,
        plan: &NativeSwapPlan,
        lifecycle_ctx: Option<&LifecycleExecutionContext>,
        submission: LifecycleSubmission,
        stage_label: &str,
    ) -> Result<SubmissionReceipt> {
        let max_retries = 3;
        let mut last_error: Option<anyhow::Error> = None;
        for attempt in 0..max_retries {
            let (_tx, tx_base64) = self.build_signed_transaction_base64(plan).await?;
            if let Some(ctx) = lifecycle_ctx {
                if let Err(err) = ctx.record_transaction_payload(&tx_base64).await {
                    warn!(error = %err, "Lifecycle payload kaydedilemedi");
                }
                ctx.log_event(
                    LifecycleEventLevel::Info,
                    format!("{} payload prepared", stage_label),
                    Some(format!("attempt={}", attempt)),
                );
            }

            if let Some(receipt) = self
                .try_submit_via_jito(&tx_base64, stage_label, lifecycle_ctx, submission)
                .await?
            {
                return Ok(receipt);
            }

            info!(attempt, "Sending native transaction via RPC");

            match self.rpc.send_transaction_race(&tx_base64).await {
                Ok(signature) => {
                    if let Some(ctx) = lifecycle_ctx {
                        ctx.log_event(
                            LifecycleEventLevel::Info,
                            format!("{} submitted", stage_label),
                            Some(signature.clone()),
                        );
                        if submission == LifecycleSubmission::Submit {
                            ctx.mark_submitted(Some(&signature)).await?;
                        }
                    }
                    info!(%signature, "Swap submitted via RPC");
                    return Ok(SubmissionReceipt {
                        handle: signature,
                        via_bundle: false,
                    });
                }
                Err(err) => {
                    let err_str = err.to_string();
                    warn!(attempt, error = %err_str, "Swap submission failed");
                    if let Some(ctx) = lifecycle_ctx {
                        ctx.on_retry(attempt + 1, &err_str).await?;
                        ctx.log_event(
                            LifecycleEventLevel::Warn,
                            format!("{} retry", stage_label),
                            Some(format!("attempt={} error={}", attempt + 1, err_str)),
                        );
                    }

                    if self.is_blockhash_error(&err_str) && attempt + 1 < max_retries {
                        sleep(Duration::from_millis(200 * (attempt + 1) as u64)).await;
                        continue;
                    }

                    if self.is_slippage_error(&err_str) {
                        if let Some(ctx) = lifecycle_ctx {
                            ctx.finalize_failure(&err_str).await?;
                        }
                        return Err(anyhow!(format!(
                            "Swap rejected due to slippage: {}",
                            err_str
                        )));
                    }

                    last_error = Some(anyhow!(err_str.clone()));
                    if attempt + 1 < max_retries {
                        sleep(Duration::from_millis(250 * (attempt + 1) as u64)).await;
                    }
                }
            }
        }

        Err(last_error.unwrap_or_else(|| anyhow!("Swap retries exhausted")))
    }

    async fn send_transaction_with_lifecycle(
        &self,
        tx_base64: &str,
        lifecycle_ctx: Option<&LifecycleExecutionContext>,
        submission: LifecycleSubmission,
        stage_label: &str,
    ) -> Result<SubmissionReceipt> {
        let max_retries = 3;
        let mut last_error: Option<anyhow::Error> = None;
        for attempt in 0..max_retries {
            info!(attempt, "Broadcasting signed transaction");

            if let Some(receipt) = self
                .try_submit_via_jito(tx_base64, stage_label, lifecycle_ctx, submission)
                .await?
            {
                return Ok(receipt);
            }

            match self.rpc.send_transaction_race(tx_base64).await {
                Ok(signature) => {
                    if let Some(ctx) = lifecycle_ctx {
                        ctx.log_event(
                            LifecycleEventLevel::Info,
                            format!("{} submitted", stage_label),
                            Some(signature.clone()),
                        );
                        if submission == LifecycleSubmission::Submit {
                            ctx.mark_submitted(Some(&signature)).await?;
                        }
                    }
                    info!(%signature, "Transaction submitted via RPC");
                    return Ok(SubmissionReceipt {
                        handle: signature,
                        via_bundle: false,
                    });
                }
                Err(err) => {
                    let err_str = err.to_string();
                    warn!(attempt, error = %err_str, "Transaction submission failed");
                    if let Some(ctx) = lifecycle_ctx {
                        ctx.on_retry(attempt + 1, &err_str).await?;
                        ctx.log_event(
                            LifecycleEventLevel::Warn,
                            format!("{} retry", stage_label),
                            Some(format!("attempt={} error={}", attempt + 1, err_str)),
                        );
                    }

                    if self.is_blockhash_error(&err_str) && attempt + 1 < max_retries {
                        sleep(Duration::from_millis(200 * (attempt + 1) as u64)).await;
                        continue;
                    }

                    if self.is_slippage_error(&err_str) {
                        if let Some(ctx) = lifecycle_ctx {
                            ctx.finalize_failure(&err_str).await?;
                        }
                        return Err(anyhow!(format!(
                            "Swap rejected due to slippage: {}",
                            err_str
                        )));
                    }

                    last_error = Some(anyhow!(err_str.clone()));
                    if attempt + 1 < max_retries {
                        sleep(Duration::from_millis(250 * (attempt + 1) as u64)).await;
                    }
                }
            }
        }

        Err(last_error.unwrap_or_else(|| anyhow!("Transaction retries exhausted")))
    }

    async fn prepare_lifecycle_context(
        &self,
        route: &RouteCandidate,
        quote_resp: &QuoteResponse,
        input_mint: &str,
        output_mint: &str,
        mode: ExecutionMode,
        strategy_label: &str,
    ) -> Result<Option<LifecycleExecutionContext>> {
        if !matches!(mode, ExecutionMode::Live) {
            return Ok(None);
        }

        let manager = match &self.lifecycle {
            Some(mgr) => Arc::clone(mgr),
            None => return Ok(None),
        };

        let metadata = OpportunityMetadata {
            strategy: Some(strategy_label.to_string()),
            pools: route.path.clone(),
            source_descriptions: route
                .source_chain
                .iter()
                .map(|dex| format!("{:?}", dex))
                .collect(),
            notes: Some(format!(
                "impact={}bps fees={}bps",
                quote_resp.price_impact_bps, quote_resp.fees_total_bps
            )),
            ..Default::default()
        };

        let mut opportunity = TradeOpportunity::new(
            route.amount_in,
            quote_resp.amount_out_base_units,
            route.path.clone(),
            route.source_chain.clone(),
            route.route_type.clone(),
            route.estimated_pnl_usd,
        );
        opportunity.metadata = metadata;
        let opportunity_id = opportunity.id.clone();

        manager.register(opportunity).await?;
        manager.mark_accepted(&opportunity_id).await?;
        manager.mark_in_flight(&opportunity_id).await?;
        manager
            .capture_pre_balances(&opportunity_id, input_mint, output_mint)
            .await?;
        manager.log_event(
            &opportunity_id,
            LifecycleEventLevel::Info,
            "Starting process execution",
            Some(format!(
                "amount_in={} expected_out={}",
                route.amount_in, quote_resp.amount_out_base_units
            )),
        );

        Ok(Some(LifecycleExecutionContext {
            manager,
            opportunity_id,
            input_mint: input_mint.to_string(),
            output_mint: output_mint.to_string(),
            expected_in: route.amount_in,
            min_expected_out: quote_resp.amount_out_base_units,
        }))
    }

    async fn build_signed_transaction_base64(
        &self,
        plan: &NativeSwapPlan,
    ) -> Result<(Transaction, String)> {
        if plan.payer != self.signer_pubkey() {
            return Err(anyhow!(
                "plan payer {} signer {} does not match",
                plan.payer,
                self.signer_pubkey()
            ));
        }

        let blockhash_str = self.rpc.get_latest_blockhash().await?;
        let blockhash = Hash::from_str(&blockhash_str).context("Blockhash parse error")?;

        let transaction = Transaction::new_signed_with_payer(
            &plan.instructions,
            Some(&plan.payer),
            &[self.signer.as_ref()],
            blockhash,
        );

        let versioned: VersionedTransaction = transaction.clone().into();
        let serialized = bincode::serialize(&versioned).context("Transaction serialize error")?;
        let transaction_base64 = general_purpose::STANDARD.encode(serialized);
        Ok((transaction, transaction_base64))
    }

    fn decimals_for_mint(&self, mint: &str) -> u8 {
        if let Some(token) = self.config.oracle.tokens.iter().find(|token| {
            token.mint.eq_ignore_ascii_case(mint) || token.symbol.eq_ignore_ascii_case(mint)
        }) {
            token.decimals.unwrap_or(6)
        } else if mint.eq_ignore_ascii_case("So11111111111111111111111111111111111111112") {
            9
        } else {
            6
        }
    }

    fn base_units_to_ui(&self, amount: u128, decimals: u8) -> f64 {
        let scale = 10f64.powi(decimals as i32);
        (amount as f64) / scale
    }

    fn build_flash_variants(
        &self,
        body_instructions: &[Instruction],
        adapter: &MarginfiFlashLoan,
        blockhash: Hash,
    ) -> Result<Vec<(u64, String)>> {
        let mut variants = Vec::new();
        for &priority in adapter.priority_fee_levels() {
            let mut instructions = Vec::with_capacity(body_instructions.len() + 2);
            instructions.push(ComputeBudgetInstruction::set_compute_unit_limit(
                adapter.compute_unit_limit(),
            ));
            instructions.push(ComputeBudgetInstruction::set_compute_unit_price(priority));
            instructions.extend(body_instructions.iter().cloned());
            let message =
                Message::try_compile(&self.signer_pubkey(), &instructions, &[], blockhash)
                    .context("Flash loan mesaj derlenemedi")?;
            let versioned = VersionedMessage::V0(message);
            let tx = VersionedTransaction::try_new(versioned, &[self.signer.as_ref()])
                .context("Flash loan transaction could not be signed")?;
            let serialized =
                bincode::serialize(&tx).context("Flash loan transaction serialize error")?;
            let tx_base64 = general_purpose::STANDARD.encode(serialized);
            variants.push((priority, tx_base64));
        }
        Ok(variants)
    }

    fn is_blockhash_error(&self, err: &str) -> bool {
        err.contains("blockhash") || err.contains("BlockhashNotFound")
    }

    fn is_slippage_error(&self, err: &str) -> bool {
        err.contains("slippage") || err.contains("0x1771")
    }

    async fn execute_via_jupiter(
        &self,
        route: &RouteCandidate,
        mode: ExecutionMode,
    ) -> Result<ExecutionSummary> {
        if route.path.len() < 2 {
            return Err(anyhow!("Jupiter execution requires input/output mints"));
        }

        let mut summary = ExecutionSummary::default();
        let jupiter_connector = self
            .dex_connectors
            .iter()
            .find(|c| c.source() == DexSource::Jupiter)
            .cloned()
            .ok_or_else(|| anyhow!("Jupiter connector not registered"))?;

        let input_mint = route.path[0].clone();
        let output_mint = route.path[1].clone();

        let quote_req = QuoteRequest {
            input_mint: input_mint.clone(),
            output_mint: output_mint.clone(),
            amount_in_base_units: route.amount_in,
            max_slippage_bps: self.config.max_slippage_bps,
            max_accounts: Some(48),
            only_direct_routes: Some(false),
        };

        let quote_resp = jupiter_connector.quote(quote_req).await?;

        let swap_req = SwapRequest {
            quote_response: quote_resp.clone(),
            user_public_key: self.signer_pubkey().to_string(),
            compute_unit_price: Some(self.config.priority_fee_microlamports),
            prioritization_fee_lamports: Some(self.config.priority_fee_microlamports),
            slippage_bps: Some(self.config.max_slippage_bps),
        };

        let swap_resp = jupiter_connector.swap(swap_req).await?;
        let signed_b64 = self.sign_jupiter_transaction(&swap_resp.transaction_base64)?;

        let lifecycle_ctx = self
            .prepare_lifecycle_context(
                route,
                &quote_resp,
                &input_mint,
                &output_mint,
                mode.clone(),
                "jupiter::swap",
            )
            .await?;
        let stage_label = "jupiter::swap";

        if let Some(ctx) = lifecycle_ctx.as_ref() {
            ctx.record_transaction_payload(&signed_b64).await?;
        }

        match mode {
            ExecutionMode::Shadow => {
                let sim_result = self.rpc.simulate_transaction(&signed_b64).await?;
                if !sim_result.success {
                    return Err(anyhow!("Simulation failed: {:?}", sim_result.error));
                }
                info!(
                    compute_units = sim_result.compute_units_consumed,
                    logs_count = sim_result.logs.len(),
                    "Simulation successful"
                );
                Ok(summary)
            }
            ExecutionMode::Live => {
                let receipt = match self
                    .send_transaction_with_lifecycle(
                        &signed_b64,
                        lifecycle_ctx.as_ref(),
                        LifecycleSubmission::Submit,
                        stage_label,
                    )
                    .await
                {
                    Ok(receipt) => receipt,
                    Err(err) => {
                        if let Some(ctx) = lifecycle_ctx.as_ref() {
                            let _ = ctx.finalize_failure(&err.to_string()).await;
                        }
                        return Err(err);
                    }
                };

                summary.signatures.push(receipt.handle.clone());

                if let Some(ctx) = lifecycle_ctx.as_ref() {
                    if receipt.via_bundle {
                        ctx.log_event(
                            LifecycleEventLevel::Info,
                            "Delivered via Jito bundle",
                            Some(receipt.handle.clone()),
                        );
                    } else if let Err(err) = ctx.await_confirmation(&receipt.handle).await {
                        let _ = ctx.finalize_failure(&err.to_string()).await;
                        return Err(err);
                    }

                    match ctx.finalize_success().await {
                        Ok(settlement) => {
                            summary.realized_pnl_usd = Some(settlement.pnl_usd);
                            summary.spent_input = Some(settlement.spent_input);
                            summary.received_output = Some(settlement.received_output);
                        }
                        Err(err) => {
                            let _ = ctx.finalize_failure(&err.to_string()).await;
                            return Err(err);
                        }
                    }
                }

                Ok(summary)
            }
        }
    }

    fn sign_jupiter_transaction(&self, tx_base64: &str) -> Result<String> {
        let tx_bytes = general_purpose::STANDARD
            .decode(tx_base64)
            .map_err(|e| anyhow!("base64 decode failed: {}", e))?;
        let mut transaction: VersionedTransaction =
            bincode::deserialize(&tx_bytes).context("transaction deserialize edilemedi")?;

        let message_bytes = transaction.message.serialize();
        let signature = self.signer.sign_message(&message_bytes);
        transaction.signatures = vec![signature];

        let signed_bytes =
            bincode::serialize(&transaction).context("transaction serialize error")?;
        Ok(general_purpose::STANDARD.encode(signed_bytes))
    }
}

struct LifecycleExecutionContext {
    manager: Arc<TradeLifecycleManager>,
    opportunity_id: String,
    input_mint: String,
    output_mint: String,
    expected_in: u128,
    min_expected_out: u128,
}

impl LifecycleExecutionContext {
    fn log_event(
        &self,
        level: LifecycleEventLevel,
        message: impl Into<String>,
        details: Option<String>,
    ) {
        self.manager
            .log_event(&self.opportunity_id, level, message, details);
    }

    async fn record_transaction_payload(&self, payload: &str) -> Result<()> {
        self.manager
            .record_transaction_payload(&self.opportunity_id, payload)
            .await
    }

    async fn mark_submitted(&self, signature: Option<&str>) -> Result<()> {
        if let Some(sig) = signature {
            self.manager
                .mark_submitted(&self.opportunity_id, sig)
                .await?;
            self.log_event(
                LifecycleEventLevel::Info,
                "Transaction sent to broadcast",
                Some(sig.to_string()),
            );
        } else {
            self.log_event(LifecycleEventLevel::Warn, "Transaction signature could not be obtained", None);
        }
        Ok(())
    }

    async fn await_confirmation(&self, signature: &str) -> Result<()> {
        let status = self.manager.wait_for_min_confirmations(signature).await?;

        self.manager.mark_confirmed(&self.opportunity_id).await?;
        self.log_event(
            LifecycleEventLevel::Info,
            "Transaction confirmation received",
            Some(format!(
                "confirmations={:?} status={:?}",
                status.confirmations,
                status.confirmation_status()
            )),
        );

        if let Err(err) = self.manager.wait_for_finality(signature).await {
            warn!(error = %err, signature = %signature, "Finality wait error");
            self.log_event(
                LifecycleEventLevel::Warn,
                "Error while waiting for finality",
                Some(err.to_string()),
            );
        }

        Ok(())
    }

    async fn finalize_success(&self) -> Result<TradeSettlement> {
        let settlement = self
            .manager
            .finalize_successful_trade(
                &self.opportunity_id,
                &self.input_mint,
                &self.output_mint,
                self.expected_in,
                self.min_expected_out,
            )
            .await?;
        self.log_event(
            LifecycleEventLevel::Info,
            "Transaction completed successfully",
            Some(format!(
                "pnl_usd={:.6} spent={} received={}",
                settlement.pnl_usd, settlement.spent_input, settlement.received_output
            )),
        );
        Ok(settlement)
    }

    async fn finalize_failure(&self, reason: &str) -> Result<()> {
        self.log_event(
            LifecycleEventLevel::Error,
            "Operation failed",
            Some(reason.to_string()),
        );
        self.manager
            .finalize_failed_trade(
                &self.opportunity_id,
                &self.input_mint,
                &self.output_mint,
                0,
                0,
                reason,
            )
            .await
    }

    async fn on_retry(&self, attempt: usize, reason: &str) -> Result<()> {
        self.manager.increment_retry(&self.opportunity_id).await?;
        self.log_event(
            LifecycleEventLevel::Warn,
            "The operation is being retried",
            Some(format!("attempt={} reason={}", attempt, reason)),
        );
        Ok(())
    }
}

struct FlashLoanGuard<'a> {
    flag: &'a AtomicBool,
}

impl<'a> FlashLoanGuard<'a> {
    fn acquire(flag: &'a AtomicBool) -> Result<Self> {
        if flag.swap(true, Ordering::SeqCst) {
            return Err(anyhow!(
                "Flash loan execution is currently in progress, new transaction is on hold"
            ));
        }
        Ok(Self { flag })
    }
}

impl Drop for FlashLoanGuard<'_> {
    fn drop(&mut self) {
        self.flag.store(false, Ordering::SeqCst);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::app::{JitoConfig, JupConfig, OrcaConfig, RaydiumConfig};
    use crate::config::{FlashLoanLender, MarginfiFlashLoanAccounts};
    use crate::dex::traits::{DexConnector, QuoteRequest, QuoteResponse, SwapRequest};
    use crate::dex::types::{DexSource, NativeSwapPlan};
    use crate::mev::engine::{RouteCandidate, RouteType};
    use crate::utils::rpc::{HttpRpcPool, RpcClient, SimulationResult};
    use anyhow::{anyhow, ensure, Result};
    use async_trait::async_trait;
    use serde_json::json;
    use solana_sdk::{
        compute_budget::ComputeBudgetInstruction,
        hash::hash,
        instruction::{AccountMeta, Instruction},
        pubkey::Pubkey,
        signature::Keypair,
    };
    use spl_token;
    use std::collections::HashMap;
    use std::fs;
    use tempfile::tempdir;

    fn create_test_config() -> AppConfig {
        AppConfig {
            network: crate::config::Network::Mainnet,
            keypair_path: std::path::PathBuf::from("keypair.json"),
            exec_mode: crate::config::ExecutionMode::Shadow,
            admin_token: "test_token".to_string(),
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
            flash_loan: Default::default(),
            oracle: Default::default(),
            auto_run: Default::default(),
            arbitrage: Default::default(),
            http_bind: "0.0.0.0:8080".to_string(),
        }
    }

    const USDC_MINT: &str = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v";
    const SOL_MINT: &str = "So11111111111111111111111111111111111111112";

    #[derive(Clone)]
    struct Rate {
        numerator: u128,
        denominator: u128,
    }

    #[derive(Clone)]
    struct StubConnector {
        source: DexSource,
        rates: HashMap<(String, String), Rate>,
        swap_program: Pubkey,
        price_impact_bps: u32,
        fees_bps: u32,
    }

    impl StubConnector {
        fn new(source: DexSource, price_impact_bps: u32, fees_bps: u32) -> Self {
            Self {
                source,
                rates: HashMap::new(),
                swap_program: Pubkey::new_unique(),
                price_impact_bps,
                fees_bps,
            }
        }

        fn with_rate(
            mut self,
            input: &str,
            output: &str,
            numerator: u128,
            denominator: u128,
        ) -> Self {
            assert!(denominator > 0, "rate denominator cannot be zero");
            self.rates.insert(
                (input.to_string(), output.to_string()),
                Rate {
                    numerator,
                    denominator,
                },
            );
            self
        }

        fn amount_out(&self, input: &str, output: &str, amount_in: u128) -> Result<u128> {
            let rate = self
                .rates
                .get(&(input.to_string(), output.to_string()))
                .ok_or_else(|| anyhow!("rate missing for {} -> {}", input, output))?;
            let scaled = amount_in
                .checked_mul(rate.numerator)
                .ok_or_else(|| anyhow!("amount overflow for rate application"))?;
            Ok(scaled / rate.denominator)
        }
    }

    #[async_trait]
    impl DexConnector for StubConnector {
        fn source(&self) -> DexSource {
            self.source
        }

        async fn quote(&self, req: QuoteRequest) -> Result<QuoteResponse> {
            let amount_out =
                self.amount_out(&req.input_mint, &req.output_mint, req.amount_in_base_units)?;
            Ok(QuoteResponse {
                input_mint: req.input_mint,
                output_mint: req.output_mint,
                amount_in_base_units: req.amount_in_base_units,
                amount_out_base_units: amount_out,
                price_impact_bps: self.price_impact_bps,
                fees_total_bps: self.fees_bps,
                source: self.source,
                route_plan: None,
            })
        }

        async fn swap_plan(&self, req: SwapRequest) -> Result<NativeSwapPlan> {
            let payer = Pubkey::from_str(&req.user_public_key)
                .map_err(|err| anyhow!("invalid payer pubkey: {err}"))?;

            let expected_out = self.amount_out(
                &req.quote_response.input_mint,
                &req.quote_response.output_mint,
                req.quote_response.amount_in_base_units,
            )?;
            ensure!(
                expected_out == req.quote_response.amount_out_base_units,
                "quote response output mismatch"
            );

            let mut instructions = Vec::new();
            instructions.push(ComputeBudgetInstruction::set_compute_unit_limit(200_000));
            let accounts = vec![
                AccountMeta::new(payer, true),
                AccountMeta::new_readonly(self.swap_program, false),
            ];
            instructions.push(Instruction::new_with_bytes(
                self.swap_program,
                &[0],
                accounts,
            ));
            Ok(NativeSwapPlan {
                payer,
                instructions,
            })
        }
    }

    #[derive(Clone)]
    struct StubRpcClient {
        blockhash: String,
    }

    impl Default for StubRpcClient {
        fn default() -> Self {
            let blockhash = hash(b"flash-loan-test-blockhash").to_string();
            Self { blockhash }
        }
    }

    #[async_trait]
    impl RpcClient for StubRpcClient {
        async fn get_latest_blockhash(&self) -> Result<String> {
            Ok(self.blockhash.clone())
        }

        async fn get_account_info(&self, _account: &str) -> Result<serde_json::Value> {
            Ok(json!({}))
        }

        async fn send_transaction(&self, _tx_base64: &str) -> Result<String> {
            Err(anyhow!("send_transaction not implemented in stub"))
        }

        async fn simulate_transaction(&self, _tx_base64: &str) -> Result<SimulationResult> {
            Ok(SimulationResult {
                success: true,
                error: None,
                compute_units_consumed: 750_000,
                logs: vec!["stub simulation ok".to_string()],
            })
        }

        async fn send_transaction_race(&self, _tx_base64: &str) -> Result<String> {
            Err(anyhow!("send_transaction_race not implemented in stub"))
        }

        async fn send_transaction_with_fresh_blockhash(&self, _tx_base64: &str) -> Result<String> {
            Err(anyhow!(
                "send_transaction_with_fresh_blockhash not implemented in stub"
            ))
        }
    }

    #[tokio::test]
    async fn flash_loan_shadow_execution_yields_expected_profit() -> Result<()> {
        let mut cfg = create_test_config();
        cfg.jito.enabled = false;
        cfg.flash_loan.enabled = true;
        cfg.flash_loan.lender = FlashLoanLender::Marginfi;
        cfg.flash_loan.min_pnl_usd = 2.0;
        cfg.flash_loan.max_slippage_bps = 100;
        cfg.flash_loan.max_price_impact_bps = 500;
        cfg.flash_loan.priority_fee_micro_lamports = vec![2_000];
        cfg.flash_loan.compute_units = 1_200_000;
        cfg.flash_loan.whitelist_mints = vec![USDC_MINT.to_string(), SOL_MINT.to_string()];
        cfg.flash_loan.base_mint = USDC_MINT.to_string();
        cfg.flash_loan.min_pnl_base = Some(0.5);
        cfg.flash_loan.marginfi = Some(MarginfiFlashLoanAccounts {
            program_id: Pubkey::new_unique().to_string(),
            marginfi_group: Pubkey::new_unique().to_string(),
            marginfi_account: Pubkey::new_unique().to_string(),
            bank: Some(Pubkey::new_unique().to_string()),
            liquidity_vault: None,
            liquidity_vault_authority: None,
            token_program: Some(spl_token::id().to_string()),
            oracle_price_account: None,
            observation_accounts: vec![],
            tokens: vec![],
        });

        let temp_dir = tempdir()?;
        let keypair = Keypair::new();
        let key_bytes: Vec<u8> = keypair.to_bytes().to_vec();
        let key_path = temp_dir.path().join("flash-loan-test-keypair.json");
        fs::write(&key_path, serde_json::to_string(&key_bytes)?)?;
        cfg.keypair_path = key_path;

        let cfg = Arc::new(cfg);
        let metrics = Arc::new(Metrics::new()?);
        let rpc = Arc::new(StubRpcClient::default());

        let first_connector: Arc<dyn DexConnector> = Arc::new(
            StubConnector::new(DexSource::Raydium, 30, 10).with_rate(USDC_MINT, SOL_MINT, 4, 1),
        );
        let second_connector: Arc<dyn DexConnector> = Arc::new(
            StubConnector::new(DexSource::Orca, 30, 10).with_rate(SOL_MINT, USDC_MINT, 203, 800),
        );
        let connectors = vec![first_connector.clone(), second_connector.clone()];

        let executor = Executor::new(metrics.clone(), cfg.clone(), rpc, connectors, None);

        let borrow_amount = 200_000_000u128; // 200 USDC in base units (6 decimals)
        let final_out = 203_000_000u128; // 203 USDC after round-trip

        let route = RouteCandidate {
            path: vec![
                USDC_MINT.to_string(),
                SOL_MINT.to_string(),
                USDC_MINT.to_string(),
            ],
            amount_in: borrow_amount,
            expected_out: final_out,
            total_price_impact_bps: 60,
            total_fees_bps: 20,
            source_chain: vec![DexSource::Raydium, DexSource::Orca],
            estimated_pnl_usd: 2.8,
            route_type: RouteType::TwoHop {
                intermediate: SOL_MINT.to_string(),
            },
        };

        let summary = executor.execute(&route, ExecutionMode::Shadow).await?;

        assert_eq!(summary.spent_input, Some(borrow_amount));
        assert_eq!(summary.received_output, Some(final_out));
        assert!(summary.signatures.is_empty());

        let expected_profit = (final_out - borrow_amount) as f64 / 1_000_000f64;
        let realized_base =
            (summary.received_output.unwrap() - summary.spent_input.unwrap()) as f64 / 1_000_000f64;
        assert!(
            (realized_base - expected_profit).abs() < 1e-6,
            "expected base profit {:.6} but observed {:.6}",
            expected_profit,
            realized_base
        );

        let realized_usd = summary
            .realized_pnl_usd
            .expect("flash path should record USD profit estimate");
        assert!(
            realized_usd >= cfg.flash_loan.min_pnl_usd,
            "profit {realized_usd} should exceed min pnl {}",
            cfg.flash_loan.min_pnl_usd
        );

        Ok(())
    }

    #[tokio::test]
    async fn shadow_mode_ok() {
        let metrics = Arc::new(Metrics::new().unwrap());
        let cfg = Arc::new(create_test_config());
        let rpc = Arc::new(
            HttpRpcPool::new(
                vec!["http://127.0.0.1:8899".into()],
                std::time::Duration::from_millis(10),
                4,
                100,
                Vec::new(),
            )
            .unwrap(),
        );
        let ex = Executor::new(metrics, cfg, rpc, vec![], None);
        let route = RouteCandidate {
            path: vec!["A".into(), "B".into(), "A".into()],
            amount_in: 0,
            expected_out: 0,
            total_price_impact_bps: 0,
            total_fees_bps: 0,
            source_chain: vec![DexSource::LocalAmm, DexSource::LocalAmm],
            estimated_pnl_usd: 0.0,
            route_type: crate::mev::engine::RouteType::TwoHop {
                intermediate: "B".to_string(),
            },
        };
        // simulate may fail without real RPC; ensure our code path handles error gracefully
        let _ = ex.execute(&route, ExecutionMode::Shadow).await;
    }

    #[tokio::test]
    async fn blocks_on_slippage_violation() {
        let metrics = Arc::new(Metrics::new().unwrap());
        let mut cfg = create_test_config();
        cfg.max_slippage_bps = 50;
        let rpc = Arc::new(
            HttpRpcPool::new(
                vec!["http://127.0.0.1:8899".into()],
                std::time::Duration::from_millis(10),
                4,
                100,
                Vec::new(),
            )
            .unwrap(),
        );
        let ex = Executor::new(metrics, Arc::new(cfg), rpc, vec![], None);
        let route = RouteCandidate {
            path: vec!["A".into(), "B".into(), "A".into()],
            amount_in: 0,
            expected_out: 0,
            total_price_impact_bps: 500,
            total_fees_bps: 0,
            source_chain: vec![DexSource::LocalAmm, DexSource::LocalAmm],
            estimated_pnl_usd: 0.0,
            route_type: crate::mev::engine::RouteType::TwoHop {
                intermediate: "B".to_string(),
            },
        };
        let res = ex.execute(&route, ExecutionMode::Shadow).await;
        assert!(res.is_err());
    }

    #[tokio::test]
    async fn blocks_on_fee_threshold() {
        let metrics = Arc::new(Metrics::new().unwrap());
        let mut cfg = create_test_config();
        cfg.priority_fee_microlamports = 20_000_000; // above threshold
        let rpc = Arc::new(
            HttpRpcPool::new(
                vec!["http://127.0.0.1:8899".into()],
                std::time::Duration::from_millis(10),
                4,
                100,
                Vec::new(),
            )
            .unwrap(),
        );
        let ex = Executor::new(metrics, Arc::new(cfg), rpc, vec![], None);
        let route = RouteCandidate {
            path: vec!["A".into(), "B".into(), "A".into()],
            amount_in: 0,
            expected_out: 0,
            total_price_impact_bps: 0,
            total_fees_bps: 0,
            source_chain: vec![DexSource::LocalAmm, DexSource::LocalAmm],
            estimated_pnl_usd: 0.0,
            route_type: crate::mev::engine::RouteType::TwoHop {
                intermediate: "B".to_string(),
            },
        };
        let res = ex.execute(&route, ExecutionMode::Shadow).await;
        assert!(res.is_err());
    }
}
