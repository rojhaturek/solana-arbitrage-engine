#![forbid(unsafe_code)]

use std::collections::{HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{anyhow, Context, Result};
use tracing::{debug, error, info, warn};

use crate::config::app::{AppConfig, AutoRunConfig};
use crate::dex::metadata::TokenMetadataCache;
use crate::executor::service::Executor;
use crate::metrics::Metrics;
use crate::mev::engine::{ArbitrageEngine, RouteCandidate, RouteConstraints};
use crate::mev::inventory::InventoryView;
use crate::mev::risk_manager::{RiskEvaluator, TokenRequirement, TradeContext};
use crate::oracle::types::AsyncPriceOracle;
use crate::utils::rpc::RpcClient;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use serde::Serialize;
use solana_sdk::commitment_config::CommitmentConfig;
use solana_sdk::pubkey::Pubkey;
use std::str::FromStr;
use tokio::sync::RwLock;
use tokio::task::{JoinError, JoinHandle};
use tokio_util::sync::CancellationToken;

use crate::utils::slot_feed::{spawn_slot_stream, SlotNotification};

const SOL_MINT: &str = "So11111111111111111111111111111111111111112";
const LAMPORTS_PER_SOL: f64 = 1_000_000_000.0;
const MICROLAMPORTS_PER_LAMPORT: f64 = 1_000_000.0;

/// Background arbitrage runner which periodically scans and executes profitable routes.
pub struct ArbitrageRunner<C: RpcClient + 'static> {
    config: AutoRunConfig,
    app_config: Arc<AppConfig>,
    engine: Arc<ArbitrageEngine>,
    executor: Arc<Executor<C>>,
    risk_manager: Arc<dyn RiskEvaluator>,
    token_cache: Arc<TokenMetadataCache>,
    price_oracle: Arc<dyn AsyncPriceOracle>,
    metrics: Arc<Metrics>,
    shutdown: CancellationToken,
    status: Arc<AutoRunnerState>,
    inventory: Option<Arc<dyn InventoryView>>,
    token_pairs: Vec<String>,
    slot_commitment: CommitmentConfig,
    fee_tracker: Mutex<FeeTracker>,
    route_dedup: Mutex<RouteDedupState>,
}

impl<C: RpcClient + 'static> ArbitrageRunner<C> {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        config: AutoRunConfig,
        app_config: Arc<AppConfig>,
        engine: Arc<ArbitrageEngine>,
        executor: Arc<Executor<C>>,
        risk_manager: Arc<dyn RiskEvaluator>,
        token_cache: Arc<TokenMetadataCache>,
        price_oracle: Arc<dyn AsyncPriceOracle>,
        metrics: Arc<Metrics>,
        shutdown: CancellationToken,
        status: Arc<AutoRunnerState>,
    ) -> Self {
        let inventory = executor.inventory_manager();
        let token_pairs = match config.resolved_pairs() {
            Ok(pairs) => pairs,
            Err(err) => {
                warn!(error = %err, "Pair list could not be parsed, will use config token_pairs directly");
                config.token_pairs.clone()
            }
        };
        info!(
            overrides_len = config.token_amount_overrides.len(),
            overrides = ?config.token_amount_overrides,
            "Auto-run token override record loaded"
        );
        let slot_commitment = config.slot_commitment.as_commitment_config();
        Self {
            config,
            app_config,
            engine,
            executor,
            risk_manager,
            token_cache,
            price_oracle,
            metrics,
            shutdown,
            status,
            inventory,
            token_pairs,
            slot_commitment,
            fee_tracker: Mutex::new(FeeTracker::new()),
            route_dedup: Mutex::new(RouteDedupState::default()),
        }
    }

    pub fn spawn(self: Arc<Self>) -> ArbitrageRunnerHandle {
        let shutdown = self.shutdown.clone();
        let join_handle = tokio::spawn(async move {
            if let Err(err) = self.run_loop().await {
                error!(error = %err, "Arbitrage runner terminated unexpectedly");
            }
        });

        ArbitrageRunnerHandle {
            shutdown,
            join_handle,
        }
    }

    async fn run_loop(&self) -> Result<()> {
        if !self.config.enabled {
            info!("Arbitrage runner disabled via config");
            return Ok(());
        }

        let shutdown = self.shutdown.clone();
        let ws_urls = self.app_config.rpc_ws_urls.clone();
        let (route_floor, route_cap) = self.config.max_route_bounds();
        let mut current_max_routes = route_floor;
        let mut recent_opportunities: VecDeque<bool> = VecDeque::with_capacity(3);
        let mut avg_tick_ms = self.config.quote_timeout_ms as f64;

        info!(
            slot_reactive = self.config.slot_reactive,
            poll_ms = self.config.poll_interval_ms,
            max_routes_floor = route_floor,
            max_routes_cap = route_cap,
            quote_timeout_ms = self.config.quote_timeout_ms,
            min_profit = self.config.min_profit_usd,
            "Arbitrage runner started"
        );

        let mut slot_rx = if self.config.slot_reactive {
            Some(spawn_slot_stream(
                ws_urls.clone(),
                self.slot_commitment,
                shutdown.clone(),
            ))
        } else {
            None
        };

        let mut ticker =
            tokio::time::interval(Duration::from_millis(self.config.poll_interval_ms.max(200)));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        loop {
            if let Some(rx) = slot_rx.as_mut() {
                tokio::select! {
                    _ = shutdown.cancelled() => {
                        info!("Arbitrage runner shutdown requested");
                        break;
                    }
                    maybe_slot = rx.recv() => {
                        match maybe_slot {
                            Some(slot_notification) => {
                                self.status.mark_tick_start(Some(slot_notification.slot)).await;
                                let started = Instant::now();
                                match self
                                    .tick_once(Some(&slot_notification), current_max_routes)
                                    .await
                                {
                                    Ok((mut stats, decision)) => {
                                        let duration_ms = started.elapsed().as_secs_f64() * 1_000.0;
                                        stats.tick_duration_ms = duration_ms;
                                        self.on_tick_complete(
                                            &mut recent_opportunities,
                                            &mut avg_tick_ms,
                                            &mut current_max_routes,
                                            route_floor,
                                            route_cap,
                                            &stats,
                                            decision,
                                            duration_ms,
                                        )
                                        .await;
                                    }
                                    Err(err) => {
                                        let duration_ms = started.elapsed().as_secs_f64() * 1_000.0;
                                        warn!(
                                            error = %err,
                                            slot = slot_notification.slot,
                                            "Arbitrage runner slot tick failed"
                                        );
                                        self.metrics
                                            .error_total
                                            .with_label_values(&["auto_runner"])
                                            .inc();
                                        let failure_stats = AutoRunnerTickStats {
                                            had_error: true,
                                            last_error: Some(err.to_string()),
                                            slot: Some(slot_notification.slot),
                                            tick_duration_ms: duration_ms,
                                            ..Default::default()
                                        };
                                        self.on_tick_complete(
                                            &mut recent_opportunities,
                                            &mut avg_tick_ms,
                                            &mut current_max_routes,
                                            route_floor,
                                            route_cap,
                                            &failure_stats,
                                            AutoRunnerDecision::Error,
                                            duration_ms,
                                        )
                                        .await;
                                    }
                                }
                            }
                            None => {
                                warn!("Slot stream has ended, timer fallback will be used");
                                slot_rx = None;
                            }
                        }
                    }
                }
            } else {
                tokio::select! {
                    _ = shutdown.cancelled() => {
                        info!("Arbitrage runner shutdown requested");
                        break;
                    }
                    _ = ticker.tick() => {
                        self.status.mark_tick_start(None).await;
                        let started = Instant::now();
                        match self.tick_once(None, current_max_routes).await {
                            Ok((mut stats, decision)) => {
                                let duration_ms = started.elapsed().as_secs_f64() * 1_000.0;
                                stats.tick_duration_ms = duration_ms;
                                self.on_tick_complete(
                                    &mut recent_opportunities,
                                    &mut avg_tick_ms,
                                    &mut current_max_routes,
                                    route_floor,
                                    route_cap,
                                    &stats,
                                    decision,
                                    duration_ms,
                                )
                                .await;
                            }
                            Err(err) => {
                                let duration_ms = started.elapsed().as_secs_f64() * 1_000.0;
                                warn!(error = %err, "Arbitrage runner timer tick failed");
                                self.metrics
                                    .error_total
                                    .with_label_values(&["auto_runner"])
                                    .inc();
                                let failure_stats = AutoRunnerTickStats {
                                    had_error: true,
                                    last_error: Some(err.to_string()),
                                    tick_duration_ms: duration_ms,
                                    ..Default::default()
                                };
                                self.on_tick_complete(
                                    &mut recent_opportunities,
                                    &mut avg_tick_ms,
                                    &mut current_max_routes,
                                    route_floor,
                                    route_cap,
                                    &failure_stats,
                                    AutoRunnerDecision::Error,
                                    duration_ms,
                                )
                                .await;
                            }
                        }

                        if self.config.slot_reactive && slot_rx.is_none() {
                            slot_rx = Some(spawn_slot_stream(
                                ws_urls.clone(),
                                self.slot_commitment,
                                shutdown.clone(),
                            ));
                        }
                    }
                }
            }
        }

        self.status.mark_shutdown().await;
        info!("Arbitrage runner stopped");
        Ok(())
    }

    async fn tick_once(
        &self,
        slot: Option<&SlotNotification>,
        max_routes: usize,
    ) -> Result<(AutoRunnerTickStats, AutoRunnerDecision)> {
        self.metrics
            .opportunities_detected_total
            .with_label_values(&["tick"])
            .inc();

        let mut stats = AutoRunnerTickStats::default();
        let slot_id = slot.map(|s| s.slot);
        stats.slot = slot_id;
        stats.lender = Some(self.app_config.flash_loan.lender.to_string());
        let min_profit_target = self.dynamic_min_pnl();
        self.reset_route_dedup(slot_id);

        for pair in &self.token_pairs {
            match self
                .process_pair(pair, &mut stats, max_routes, min_profit_target, slot_id)
                .await
            {
                Ok(_) => {}
                Err(err) => {
                    let message = err.to_string();
                    warn!(pair, error = %message, "Auto-run pair processing failed");
                    stats.had_error = true;
                    stats.last_error = Some(message.clone());
                    self.metrics
                        .error_total
                        .with_label_values(&["auto_runner_pair"])
                        .inc();
                }
            }
        }

        let decision = if stats.had_error {
            AutoRunnerDecision::Error
        } else if stats.executed > 0 {
            AutoRunnerDecision::Executed
        } else if stats.failed > 0 {
            AutoRunnerDecision::Failed
        } else if stats.approved > 0 {
            AutoRunnerDecision::Approved
        } else if stats.considered > 0 {
            AutoRunnerDecision::Rejected
        } else {
            AutoRunnerDecision::NoRoutes
        };

        Ok((stats, decision))
    }

    #[allow(clippy::too_many_arguments)]
    async fn on_tick_complete(
        &self,
        recent_opportunities: &mut VecDeque<bool>,
        avg_tick_ms: &mut f64,
        current_max_routes: &mut usize,
        route_floor: usize,
        route_cap: usize,
        stats: &AutoRunnerTickStats,
        decision: AutoRunnerDecision,
        tick_duration_ms: f64,
    ) {
        update_exp_avg(avg_tick_ms, tick_duration_ms);

        let had_opportunity = stats.considered > 0 || stats.approved > 0 || stats.executed > 0;
        recent_opportunities.push_back(had_opportunity);
        if recent_opportunities.len() > 3 {
            recent_opportunities.pop_front();
        }

        let mut target_routes =
            if recent_opportunities.len() == 3 && recent_opportunities.iter().all(|flag| !*flag) {
                route_cap
            } else {
                route_floor
            };

        let latency_threshold = (self.config.quote_timeout_ms as f64).max(75.0) * 2.2;
        if *avg_tick_ms > latency_threshold {
            target_routes = route_floor.max(1);
        }

        if target_routes != *current_max_routes {
            let avg_formatted = format!("{:.1}", *avg_tick_ms);
            debug!(
                target_routes,
                avg_tick_ms = avg_formatted,
                "Auto-run max_routes dynamically updated"
            );
            *current_max_routes = target_routes;
        }

        self.status
            .record_tick(
                stats,
                decision,
                stats.last_error.clone(),
                *current_max_routes,
                tick_duration_ms,
                *avg_tick_ms,
            )
            .await;

        let snapshot = self.status.snapshot().await;
        self.metrics
            .auto_run_profit_total_usd
            .set(snapshot.total_profit_usd);

        if self.config.stop_after_first_trade && stats.executed > 0 {
            info!(
                executed = stats.executed,
                "Auto-run stop_after_first_trade triggered, runner terminates"
            );
            self.shutdown.cancel();
        }
    }

    async fn process_pair(
        &self,
        pair: &str,
        stats: &mut AutoRunnerTickStats,
        max_routes: usize,
        min_profit_target: f64,
        slot_id: Option<u64>,
    ) -> Result<()> {
        let (input_mint, output_mint) = self.parse_pair(pair)?;
        let amount_in = self
            .determine_amount_in(&input_mint)
            .await
            .context("amount_in could not be calculated")?;
        if amount_in == 0 {
            debug!(pair, "Auto-run: inventory not enough, skipping route");
            return Ok(());
        }

        let constraints = RouteConstraints {
            max_slippage_bps: self.app_config.max_slippage_bps,
            max_price_impact_bps: self.config.max_price_impact_bps,
            min_pnl_usd: min_profit_target,
            max_accounts: Some(24),
            only_direct_routes: Some(false),
        };

        let max_exec = self.config.max_concurrent_trades.max(1);
        let mut route_candidates = self
            .engine
            .find_best_routes(&input_mint, &output_mint, amount_in, constraints.clone())
            .await?;
        let direct_count = route_candidates.len();

        let mut loop_count = 0usize;
        if input_mint != output_mint {
            let mut loop_candidates = self
                .engine
                .find_best_routes(&input_mint, &input_mint, amount_in, constraints.clone())
                .await?;
            loop_candidates.retain(|candidate| {
                candidate.path.len() >= 3
                    && candidate
                        .path
                        .first()
                        .map(|mint| mint == &input_mint)
                        .unwrap_or(false)
                    && candidate
                        .path
                        .last()
                        .map(|mint| mint == &input_mint)
                        .unwrap_or(false)
            });
            loop_count = loop_candidates.len();
            route_candidates.extend(loop_candidates);
        }

        if route_candidates.is_empty() {
            debug!(pair, "Auto-run: no routes returned");
            return Ok(());
        }

        route_candidates.sort_by(|a, b| {
            b.estimated_pnl_usd
                .partial_cmp(&a.estimated_pnl_usd)
                .unwrap_or(std::cmp::Ordering::Equal)
        });

        if input_mint != output_mint {
            route_candidates.retain(|candidate| {
                candidate
                    .path
                    .first()
                    .zip(candidate.path.last())
                    .map(|(first, last)| first == last && first == &input_mint)
                    .unwrap_or(false)
            });
            if route_candidates.is_empty() {
                debug!(
                    pair,
                    "Auto-run: only round-trip routes targeted, no suitable candidates found"
                );
                return Ok(());
            }
        }
        route_candidates.truncate(max_routes);

        debug!(
            pair,
            direct_candidates = direct_count,
            loop_candidates = loop_count,
            selected = route_candidates.len(),
            "Auto-run: candidate routes are evaluated"
        );

        for (idx, route) in route_candidates.into_iter().enumerate() {
            if idx >= max_exec {
                break;
            }
            if !self.register_route(slot_id, &route) {
                debug!(pair, "Auto-run: duplicate route within the same slot is skipped");
                self.metrics
                    .route_pruned_total
                    .with_label_values(&["dup"])
                    .inc();
                stats.skipped += 1;
                continue;
            }

            stats.considered += 1;
            self.metrics.auto_run_attempts_total.inc();
            let normalized_in = self
                .token_cache
                .normalize_amount(&input_mint, route.amount_in)
                .await
                .context("normalize_amount failed")?;
            let price_in = self
                .price_oracle
                .get_usd_price_with_fallback(&input_mint)
                .await
                .context("Reference price could not be obtained")?;
            let amount_usd = (normalized_in * price_in).max(0.0);

            let fee_projection_info = match self.estimate_fee_breakdown(&route, amount_usd).await {
                Ok(projection) => {
                    let projected_net = route.estimated_pnl_usd - projection.total_usd;
                    if projected_net < min_profit_target {
                        debug!(
                            pair,
                            net_pnl = projected_net,
                            threshold = min_profit_target,
                            "Auto-run: route below net profit threshold skipped"
                        );
                        self.metrics
                            .route_pruned_total
                            .with_label_values(&["fee_floor"])
                            .inc();
                        self.metrics.route_reject_pnl_total.inc();
                        stats.skipped += 1;
                        continue;
                    }
                    self.metrics.best_route_pnl_usd.set(projected_net);
                    Some((projection, projected_net))
                }
                Err(err) => {
                    warn!(pair, error = %err, "Fee estimate could not be made, route is skipped");
                    self.metrics.route_err_total.inc();
                    self.metrics
                        .route_pruned_total
                        .with_label_values(&["fee_estimation"])
                        .inc();
                    stats.skipped += 1;
                    continue;
                }
            };

            let (fee_projection, projected_net) =
                fee_projection_info.expect("fee projection unavailable");

            let risk_ctx = self
                .build_risk_context(&route, amount_usd, &input_mint, projected_net)
                .await?;
            let assessment = self.risk_manager.assess_risk(risk_ctx).await?;

            if !assessment.approved {
                debug!(
                    pair,
                    pnl = route.estimated_pnl_usd,
                    price_impact_bps = route.total_price_impact_bps,
                    amount_in = route.amount_in,
                    "Auto-run: risk manager rejected route"
                );
                self.metrics
                    .arbitrage_attempts_total
                    .with_label_values(&["rejected"])
                    .inc();
                stats.rejected += 1;
                continue;
            }

            self.metrics
                .arbitrage_attempts_total
                .with_label_values(&["accepted"])
                .inc();
            stats.approved += 1;
            self.metrics.auto_run_approved_total.inc();

            let mode = self.app_config.exec_mode.clone();
            let sources_str = route
                .source_chain
                .iter()
                .map(|dex| format!("{:?}", dex))
                .collect::<Vec<_>>()
                .join("->");

            match self.executor.execute(&route, mode).await {
                Ok(outcome) => {
                    let realized = outcome.realized_pnl_usd.unwrap_or(route.estimated_pnl_usd);
                    let spent_input = outcome.spent_input.unwrap_or(route.amount_in);
                    let realized_output = outcome.received_output.unwrap_or(route.expected_out);
                    let execution_diff_bps =
                        if route.expected_out > 0 && outcome.received_output.is_some() {
                            ((realized_output as f64 - route.expected_out as f64)
                                / route.expected_out as f64)
                                * 10_000.0
                        } else {
                            0.0
                        };

                    stats.executed += 1;
                    stats.profit_total += realized;
                    self.metrics.auto_run_executed_total.inc();
                    self.metrics
                        .slippage_bps
                        .observe(route.total_price_impact_bps as f64);
                    self.metrics
                        .effective_spread_bps_observed
                        .observe(execution_diff_bps.abs());

                    self.risk_manager
                        .record_successful_trade(amount_usd, realized)
                        .await?;

                    self.record_fee_observation(&fee_projection, route.total_price_impact_bps);

                    let route_descriptor = format!("{} via {}", route.path.join("->"), sources_str);
                    if stats.best_route.is_none()
                        || route.estimated_pnl_usd > stats.expected_pnl_usd
                    {
                        stats.best_route = Some(route_descriptor);
                        stats.expected_pnl_usd = route.estimated_pnl_usd;
                        stats.last_tx_signature = outcome.signatures.first().cloned();
                    }

                    info!(
                        event = "auto_run_execution",
                        pair,
                        route_type = %format!("{:?}", route.route_type),
                        sources = %sources_str,
                        amount_usd,
                        amount_in_lamports = route.amount_in,
                        spent_input_lamports = spent_input,
                        expected_out_lamports = route.expected_out,
                        realized_out_lamports = realized_output,
                        execution_diff_bps,
                        price_impact_bps = route.total_price_impact_bps,
                        estimated_pnl_usd = route.estimated_pnl_usd,
                        realized_pnl_usd = realized,
                        net_pnl_usd = projected_net,
                        signatures = %outcome.signatures.join(","),
                        "Auto-run: trade executed successfully"
                    );
                }
                Err(err) => {
                    let err_str = err.to_string();
                    warn!(
                        event = "auto_run_execution_failed",
                        pair,
                        sources = %sources_str,
                        price_impact_bps = route.total_price_impact_bps,
                        estimated_pnl_usd = route.estimated_pnl_usd,
                        error = %err_str,
                    );
                    self.metrics.auto_run_failures_total.inc();
                    stats.failed += 1;
                    stats.had_error = true;
                    stats.last_error = Some(err_str.clone());
                    self.risk_manager
                        .record_failed_trade(amount_usd, &err_str)
                        .await?;
                }
            }
        }

        Ok(())
    }
    fn parse_pair(&self, pair: &str) -> Result<(String, String)> {
        let parts: Vec<&str> = pair.split('-').collect();
        if parts.len() != 2 {
            return Err(anyhow!("Invalid token pair format: {}", pair));
        }
        Ok((parts[0].to_string(), parts[1].to_string()))
    }

    async fn determine_amount_in(&self, mint: &str) -> Result<u128> {
        // 🚀 FLASH LOAN MODE: Use the configured token amount
        if self.app_config.flash_loan.enabled {
            if let Some(flash_amount_tokens) = self.app_config.flash_borrow_amount_for(mint) {
                if flash_amount_tokens > f64::EPSILON {
                    let amount = self
                        .token_cache
                        .from_normalized(mint, flash_amount_tokens)
                        .await
                        .context("Flash loan amount could not be calculated")?;

                    debug!(
                        mint,
                        flash_loan_tokens = flash_amount_tokens,
                        amount,
                        "🚀 FLASH LOAN MODE: Scanning with configured borrow amount"
                    );

                    return Ok(amount);
                }
            }
        }

        // Normal mode: Override veya max_notional kullan
        let mut amount =
            if let Some(&override_tokens) = self.config.token_amount_overrides.get(mint) {
                debug!(
                    mint = mint,
                    override_tokens, "Auto-run token override is applied"
                );
                self.token_cache
                    .from_normalized(mint, override_tokens)
                    .await
                    .context("Token override amount could not be calculated")?
            } else {
                debug!(mint = mint, "Auto-run token override not found");
                let price = self
                    .price_oracle
                    .get_usd_price_with_fallback(mint)
                    .await
                    .context("Reference price could not be obtained")?;
                let desired_usd = self.app_config.max_notional_usd as f64;
                if price <= f64::EPSILON {
                    return Err(anyhow!("The price for {} is zero", mint));
                }
                let desired_tokens = (desired_usd / price).max(0.0);
                self.token_cache
                    .from_normalized(mint, desired_tokens)
                    .await
                    .context("Token amount could not be calculated")?
            };
        debug!(mint = mint, amount, "Auto-run input amount calculated");

        // Inventory check for normal mode (skipped when flash loaning!)
        if let Some(inventory) = &self.inventory {
            let mint_pubkey = Pubkey::from_str(mint).context("Inventory mint parse edilemedi")?;
            let available = inventory.available_balance(&mint_pubkey).await?;
            if available == 0 {
                return Ok(0);
            }
            let capped = amount.min(available);
            if capped < amount {
                debug!(
                    mint,
                    desired = amount,
                    available,
                    selected = capped,
                    "Entry amount reduced due to auto-run inventory limit"
                );
            }
            amount = capped;
        }
        Ok(amount)
    }

    fn dynamic_min_pnl(&self) -> f64 {
        // For flash loans rely solely on the configured threshold
        // Fee tracker usually yields a very high threshold for arbitrage
        self.config.min_profit_usd.max(self.app_config.min_pnl_usd)
    }

    async fn estimate_fee_breakdown(
        &self,
        route: &RouteCandidate,
        amount_in_usd: f64,
    ) -> Result<FeeBreakdown> {
        let dex_fee_usd = amount_in_usd * (route.total_fees_bps as f64 / 10_000.0);
        let sol_price = self
            .price_oracle
            .get_usd_price_with_fallback(SOL_MINT)
            .await?;

        let priority_lamports =
            self.app_config.priority_fee_microlamports as f64 / MICROLAMPORTS_PER_LAMPORT;
        let priority_fee_usd = Self::lamports_to_usd(priority_lamports, sol_price);

        let jito_tip_usd = if self.app_config.jito.enabled {
            let tip_lamports = self.app_config.jito.tip_lamports as f64;
            Self::lamports_to_usd(tip_lamports, sol_price)
        } else {
            0.0
        };

        let ata_fee_usd = 0.0; // TODO: detect ATA creation costs when inventory manager exposes data

        let total_usd = dex_fee_usd + priority_fee_usd + jito_tip_usd + ata_fee_usd;
        Ok(FeeBreakdown {
            total_usd,
            dex_fee_usd,
            priority_fee_usd,
            jito_tip_usd,
            ata_fee_usd,
            sol_price_usd: sol_price,
        })
    }

    fn record_fee_observation(&self, breakdown: &FeeBreakdown, price_impact_bps: u32) {
        let mut tracker = self.fee_tracker.lock().unwrap();
        tracker.record(
            breakdown.total_usd,
            price_impact_bps,
            breakdown.sol_price_usd,
        );
        self.metrics
            .fee_components_usd
            .with_label_values(&["total"])
            .set(breakdown.total_usd);
        self.metrics
            .fee_components_usd
            .with_label_values(&["dex"])
            .set(breakdown.dex_fee_usd);
        self.metrics
            .fee_components_usd
            .with_label_values(&["priority"])
            .set(breakdown.priority_fee_usd);
        self.metrics
            .fee_components_usd
            .with_label_values(&["jito_tip"])
            .set(breakdown.jito_tip_usd);
        self.metrics
            .fee_components_usd
            .with_label_values(&["ata"])
            .set(breakdown.ata_fee_usd);
    }

    fn lamports_to_usd(lamports: f64, sol_price: f64) -> f64 {
        (lamports / LAMPORTS_PER_SOL) * sol_price
    }

    fn register_route(&self, slot_id: Option<u64>, route: &RouteCandidate) -> bool {
        let key = format!(
            "{}::{}",
            route.path.join("->"),
            route
                .source_chain
                .iter()
                .map(|dex| format!("{:?}", dex))
                .collect::<Vec<_>>()
                .join("->")
        );
        let mut state = self.route_dedup.lock().unwrap();
        if state.slot != slot_id {
            state.slot = slot_id;
            state.keys.clear();
        }
        state.keys.insert(key)
    }

    fn reset_route_dedup(&self, slot_id: Option<u64>) {
        let mut state = self.route_dedup.lock().unwrap();
        state.slot = slot_id;
        state.keys.clear();
    }

    async fn build_risk_context(
        &self,
        route: &RouteCandidate,
        amount_usd: f64,
        input_mint: &str,
        expected_profit_usd: f64,
    ) -> Result<TradeContext> {
        let mint_pubkey = Pubkey::from_str(input_mint).context("Input mint pubkey parse error")?;
        let metadata = self.token_cache.get_metadata(input_mint).await?;
        let requirement = TokenRequirement::with_lamports(
            mint_pubkey,
            route.amount_in,
            metadata.decimals,
            Some("input liquidity".to_string()),
        );

        let profit_base_units = route.expected_out.saturating_sub(route.amount_in);
        let decimals = metadata.decimals as i32;
        let scale = 10f64.powi(decimals);
        let expected_profit_base = if scale > f64::EPSILON {
            profit_base_units as f64 / scale
        } else {
            0.0
        };

        Ok(TradeContext {
            amount_usd,
            expected_profit_usd,
            estimated_slippage_bps: route.total_price_impact_bps,
            slippage_tolerance_bps: self.app_config.max_slippage_bps,
            expected_profit_base,
            price_impact_bps: route.total_price_impact_bps,
            token_requirements: vec![requirement],
            price_validations: Vec::new(),
        })
    }
}

pub struct ArbitrageRunnerHandle {
    shutdown: CancellationToken,
    join_handle: JoinHandle<()>,
}

fn update_exp_avg(current: &mut f64, sample: f64) {
    const ALPHA: f64 = 0.2;
    if !sample.is_finite() {
        return;
    }
    if !current.is_finite() || *current <= f64::EPSILON {
        *current = sample;
    } else {
        *current = (*current * (1.0 - ALPHA)) + (sample * ALPHA);
    }
}

impl ArbitrageRunnerHandle {
    pub fn cancel(&self) {
        self.shutdown.cancel();
    }

    pub fn shutdown_token(&self) -> CancellationToken {
        self.shutdown.clone()
    }

    pub async fn wait(self) -> Result<(), JoinError> {
        self.join_handle.await
    }
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum AutoRunnerDecision {
    #[default]
    Idle,
    NoRoutes,
    Rejected,
    Approved,
    Executed,
    Failed,
    Error,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct AutoRunnerTickStats {
    considered: usize,
    skipped: usize,
    rejected: usize,
    approved: usize,
    executed: usize,
    failed: usize,
    profit_total: f64,
    had_error: bool,
    last_error: Option<String>,
    slot: Option<u64>,
    tick_duration_ms: f64,
    lender: Option<String>,
    best_route: Option<String>,
    expected_pnl_usd: f64,
    last_tx_signature: Option<String>,
}

#[derive(Default)]
struct FeeTracker {
    avg_fee_usd: f64,
    avg_price_impact_bps: f64,
    sol_returns: VecDeque<f64>,
    last_sol_price: Option<f64>,
}

impl FeeTracker {
    fn new() -> Self {
        Self {
            avg_fee_usd: 0.0,
            avg_price_impact_bps: 0.0,
            sol_returns: VecDeque::with_capacity(10),
            last_sol_price: None,
        }
    }

    fn record(&mut self, fee_usd: f64, price_impact_bps: u32, sol_price: f64) {
        update_exp_avg(&mut self.avg_fee_usd, fee_usd.max(0.0));
        update_exp_avg(&mut self.avg_price_impact_bps, price_impact_bps as f64);
        if let Some(previous) = self.last_sol_price {
            if previous > f64::EPSILON {
                let ret = (sol_price / previous) - 1.0;
                if ret.is_finite() {
                    self.sol_returns.push_back(ret);
                    if self.sol_returns.len() > 10 {
                        self.sol_returns.pop_front();
                    }
                }
            }
        }
        self.last_sol_price = Some(sol_price);
    }

    #[allow(dead_code)]
    fn avg_fee_usd(&self) -> f64 {
        self.avg_fee_usd.max(0.0)
    }

    #[allow(dead_code)]
    fn risk_buffer(&self) -> f64 {
        let volatility = if self.sol_returns.len() >= 2 {
            let mean =
                self.sol_returns.iter().copied().sum::<f64>() / self.sol_returns.len() as f64;
            let variance = self
                .sol_returns
                .iter()
                .map(|r| (r - mean).powi(2))
                .sum::<f64>()
                / self.sol_returns.len() as f64;
            variance.sqrt()
        } else {
            0.0
        };

        let impact_component = (self.avg_price_impact_bps.max(0.0) / 100.0).clamp(0.05, 0.25);
        let volatility_component = (volatility.abs() * 100.0).clamp(0.05, 0.25);
        (impact_component + volatility_component).clamp(0.1, 0.5)
    }
}

#[allow(dead_code)]
struct FeeBreakdown {
    total_usd: f64,
    dex_fee_usd: f64,
    priority_fee_usd: f64,
    jito_tip_usd: f64,
    ata_fee_usd: f64,
    sol_price_usd: f64,
}

#[derive(Default)]
struct RouteDedupState {
    slot: Option<u64>,
    keys: HashSet<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct AutoRunnerSnapshot {
    pub enabled: bool,
    pub poll_interval_ms: u64,
    pub slot_reactive: bool,
    pub running: bool,
    pub last_tick_started_at: Option<DateTime<Utc>>,
    pub last_tick_completed_at: Option<DateTime<Utc>>,
    pub next_tick_at: Option<DateTime<Utc>>,
    pub last_slot: Option<u64>,
    pub last_decision: AutoRunnerDecision,
    pub routes_considered_last_tick: usize,
    pub routes_skipped_last_tick: usize,
    pub routes_rejected_last_tick: usize,
    pub routes_approved_last_tick: usize,
    pub routes_executed_last_tick: usize,
    pub routes_failed_last_tick: usize,
    pub profit_last_tick_usd: f64,
    pub total_profit_usd: f64,
    pub last_error: Option<String>,
    pub active_max_routes: usize,
    pub last_tick_duration_ms: f64,
    pub avg_tick_duration_ms: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lender: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub best_route: Option<String>,
    pub expected_pnl_usd: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_tx_sig: Option<String>,
}

impl Default for AutoRunnerSnapshot {
    fn default() -> Self {
        Self {
            enabled: false,
            poll_interval_ms: 0,
            slot_reactive: false,
            running: false,
            last_tick_started_at: None,
            last_tick_completed_at: None,
            next_tick_at: None,
            last_slot: None,
            last_decision: AutoRunnerDecision::Idle,
            routes_considered_last_tick: 0,
            routes_skipped_last_tick: 0,
            routes_rejected_last_tick: 0,
            routes_approved_last_tick: 0,
            routes_executed_last_tick: 0,
            routes_failed_last_tick: 0,
            profit_last_tick_usd: 0.0,
            total_profit_usd: 0.0,
            last_error: None,
            active_max_routes: 0,
            last_tick_duration_ms: 0.0,
            avg_tick_duration_ms: 0.0,
            lender: None,
            best_route: None,
            expected_pnl_usd: 0.0,
            last_tx_sig: None,
        }
    }
}

#[derive(Debug)]
pub struct AutoRunnerState {
    inner: RwLock<AutoRunnerSnapshot>,
}

impl AutoRunnerState {
    pub fn new(config: &AutoRunConfig, lender: Option<String>) -> Self {
        let snapshot = AutoRunnerSnapshot {
            enabled: config.enabled,
            poll_interval_ms: config.poll_interval_ms,
            slot_reactive: config.slot_reactive,
            active_max_routes: config.max_routes,
            lender,
            avg_tick_duration_ms: config.quote_timeout_ms as f64,
            ..Default::default()
        };
        Self {
            inner: RwLock::new(snapshot),
        }
    }

    pub(crate) async fn mark_tick_start(&self, slot: Option<u64>) {
        let mut guard = self.inner.write().await;
        let now = Utc::now();
        guard.running = true;
        guard.last_tick_started_at = Some(now);
        guard.next_tick_at =
            Some(now + ChronoDuration::milliseconds(guard.poll_interval_ms as i64));
        guard.last_slot = slot;
    }

    pub(crate) async fn record_tick(
        &self,
        stats: &AutoRunnerTickStats,
        decision: AutoRunnerDecision,
        error: Option<String>,
        active_max_routes: usize,
        tick_duration_ms: f64,
        avg_tick_ms: f64,
    ) {
        let mut guard = self.inner.write().await;
        guard.running = false;
        guard.last_tick_completed_at = Some(Utc::now());
        guard.last_decision = decision;
        guard.routes_considered_last_tick = stats.considered;
        guard.routes_skipped_last_tick = stats.skipped;
        guard.routes_rejected_last_tick = stats.rejected;
        guard.routes_approved_last_tick = stats.approved;
        guard.routes_executed_last_tick = stats.executed;
        guard.routes_failed_last_tick = stats.failed;
        guard.profit_last_tick_usd = stats.profit_total;
        guard.total_profit_usd += stats.profit_total;
        guard.last_error = error;
        guard.last_slot = stats.slot;
        guard.active_max_routes = active_max_routes;
        guard.last_tick_duration_ms = tick_duration_ms;
        guard.avg_tick_duration_ms = avg_tick_ms;
        guard.lender = stats.lender.clone();
        guard.best_route = stats.best_route.clone();
        guard.expected_pnl_usd = stats.expected_pnl_usd;
        guard.last_tx_sig = stats.last_tx_signature.clone();
        if let Some(started) = guard.last_tick_started_at {
            guard.next_tick_at =
                Some(started + ChronoDuration::milliseconds(guard.poll_interval_ms as i64));
        }
    }

    pub(crate) async fn mark_shutdown(&self) {
        let mut guard = self.inner.write().await;
        guard.running = false;
        guard.next_tick_at = None;
    }

    pub async fn snapshot(&self) -> AutoRunnerSnapshot {
        self.inner.read().await.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::app::{
        ExecutionMode, JitoConfig, JupConfig, Network, OrcaConfig, RaydiumConfig,
    };
    use crate::dex::metadata::TokenMetadataCache;
    use crate::dex::traits::{DexConnector, QuoteRequest, QuoteResponse, SwapRequest};
    use crate::dex::types::{DexSource, NativeSwapPlan};
    use crate::executor::service::Executor;
    use crate::metrics::Metrics;
    use crate::mev::engine::ArbitrageEngine;
    use crate::mev::inventory::{InventorySnapshot, InventoryView};
    use crate::mev::risk_manager::{RiskAssessment, RiskEvaluator};
    use crate::oracle::types::{AsyncPriceOracle, PriceOracle};
    use crate::utils::rpc::{RpcClient, SimulationResult};
    use async_trait::async_trait;
    use solana_sdk::hash::Hash;
    use solana_sdk::pubkey::Pubkey;
    use solana_sdk::system_instruction;
    use std::collections::{HashMap, VecDeque};
    use std::path::PathBuf;

    #[tokio::test]
    async fn auto_runner_state_tracks_tick_lifecycle() {
        let cfg = AutoRunConfig {
            enabled: true,
            poll_interval_ms: 5_000,
            ..Default::default()
        };
        let state = AutoRunnerState::new(&cfg, None);

        state.mark_tick_start(Some(100)).await;
        let stats = AutoRunnerTickStats {
            considered: 3,
            approved: 2,
            executed: 1,
            failed: 1,
            profit_total: 2.5,
            slot: Some(100),
            tick_duration_ms: 120.0,
            ..Default::default()
        };

        state
            .record_tick(&stats, AutoRunnerDecision::Executed, None, 4, 120.0, 110.0)
            .await;
        let snapshot = state.snapshot().await;

        assert!(snapshot.last_tick_started_at.is_some());
        assert!(snapshot.last_tick_completed_at.is_some());
        assert_eq!(snapshot.routes_considered_last_tick, 3);
        assert_eq!(snapshot.routes_approved_last_tick, 2);
        assert_eq!(snapshot.routes_executed_last_tick, 1);
        assert_eq!(snapshot.routes_failed_last_tick, 1);
        assert!(snapshot.total_profit_usd >= 2.5 - f64::EPSILON);
        assert_eq!(snapshot.last_decision, AutoRunnerDecision::Executed);
        assert_eq!(snapshot.last_slot, Some(100));
        assert_eq!(snapshot.active_max_routes, 4);
        assert!(snapshot.last_tick_duration_ms > 0.0);

        state.mark_shutdown().await;
        let after_shutdown = state.snapshot().await;
        assert!(!after_shutdown.running);
        assert!(after_shutdown.next_tick_at.is_none());
    }

    #[tokio::test]
    async fn tick_once_executes_profitable_route() -> Result<()> {
        let decimals = Arc::new(HashMap::from([
            (
                "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v".to_string(),
                6u8,
            ),
            (
                "So11111111111111111111111111111111111111112".to_string(),
                9u8,
            ),
        ]));

        let rpc = Arc::new(TestRpcClient::new(decimals.clone()));
        let token_cache = Arc::new(TokenMetadataCache::new(rpc.clone()));
        let metrics = Arc::new(Metrics::new()?);

        let connector = Arc::new(TestConnector::new(DexSource::Raydium, decimals.clone()));
        let connectors: Vec<Arc<dyn DexConnector>> = vec![connector.clone()];
        let engine = Arc::new(ArbitrageEngine::new(
            connectors.clone(),
            metrics.clone(),
            token_cache.clone(),
            Arc::new(StubPriceOracle),
        ));
        engine.configure_routes(
            &[
                format!(
                    "{}-{}",
                    "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",
                    "So11111111111111111111111111111111111111112"
                ),
                format!(
                    "{}-{}",
                    "So11111111111111111111111111111111111111112",
                    "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
                ),
            ],
            3,
            150,
        )?;

        let config = Arc::new(test_config());
        let engine_for_runner = engine.clone();
        let executor = Arc::new(Executor::new(
            metrics.clone(),
            config.clone(),
            rpc.clone(),
            connectors,
            None,
        ));

        let auto_cfg = AutoRunConfig {
            enabled: true,
            max_routes: 1,
            max_routes_ceiling: 1,
            min_profit_usd: 0.1,
            max_price_impact_bps: 1_000,
            max_concurrent_trades: 1,
            token_pairs: vec![format!(
                "{}-{}",
                "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",
                "So11111111111111111111111111111111111111112"
            )],
            ..AutoRunConfig::default()
        };

        let risk_manager = Arc::new(MockRiskManager::default());
        let risk_trait: Arc<dyn RiskEvaluator> = risk_manager.clone();
        let status = Arc::new(AutoRunnerState::new(
            &auto_cfg,
            Some(config.flash_loan.lender.to_string()),
        ));
        let mut runner = ArbitrageRunner::new(
            auto_cfg,
            config.clone(),
            engine_for_runner,
            executor,
            risk_trait,
            token_cache,
            Arc::new(StubAsyncPriceOracle),
            metrics.clone(),
            CancellationToken::new(),
            status.clone(),
        );

        runner.inventory = Some(Arc::new(MockInventory::with_balance(
            "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",
            200_000_000,
        )));

        let (stats, decision) = runner.tick_once(None, runner.config.max_routes).await?;

        let mut recent = VecDeque::new();
        let mut avg_tick_ms = runner.config.quote_timeout_ms as f64;
        let mut current_max_routes = runner.config.max_routes;
        let (route_floor, route_cap) = runner.config.max_route_bounds();

        runner
            .on_tick_complete(
                &mut recent,
                &mut avg_tick_ms,
                &mut current_max_routes,
                route_floor,
                route_cap,
                &stats,
                decision,
                50.0,
            )
            .await;

        let snapshot = status.snapshot().await;
        assert_eq!(snapshot.last_decision, AutoRunnerDecision::Executed);
        assert_eq!(snapshot.routes_executed_last_tick, 1);
        assert_eq!(risk_manager.success_calls(), 1);
        let attempts = metrics.auto_run_attempts_total.get();
        let executed = metrics.auto_run_executed_total.get();
        assert_eq!(attempts, 1);
        assert_eq!(executed, 1);

        Ok(())
    }

    #[tokio::test]
    async fn amount_in_respects_inventory_cap() -> Result<()> {
        let decimals = Arc::new(HashMap::from([
            (
                "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v".to_string(),
                6u8,
            ),
            (
                "So11111111111111111111111111111111111111112".to_string(),
                9u8,
            ),
        ]));

        let rpc = Arc::new(TestRpcClient::new(decimals.clone()));
        let token_cache = Arc::new(TokenMetadataCache::new(rpc.clone()));
        let metrics = Arc::new(Metrics::new()?);

        let connector = Arc::new(TestConnector::new(DexSource::Raydium, decimals.clone()));
        let connectors: Vec<Arc<dyn DexConnector>> = vec![connector.clone()];
        let engine = Arc::new(ArbitrageEngine::new(
            connectors.clone(),
            metrics.clone(),
            token_cache.clone(),
            Arc::new(StubPriceOracle),
        ));
        engine.configure_routes(
            &[
                format!(
                    "{}-{}",
                    "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",
                    "So11111111111111111111111111111111111111112"
                ),
                format!(
                    "{}-{}",
                    "So11111111111111111111111111111111111111112",
                    "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
                ),
            ],
            3,
            150,
        )?;

        let config = Arc::new(test_config());
        let executor = Arc::new(Executor::new(
            metrics.clone(),
            config.clone(),
            rpc.clone(),
            connectors,
            None,
        ));

        let auto_cfg = AutoRunConfig {
            enabled: true,
            max_routes: 1,
            max_routes_ceiling: 1,
            min_profit_usd: 0.1,
            max_price_impact_bps: 1_000,
            max_concurrent_trades: 1,
            token_pairs: vec![format!(
                "{}-{}",
                "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",
                "So11111111111111111111111111111111111111112"
            )],
            ..AutoRunConfig::default()
        };

        let risk_manager = Arc::new(MockRiskManager::default());
        let risk_trait: Arc<dyn RiskEvaluator> = risk_manager.clone();
        let status = Arc::new(AutoRunnerState::new(
            &auto_cfg,
            Some(config.flash_loan.lender.to_string()),
        ));
        let mut runner = ArbitrageRunner::new(
            auto_cfg,
            config.clone(),
            engine,
            executor,
            risk_trait,
            token_cache,
            Arc::new(StubAsyncPriceOracle),
            metrics,
            CancellationToken::new(),
            status,
        );

        let mint = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v";
        let available = 10_000_000u128; // 10 USDC in base units
        runner.inventory = Some(Arc::new(MockInventory::with_balance(mint, available)));

        let amount_in = runner.determine_amount_in(mint).await?;
        assert_eq!(amount_in, available);
        Ok(())
    }

    fn test_config() -> AppConfig {
        AppConfig {
            network: Network::Mainnet,
            keypair_path: PathBuf::from("keypair.json"),
            exec_mode: ExecutionMode::Shadow,
            admin_token: "test".to_string(),
            rpc_http_urls: vec!["http://127.0.0.1:8899".to_string()],
            rpc_ws_urls: vec!["ws://127.0.0.1:8900".to_string()],
            rpc_timeout_ms: 5_000,
            rpc_max_concurrency: 4,
            rpc_rps: 10,
            priority_fee_microlamports: 1_000,
            max_slippage_bps: 500,
            min_pnl_usd: 0.0,
            daily_stop_loss_usd: 1_000,
            max_notional_usd: 50,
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

    #[derive(Default)]
    struct MockRiskManager {
        success_calls: std::sync::atomic::AtomicUsize,
        assess_calls: std::sync::atomic::AtomicUsize,
    }

    impl MockRiskManager {
        fn success_calls(&self) -> usize {
            self.success_calls.load(std::sync::atomic::Ordering::SeqCst)
        }
    }

    #[derive(Default, Clone)]
    struct MockInventory {
        balances: Arc<HashMap<Pubkey, u128>>,
    }

    impl MockInventory {
        fn with_balance(mint: &str, amount: u128) -> Self {
            let mut map = HashMap::new();
            map.insert(Pubkey::from_str(mint).unwrap(), amount);
            Self {
                balances: Arc::new(map),
            }
        }
    }

    #[async_trait]
    impl InventoryView for MockInventory {
        async fn available_balance(&self, mint: &Pubkey) -> Result<u128> {
            Ok(self.balances.get(mint).copied().unwrap_or(0))
        }

        async fn prepare_route(&self, _route: &RouteCandidate) -> Result<()> {
            Ok(())
        }

        async fn snapshot(&self) -> InventorySnapshot {
            InventorySnapshot {
                balances: (*self.balances).clone(),
            }
        }

        fn owner(&self) -> Pubkey {
            Pubkey::default()
        }
    }

    #[async_trait]
    impl RiskEvaluator for MockRiskManager {
        async fn assess_risk(&self, _ctx: TradeContext) -> Result<RiskAssessment> {
            self.assess_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(RiskAssessment {
                approved: true,
                risk_score: 0.0,
                risk_factors: Vec::new(),
                recommendations: Vec::new(),
                wallet_snapshot: None,
                realized_pnl_today: 0.0,
                unrealized_pnl_today: 0.0,
                consecutive_errors: 0,
                price_validations: Vec::new(),
            })
        }

        async fn record_successful_trade(
            &self,
            _trade_amount_usd: f64,
            _pnl_usd: f64,
        ) -> Result<()> {
            self.success_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        }

        async fn record_failed_trade(
            &self,
            _trade_amount_usd: f64,
            _error_type: &str,
        ) -> Result<()> {
            Ok(())
        }
    }

    #[derive(Clone)]
    struct TestRpcClient {
        blockhash: String,
        decimals: Arc<HashMap<String, u8>>,
    }

    impl TestRpcClient {
        fn new(decimals: Arc<HashMap<String, u8>>) -> Self {
            let blockhash = Hash::new_unique().to_string();
            Self {
                blockhash,
                decimals,
            }
        }
    }

    #[async_trait]
    impl RpcClient for TestRpcClient {
        async fn get_latest_blockhash(&self) -> Result<String> {
            Ok(self.blockhash.clone())
        }

        async fn get_account_info(&self, account: &str) -> Result<serde_json::Value> {
            let decimals = self.decimals.get(account).copied().unwrap_or(6);
            Ok(serde_json::json!({
                "data": {
                    "parsed": {
                        "info": {
                            "decimals": decimals
                        }
                    }
                }
            }))
        }

        async fn send_transaction(&self, _tx_base64: &str) -> Result<String> {
            Ok("mock-tx".to_string())
        }

        async fn simulate_transaction(&self, _tx_base64: &str) -> Result<SimulationResult> {
            Ok(SimulationResult {
                success: true,
                error: None,
                compute_units_consumed: 0,
                logs: Vec::new(),
            })
        }

        async fn send_transaction_race(&self, _tx_base64: &str) -> Result<String> {
            Ok("mock-signature".to_string())
        }

        async fn send_transaction_with_fresh_blockhash(&self, _tx_base64: &str) -> Result<String> {
            Ok("mock-signature".to_string())
        }
    }

    struct StubPriceOracle;

    impl PriceOracle for StubPriceOracle {
        fn get_usd_price(&self, mint: &str) -> Result<f64> {
            match mint {
                "So11111111111111111111111111111111111111112" => Ok(100.0),
                "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v" => Ok(1.0),
                _ => Ok(1.0),
            }
        }
    }

    struct StubAsyncPriceOracle;

    #[async_trait]
    impl AsyncPriceOracle for StubAsyncPriceOracle {
        async fn get_usd_price_async(&self, mint: &str) -> Result<f64> {
            self.get_usd_price_with_fallback(mint).await
        }

        async fn get_usd_price_with_fallback(&self, mint: &str) -> Result<f64> {
            match mint {
                "So11111111111111111111111111111111111111112" => Ok(100.0),
                "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v" => Ok(1.0),
                _ => Ok(1.0),
            }
        }

        async fn get_price_confidence(&self, _mint: &str) -> Result<f64> {
            Ok(0.95)
        }
    }

    #[derive(Clone)]
    struct TestConnector {
        source: DexSource,
        decimals: Arc<HashMap<String, u8>>,
    }

    impl TestConnector {
        fn new(source: DexSource, decimals: Arc<HashMap<String, u8>>) -> Self {
            Self { source, decimals }
        }
    }

    #[async_trait]
    impl DexConnector for TestConnector {
        fn source(&self) -> DexSource {
            self.source
        }

        async fn quote(&self, req: QuoteRequest) -> Result<QuoteResponse> {
            let decimals_in = *self.decimals.get(&req.input_mint).unwrap_or(&6u8) as i32;
            let decimals_out = *self.decimals.get(&req.output_mint).unwrap_or(&6u8) as i32;
            let amount_in = req.amount_in_base_units as f64 / 10f64.powi(decimals_in);
            let rate = match (req.input_mint.as_str(), req.output_mint.as_str()) {
                (
                    "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",
                    "So11111111111111111111111111111111111111112",
                ) => 0.0108, // 1 USDC -> 0.0108 SOL (~$1.08)
                (
                    "So11111111111111111111111111111111111111112",
                    "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",
                ) => 95.0, // 1 SOL -> 95 USDC (≈$95 vs $100 spot)
                _ => 1.0,
            };
            let amount_out = amount_in * rate * 10f64.powi(decimals_out);
            Ok(QuoteResponse {
                input_mint: req.input_mint,
                output_mint: req.output_mint,
                amount_in_base_units: req.amount_in_base_units,
                amount_out_base_units: amount_out.floor() as u128,
                price_impact_bps: 10,
                fees_total_bps: 10,
                source: self.source,
                route_plan: None,
            })
        }

        async fn swap_plan(&self, req: SwapRequest) -> Result<NativeSwapPlan> {
            let payer = Pubkey::from_str(&req.user_public_key)?;
            let ix = system_instruction::transfer(&payer, &payer, 0);
            Ok(NativeSwapPlan {
                payer,
                instructions: vec![ix],
            })
        }
    }
}
