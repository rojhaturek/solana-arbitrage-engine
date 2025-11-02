use anyhow::Result;
use prometheus::{
    Counter, Encoder, Gauge, GaugeVec, Histogram, HistogramOpts, HistogramVec, IntCounter,
    IntCounterVec, IntGauge, Opts, Registry, TextEncoder,
};

#[derive(Debug)]
pub struct Metrics {
    registry: Registry,
    pub health_status: IntGauge,
    pub readiness_status: IntGauge,
    pub route_ok_total: IntCounter,
    pub route_err_total: IntCounter,
    pub route_reject_pnl_total: IntCounter,
    pub in_flight_requests: IntGauge,
    pub router_quotes_total: IntCounterVec,
    pub best_route_pnl_usd: Gauge,
    pub executed_trades_total: IntCounter,
    pub circuit_breaker_trips_total: IntCounter,
    pub pnl_realized_usd: Gauge,
    pub jito_relay_attempts_total: IntCounter,
    pub frbr_attempts_total: IntCounter,
    pub flash_borrow_total: IntCounter,
    pub flash_repay_total: IntCounter,
    pub flash_arbitrage_pnl_total_usd: Counter,
    pub slippage_violation_total: IntCounter,

    // Executor pipeline metrics
    pub transactions_built_total: IntCounter,
    pub transactions_simulated_total: IntCounter,
    pub transactions_published_total: IntCounter,
    pub transactions_confirmed_total: IntCounter,
    pub transaction_build_duration_seconds: Histogram,
    pub transaction_simulation_duration_seconds: Histogram,
    pub transaction_publish_duration_seconds: Histogram,
    pub transaction_confirmation_duration_seconds: Histogram,
    pub component_latency_seconds: HistogramVec,
    pub simulation_errors_total: IntCounterVec,
    pub publish_errors_total: IntCounterVec,
    pub confirmation_errors_total: IntCounterVec,
    pub compute_units_consumed: Histogram,
    pub priority_fee_lamports: Histogram,
    pub slippage_bps: Histogram,
    pub arbitrage_attempts_total: IntCounterVec,
    pub opportunities_detected_total: IntCounterVec,
    pub arbitrage_profit_total_usd: Counter,
    pub arbitrage_loss_total_usd: Counter,
    pub cache_events_total: IntCounterVec,
    pub error_total: IntCounterVec,
    pub raydium_primary_success_total: IntCounter,
    pub raydium_rate_limit_total: IntCounter,
    pub raydium_dataset_fallback_total: IntCounterVec,
    pub raydium_cooldown_active: IntGauge,
    pub auto_run_attempts_total: IntCounter,
    pub auto_run_approved_total: IntCounter,
    pub auto_run_executed_total: IntCounter,
    pub auto_run_failures_total: IntCounter,
    pub auto_run_profit_total_usd: Gauge,

    // Risk management metrics
    pub risk_assessments_total: IntCounter,
    pub risk_violations_total: IntCounterVec,
    pub positions_opened_total: IntCounter,
    pub positions_closed_total: IntCounter,
    pub stop_loss_triggered_total: IntCounter,
    pub emergency_stops_total: IntCounter,
    pub daily_pnl_usd: Gauge,
    pub unrealized_pnl_usd: Gauge,
    pub active_positions: IntGauge,
    pub total_notional_usd: Gauge,
    pub fee_components_usd: GaugeVec,
    pub effective_spread_bps_observed: Histogram,
    pub quote_timeout_total: IntCounterVec,
    pub route_pruned_total: IntCounterVec,
    pub bundle_sent_total: IntCounterVec,
    pub bundle_win_total: IntCounter,
    pub bundle_fail_total: IntCounterVec,
}

impl Metrics {
    pub fn new() -> Result<Self> {
        let registry = Registry::new();

        let health_status = IntGauge::with_opts(Opts::new(
            "health_status",
            "Aggregate health status (0=unhealthy, 1=degraded, 2=healthy)",
        ))?;
        let readiness_status = IntGauge::with_opts(Opts::new(
            "readiness_status",
            "Readiness status (0=not ready, 1=ready)",
        ))?;
        let route_ok_total =
            IntCounter::with_opts(Opts::new("route_ok_total", "Number of successful routes"))?;
        let route_err_total =
            IntCounter::with_opts(Opts::new("route_err_total", "Number of incorrect routes"))?;
        let route_reject_pnl_total = IntCounter::with_opts(Opts::new(
            "route_negative_pnl_total",
            "Routes below the expected PnL threshold",
        ))?;
        let in_flight_requests =
            IntGauge::with_opts(Opts::new("in_flight_requests", "Number of instant requests"))?;
        let router_quotes_total = IntCounterVec::new(
            Opts::new("router_quotes_total", "Rota kotasyon denemeleri"),
            &["source"],
        )?;
        let best_route_pnl_usd = Gauge::with_opts(Opts::new(
            "best_route_pnl_usd",
            "Expected PnL (USD) of the best route",
        ))?;
        let executed_trades_total = IntCounter::with_opts(Opts::new(
            "executed_trades_total",
            "Successfully executed transactions",
        ))?;
        let circuit_breaker_trips_total = IntCounter::with_opts(Opts::new(
            "circuit_breaker_trips_total",
            "Number of stop-loss circuit breakers per day",
        ))?;
        let pnl_realized_usd =
            Gauge::with_opts(Opts::new("pnl_realized_usd", "Realized PnL (USD)"))?;
        let jito_relay_attempts_total = IntCounter::with_opts(Opts::new(
            "jito_relay_attempts_total",
            "Jito bundle sending attempts",
        ))?;
        let frbr_attempts_total =
            IntCounter::with_opts(Opts::new("frbr_attempts_total", "FR/BR denemeleri"))?;
        let flash_borrow_total =
            IntCounter::with_opts(Opts::new("flash_borrow_total", "Flash borrow denemeleri"))?;
        let flash_repay_total =
            IntCounter::with_opts(Opts::new("flash_repay_total", "Flash repay denemeleri"))?;
        let flash_arbitrage_pnl_total_usd = Counter::with_opts(Opts::new(
            "flash_arbitrage_pnl_total_usd",
            "Net accumulated PnL (USD) from flash arbitrages",
        ))?;
        let slippage_violation_total = IntCounter::with_opts(Opts::new(
            "slippage_violation_total",
            "Trials exceeding the slippage/price-impact limit",
        ))?;

        // Executor pipeline metrics
        let transactions_built_total = IntCounter::with_opts(Opts::new(
            "transactions_built_total",
            "Built transactions count",
        ))?;
        let transactions_simulated_total = IntCounter::with_opts(Opts::new(
            "transactions_simulated_total",
            "Simulated transactions count",
        ))?;
        let transactions_published_total = IntCounter::with_opts(Opts::new(
            "transactions_published_total",
            "Published transactions count",
        ))?;
        let transactions_confirmed_total = IntCounter::with_opts(Opts::new(
            "transactions_confirmed_total",
            "Confirmed transactions count",
        ))?;

        let transaction_build_duration_seconds = Histogram::with_opts(HistogramOpts::new(
            "transaction_build_duration_seconds",
            "Transaction build duration",
        ))?;
        let transaction_simulation_duration_seconds = Histogram::with_opts(HistogramOpts::new(
            "transaction_simulation_duration_seconds",
            "Transaction simulation duration",
        ))?;
        let transaction_publish_duration_seconds = Histogram::with_opts(HistogramOpts::new(
            "transaction_publish_duration_seconds",
            "Transaction publish duration",
        ))?;
        let transaction_confirmation_duration_seconds = Histogram::with_opts(HistogramOpts::new(
            "transaction_confirmation_duration_seconds",
            "Transaction confirmation duration",
        ))?;

        let component_latency_seconds = HistogramVec::new(
            HistogramOpts::new(
                "component_latency_seconds",
                "Component check latency in seconds",
            ),
            &["component"],
        )?;

        let simulation_errors_total = IntCounterVec::new(
            Opts::new("simulation_errors_total", "Simulation errors by type"),
            &["error_type"],
        )?;
        let publish_errors_total = IntCounterVec::new(
            Opts::new("publish_errors_total", "Publish errors by type"),
            &["error_type"],
        )?;
        let confirmation_errors_total = IntCounterVec::new(
            Opts::new("confirmation_errors_total", "Confirmation errors by type"),
            &["error_type"],
        )?;

        let compute_units_consumed = Histogram::with_opts(HistogramOpts::new(
            "compute_units_consumed",
            "Compute units consumed per transaction",
        ))?;
        let priority_fee_lamports = Histogram::with_opts(HistogramOpts::new(
            "priority_fee_lamports",
            "Priority fee in lamports",
        ))?;
        let slippage_bps = Histogram::with_opts(HistogramOpts::new(
            "slippage_bps",
            "Slippage in basis points",
        ))?;

        let arbitrage_attempts_total = IntCounterVec::new(
            Opts::new("arbitrage_attempts_total", "Arbitrage execution attempts"),
            &["result"],
        )?;
        let opportunities_detected_total = IntCounterVec::new(
            Opts::new(
                "opportunities_detected_total",
                "Arbitrage opportunities observed",
            ),
            &["status"],
        )?;
        let arbitrage_profit_total_usd = Counter::with_opts(Opts::new(
            "arbitrage_profit_total_usd",
            "Cumulative realized profit in USD",
        ))?;
        let arbitrage_loss_total_usd = Counter::with_opts(Opts::new(
            "arbitrage_loss_total_usd",
            "Cumulative realized loss in USD",
        ))?;
        let cache_events_total = IntCounterVec::new(
            Opts::new("cache_events_total", "Cache usage by outcome"),
            &["cache", "result"],
        )?;
        let error_total = IntCounterVec::new(
            Opts::new("errors_total", "Application errors by category"),
            &["category"],
        )?;
        let raydium_primary_success_total = IntCounter::with_opts(Opts::new(
            "raydium_primary_success_total",
            "Successful Raydium primary API pool fetches",
        ))?;
        let raydium_rate_limit_total = IntCounter::with_opts(Opts::new(
            "raydium_rate_limit_total",
            "Raydium primary API rate-limit events",
        ))?;
        let raydium_dataset_fallback_total = IntCounterVec::new(
            Opts::new(
                "raydium_dataset_fallback_total",
                "Raydium dataset fallback usage by reason",
            ),
            &["reason"],
        )?;
        let raydium_cooldown_active = IntGauge::with_opts(Opts::new(
            "raydium_cooldown_active",
            "Raydium primary API cooldown state (0=inactive,1=active)",
        ))?;
        let auto_run_attempts_total = IntCounter::with_opts(Opts::new(
            "auto_run_attempts_total",
            "Auto-run routes evaluated",
        ))?;
        let auto_run_approved_total = IntCounter::with_opts(Opts::new(
            "auto_run_approved_total",
            "Auto-run routes approved by risk manager",
        ))?;
        let auto_run_executed_total = IntCounter::with_opts(Opts::new(
            "auto_run_executed_total",
            "Auto-run routes executed successfully",
        ))?;
        let auto_run_failures_total = IntCounter::with_opts(Opts::new(
            "auto_run_failures_total",
            "Auto-run execution failures",
        ))?;
        let auto_run_profit_total_usd = Gauge::with_opts(Opts::new(
            "auto_run_profit_total_usd",
            "Cumulative auto-run profit in USD",
        ))?;

        // Risk management metrics
        let risk_assessments_total = IntCounter::with_opts(Opts::new(
            "risk_assessments_total",
            "Risk assessments performed",
        ))?;
        let risk_violations_total = IntCounterVec::new(
            Opts::new("risk_violations_total", "Risk violations by type"),
            &["violation_type"],
        )?;
        let positions_opened_total =
            IntCounter::with_opts(Opts::new("positions_opened_total", "Positions opened"))?;
        let positions_closed_total =
            IntCounter::with_opts(Opts::new("positions_closed_total", "Positions closed"))?;
        let stop_loss_triggered_total =
            IntCounter::with_opts(Opts::new("stop_loss_triggered_total", "Stop-loss triggers"))?;
        let emergency_stops_total = IntCounter::with_opts(Opts::new(
            "emergency_stops_total",
            "Emergency stops activated",
        ))?;
        let daily_pnl_usd = Gauge::with_opts(Opts::new("daily_pnl_usd", "Daily PnL in USD"))?;
        let unrealized_pnl_usd =
            Gauge::with_opts(Opts::new("unrealized_pnl_usd", "Unrealized PnL in USD"))?;
        let active_positions =
            IntGauge::with_opts(Opts::new("active_positions", "Active positions count"))?;
        let total_notional_usd = Gauge::with_opts(Opts::new(
            "total_notional_usd",
            "Total notional value in USD",
        ))?;
        let fee_components_usd = GaugeVec::new(
            Opts::new("fee_components_usd", "Fee components observed in USD"),
            &["component"],
        )?;
        let effective_spread_bps_observed = Histogram::with_opts(HistogramOpts::new(
            "effective_spread_bps_observed",
            "Effective spread observed per execution",
        ))?;
        let quote_timeout_total = IntCounterVec::new(
            Opts::new("quote_timeout_total", "Quote timeouts by connector"),
            &["connector"],
        )?;
        let route_pruned_total = IntCounterVec::new(
            Opts::new("route_pruned_total", "Routes pruned during evaluation"),
            &["reason"],
        )?;
        let bundle_sent_total = IntCounterVec::new(
            Opts::new("bundle_sent_total", "Bundles submitted per variant"),
            &["variant"],
        )?;
        let bundle_win_total = IntCounter::with_opts(Opts::new(
            "bundle_win_total",
            "Bundles that landed successfully",
        ))?;
        let bundle_fail_total = IntCounterVec::new(
            Opts::new("bundle_fail_total", "Bundles that failed by reason"),
            &["reason"],
        )?;

        registry.register(Box::new(health_status.clone()))?;
        registry.register(Box::new(readiness_status.clone()))?;
        registry.register(Box::new(route_ok_total.clone()))?;
        registry.register(Box::new(route_err_total.clone()))?;
        registry.register(Box::new(route_reject_pnl_total.clone()))?;
        registry.register(Box::new(in_flight_requests.clone()))?;
        registry.register(Box::new(router_quotes_total.clone()))?;
        registry.register(Box::new(best_route_pnl_usd.clone()))?;
        registry.register(Box::new(executed_trades_total.clone()))?;
        registry.register(Box::new(circuit_breaker_trips_total.clone()))?;
        registry.register(Box::new(pnl_realized_usd.clone()))?;
        registry.register(Box::new(jito_relay_attempts_total.clone()))?;
        registry.register(Box::new(frbr_attempts_total.clone()))?;
        registry.register(Box::new(flash_borrow_total.clone()))?;
        registry.register(Box::new(flash_repay_total.clone()))?;
        registry.register(Box::new(flash_arbitrage_pnl_total_usd.clone()))?;
        registry.register(Box::new(slippage_violation_total.clone()))?;

        // Register executor pipeline metrics
        registry.register(Box::new(transactions_built_total.clone()))?;
        registry.register(Box::new(transactions_simulated_total.clone()))?;
        registry.register(Box::new(transactions_published_total.clone()))?;
        registry.register(Box::new(transactions_confirmed_total.clone()))?;
        registry.register(Box::new(transaction_build_duration_seconds.clone()))?;
        registry.register(Box::new(transaction_simulation_duration_seconds.clone()))?;
        registry.register(Box::new(transaction_publish_duration_seconds.clone()))?;
        registry.register(Box::new(transaction_confirmation_duration_seconds.clone()))?;
        registry.register(Box::new(component_latency_seconds.clone()))?;
        registry.register(Box::new(simulation_errors_total.clone()))?;
        registry.register(Box::new(publish_errors_total.clone()))?;
        registry.register(Box::new(confirmation_errors_total.clone()))?;
        registry.register(Box::new(compute_units_consumed.clone()))?;
        registry.register(Box::new(priority_fee_lamports.clone()))?;
        registry.register(Box::new(slippage_bps.clone()))?;
        registry.register(Box::new(arbitrage_attempts_total.clone()))?;
        registry.register(Box::new(opportunities_detected_total.clone()))?;
        registry.register(Box::new(arbitrage_profit_total_usd.clone()))?;
        registry.register(Box::new(arbitrage_loss_total_usd.clone()))?;
        registry.register(Box::new(cache_events_total.clone()))?;
        registry.register(Box::new(error_total.clone()))?;
        registry.register(Box::new(raydium_primary_success_total.clone()))?;
        registry.register(Box::new(raydium_rate_limit_total.clone()))?;
        registry.register(Box::new(raydium_dataset_fallback_total.clone()))?;
        registry.register(Box::new(raydium_cooldown_active.clone()))?;
        registry.register(Box::new(auto_run_attempts_total.clone()))?;
        registry.register(Box::new(auto_run_approved_total.clone()))?;
        registry.register(Box::new(auto_run_executed_total.clone()))?;
        registry.register(Box::new(auto_run_failures_total.clone()))?;
        registry.register(Box::new(auto_run_profit_total_usd.clone()))?;

        // Register risk management metrics
        registry.register(Box::new(risk_assessments_total.clone()))?;
        registry.register(Box::new(risk_violations_total.clone()))?;
        registry.register(Box::new(positions_opened_total.clone()))?;
        registry.register(Box::new(positions_closed_total.clone()))?;
        registry.register(Box::new(stop_loss_triggered_total.clone()))?;
        registry.register(Box::new(emergency_stops_total.clone()))?;
        registry.register(Box::new(daily_pnl_usd.clone()))?;
        registry.register(Box::new(unrealized_pnl_usd.clone()))?;
        registry.register(Box::new(active_positions.clone()))?;
        registry.register(Box::new(total_notional_usd.clone()))?;
        registry.register(Box::new(fee_components_usd.clone()))?;
        registry.register(Box::new(effective_spread_bps_observed.clone()))?;
        registry.register(Box::new(quote_timeout_total.clone()))?;
        registry.register(Box::new(route_pruned_total.clone()))?;
        registry.register(Box::new(bundle_sent_total.clone()))?;
        registry.register(Box::new(bundle_win_total.clone()))?;
        registry.register(Box::new(bundle_fail_total.clone()))?;

        Ok(Self {
            registry,
            health_status,
            readiness_status,
            route_ok_total,
            route_err_total,
            route_reject_pnl_total,
            in_flight_requests,
            router_quotes_total,
            best_route_pnl_usd,
            executed_trades_total,
            circuit_breaker_trips_total,
            pnl_realized_usd,
            jito_relay_attempts_total,
            frbr_attempts_total,
            flash_borrow_total,
            flash_repay_total,
            flash_arbitrage_pnl_total_usd,
            slippage_violation_total,

            // Executor pipeline metrics
            transactions_built_total,
            transactions_simulated_total,
            transactions_published_total,
            transactions_confirmed_total,
            transaction_build_duration_seconds,
            transaction_simulation_duration_seconds,
            transaction_publish_duration_seconds,
            transaction_confirmation_duration_seconds,
            component_latency_seconds,
            simulation_errors_total,
            publish_errors_total,
            confirmation_errors_total,
            compute_units_consumed,
            priority_fee_lamports,
            slippage_bps,
            arbitrage_attempts_total,
            opportunities_detected_total,
            arbitrage_profit_total_usd,
            arbitrage_loss_total_usd,
            cache_events_total,
            error_total,
            raydium_primary_success_total,
            raydium_rate_limit_total,
            raydium_dataset_fallback_total,
            raydium_cooldown_active,
            auto_run_attempts_total,
            auto_run_approved_total,
            auto_run_executed_total,
            auto_run_failures_total,
            auto_run_profit_total_usd,

            // Risk management metrics
            risk_assessments_total,
            risk_violations_total,
            positions_opened_total,
            positions_closed_total,
            stop_loss_triggered_total,
            emergency_stops_total,
            daily_pnl_usd,
            unrealized_pnl_usd,
            active_positions,
            total_notional_usd,
            fee_components_usd,
            effective_spread_bps_observed,
            quote_timeout_total,
            route_pruned_total,
            bundle_sent_total,
            bundle_win_total,
            bundle_fail_total,
        })
    }

    pub fn render_prometheus(&self) -> Result<String> {
        let encoder = TextEncoder::new();
        let metric_families = self.registry.gather();
        let mut buffer = Vec::new();
        encoder.encode(&metric_families, &mut buffer)?;
        let text = String::from_utf8(buffer).unwrap_or_default();
        Ok(text)
    }

    pub fn record_health_status(&self, status: i64, ready: bool) {
        self.health_status.set(status);
        self.readiness_status.set(if ready { 1 } else { 0 });
    }

    pub fn record_component_latency(&self, component: &str, latency_seconds: f64) {
        if latency_seconds.is_finite() && latency_seconds >= 0.0 {
            self.component_latency_seconds
                .with_label_values(&[component])
                .observe(latency_seconds);
        }
    }

    pub fn record_arbitrage_attempt(&self, result: &str) {
        self.arbitrage_attempts_total
            .with_label_values(&[result])
            .inc();
    }

    pub fn record_opportunity_detected(&self, status: &str) {
        self.opportunities_detected_total
            .with_label_values(&[status])
            .inc();
    }

    pub fn record_arbitrage_pnl(&self, pnl_usd: f64) {
        if pnl_usd.is_nan() || !pnl_usd.is_finite() {
            return;
        }
        if pnl_usd >= 0.0 {
            self.arbitrage_profit_total_usd.inc_by(pnl_usd.max(0.0));
        } else {
            self.arbitrage_loss_total_usd.inc_by(pnl_usd.abs().max(0.0));
        }
    }

    pub fn record_cache_hit(&self, cache: &str) {
        self.cache_events_total
            .with_label_values(&[cache, "hit"])
            .inc();
    }

    pub fn record_cache_miss(&self, cache: &str) {
        self.cache_events_total
            .with_label_values(&[cache, "miss"])
            .inc();
    }

    pub fn record_error(&self, category: &str) {
        self.error_total.with_label_values(&[category]).inc();
    }

    pub fn record_raydium_primary_success(&self) {
        self.raydium_primary_success_total.inc();
    }

    pub fn record_raydium_rate_limit(&self) {
        self.raydium_rate_limit_total.inc();
    }

    pub fn record_raydium_dataset_fallback(&self, reason: &str) {
        self.raydium_dataset_fallback_total
            .with_label_values(&[reason])
            .inc();
    }

    pub fn set_raydium_cooldown_active(&self, active: bool) {
        self.raydium_cooldown_active.set(if active { 1 } else { 0 });
    }

    /// Record transaction build metrics
    pub fn record_transaction_built(&self, duration_seconds: f64) {
        self.transactions_built_total.inc();
        self.transaction_build_duration_seconds
            .observe(duration_seconds);
    }

    /// Record transaction simulation metrics
    pub fn record_transaction_simulated(
        &self,
        duration_seconds: f64,
        compute_units: u32,
        priority_fee: u64,
        slippage_bps: u16,
    ) {
        self.transactions_simulated_total.inc();
        self.transaction_simulation_duration_seconds
            .observe(duration_seconds);
        self.compute_units_consumed.observe(compute_units as f64);
        self.priority_fee_lamports.observe(priority_fee as f64);
        self.slippage_bps.observe(slippage_bps as f64);
    }

    /// Record simulation error
    pub fn record_simulation_error(&self, error_type: &str) {
        self.simulation_errors_total
            .with_label_values(&[error_type])
            .inc();
    }

    /// Record transaction publish metrics
    pub fn record_transaction_published(&self, duration_seconds: f64) {
        self.transactions_published_total.inc();
        self.transaction_publish_duration_seconds
            .observe(duration_seconds);
    }

    /// Record publish error
    pub fn record_publish_error(&self, error_type: &str) {
        self.publish_errors_total
            .with_label_values(&[error_type])
            .inc();
    }

    /// Record transaction confirmation metrics
    pub fn record_transaction_confirmed(&self, duration_seconds: f64) {
        self.transactions_confirmed_total.inc();
        self.transaction_confirmation_duration_seconds
            .observe(duration_seconds);
    }

    /// Record confirmation error
    pub fn record_confirmation_error(&self, error_type: &str) {
        self.confirmation_errors_total
            .with_label_values(&[error_type])
            .inc();
    }

    /// Record risk assessment
    pub fn record_risk_assessment(&self) {
        self.risk_assessments_total.inc();
    }

    /// Record risk violation
    pub fn record_risk_violation(&self, violation_type: &str) {
        self.risk_violations_total
            .with_label_values(&[violation_type])
            .inc();
    }

    /// Record position opened
    pub fn record_position_opened(&self) {
        self.positions_opened_total.inc();
    }

    /// Record position closed
    pub fn record_position_closed(&self) {
        self.positions_closed_total.inc();
    }

    /// Record stop-loss triggered
    pub fn record_stop_loss_triggered(&self) {
        self.stop_loss_triggered_total.inc();
    }

    /// Record emergency stop
    pub fn record_emergency_stop(&self) {
        self.emergency_stops_total.inc();
    }

    /// Update PnL metrics
    pub fn update_pnl_metrics(&self, daily_pnl: f64, unrealized_pnl: f64) {
        self.daily_pnl_usd.set(daily_pnl);
        self.unrealized_pnl_usd.set(unrealized_pnl);
    }

    /// Update position metrics
    pub fn update_position_metrics(&self, active_positions: i64, total_notional: f64) {
        self.active_positions.set(active_positions);
        self.total_notional_usd.set(total_notional);
    }
}
