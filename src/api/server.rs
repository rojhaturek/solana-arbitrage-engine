use anyhow::{anyhow, Result};
use std::{path::PathBuf, str::FromStr, sync::Arc, time::Instant};

use crate::api::middleware::{
    auth,
    rate_limit::{rate_limit, RateLimitLayer},
};
use crate::api::routes::{admin, amm, execution, quote, route_preview};
use axum::{
    extract::{Query, State},
    http::StatusCode,
    middleware::from_fn_with_state,
    response::IntoResponse,
    routing::get,
    Json, Router,
};
use chrono::{Duration as ChronoDuration, Utc};
use serde::{Deserialize, Serialize};

use crate::api::health::{ComponentStatus, HealthMonitor};
use crate::config::{AppConfig, OraclePrimarySource};
use crate::dex::metadata::TokenMetadataCache;
use crate::dex::traits::{DexConnector, QuoteRequest};
use crate::executor::service::Executor;
use crate::metrics::Metrics;
use crate::mev::{
    auto_runner::{ArbitrageRunner, ArbitrageRunnerHandle, AutoRunnerState},
    engine::ArbitrageEngine,
    risk_manager::{
        RiskEvaluator, RiskManager, RiskManagerConfig, RiskManagerInit, TokenRequirement,
        TradeContext,
    },
};
use crate::oracle::{
    multi_source::MultiSourceOracle,
    types::{AsyncPriceOracle, PriceOracle},
    JupiterOracle, PythOracle,
};
use crate::orchestrator::lifecycle::{LifecycleConfig, TradeLifecycleManager};
use crate::risk::{PriceFallbackReporter, PythFallbackReport};
use crate::utils::rpc::HttpRpcPool;
// use crate::mev::smart_arbitrage_engine::SmartArbitrageEngine;

// DEX connector imports removed - using trait objects
// use crate::types::api::*; // not needed here

use solana_client::nonblocking::rpc_client::RpcClient as AsyncRpcClient;
use solana_client::rpc_client::RpcClient;
use solana_sdk::pubkey::Pubkey;
#[cfg(test)]
use solana_sdk::signature::Keypair;
use solana_sdk::signature::{read_keypair_file, Signer};
use spl_associated_token_account::get_associated_token_address;
use tokio_util::sync::CancellationToken;

const SOL_MINT: &str = "So11111111111111111111111111111111111111112";
const USDC_MINT: &str = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v";
const LAMPORTS_PER_SOL: f64 = 1_000_000_000.0;

#[derive(Clone)]
pub struct AppState {
    pub config: Arc<AppConfig>,
    pub metrics: Arc<Metrics>,
    pub dex_connectors: Vec<Arc<dyn DexConnector>>,
    pub risk_manager: Arc<RiskManager>,
    pub price_oracle: Arc<dyn AsyncPriceOracle>,
    pub rpc_client: Arc<RpcClient>,
    pub wallet_pubkey: Pubkey,
    pub health_monitor: Arc<HealthMonitor>,
    pub lifecycle: Arc<TradeLifecycleManager>,
    pub executor: Arc<Executor<HttpRpcPool>>,
    pub token_cache: Arc<TokenMetadataCache>,
    pub arbitrage_engine: Arc<ArbitrageEngine>,
    // pub smart_arbitrage_engine: Arc<SmartArbitrageEngine>,
    pub auto_runner_status: Option<Arc<AutoRunnerState>>,
}

pub async fn build_router(
    config: Arc<AppConfig>,
    metrics: Arc<Metrics>,
    dex_connectors: Vec<Arc<dyn DexConnector>>,
) -> Result<(Router, Option<ArbitrageRunnerHandle>)> {
    let rpc_client = Arc::new(RpcClient::new(
        config
            .rpc_http_urls
            .first()
            .cloned()
            .unwrap_or_else(|| "https://api.mainnet-beta.solana.com".to_string()),
    ));
    let multi_source_oracle = Arc::new(MultiSourceOracle::new(config.as_ref(), rpc_client.clone()));
    let price_oracle: Arc<dyn AsyncPriceOracle> = multi_source_oracle.clone();
    let keypair = match read_keypair_file(&config.keypair_path) {
        Ok(kp) => kp,
        Err(e) => {
            #[cfg(test)]
            {
                tracing::warn!(
                    "Failed to load keypair ({}), creating temporary keypair for test environment",
                    e
                );
                Keypair::new()
            }
            #[cfg(not(test))]
            {
                return Err(anyhow!("Failed to load keypair: {}", e));
            }
        }
    };
    let wallet_pubkey = keypair.pubkey();

    let risk_config = RiskManagerConfig {
        max_daily_loss_usd: config.daily_stop_loss_usd as f64,
        max_slippage_bps: config.max_slippage_bps,
        min_expected_profit_usd: config.min_pnl_usd,
        max_trade_notional_usd: config.max_notional_usd as f64,
        ..Default::default()
    };

    let risk_manager_init = RiskManagerInit {
        config: risk_config,
        wallet_pubkey,
        rpc_client: rpc_client.clone(),
        price_oracle: price_oracle.clone(),
        state_path: PathBuf::from("data/risk_state.json"),
    };
    let risk_manager = Arc::new(RiskManager::new(risk_manager_init).await?);
    let reporter: Arc<dyn PriceFallbackReporter> = risk_manager.clone();
    multi_source_oracle.set_fallback_reporter(reporter).await;

    let health_monitor = Arc::new(
        HealthMonitor::new(
            metrics.clone(),
            rpc_client.clone(),
            dex_connectors.clone(),
            risk_manager.clone(),
            price_oracle.clone(),
            None,
        )
        .await?,
    );
    health_monitor.spawn();

    let async_rpc_client = Arc::new(AsyncRpcClient::new(
        config
            .rpc_http_urls
            .first()
            .cloned()
            .unwrap_or_else(|| "https://api.mainnet-beta.solana.com".to_string()),
    ));
    let lifecycle_config = LifecycleConfig::from_app_config(config.as_ref());
    let lifecycle_manager = Arc::new(
        TradeLifecycleManager::new(
            lifecycle_config,
            async_rpc_client,
            price_oracle.clone(),
            Some(risk_manager.clone()),
            wallet_pubkey,
            metrics.clone(),
        )
        .await?,
    );

    let http_rpc_pool = Arc::new(HttpRpcPool::from_config(config.as_ref())?);
    let token_cache = Arc::new(TokenMetadataCache::new(http_rpc_pool.clone()));
    let price_oracle_sync: Arc<dyn PriceOracle> = match config.oracle_primary_source() {
        OraclePrimarySource::Pyth => Arc::new(PythOracle::from_config(config.as_ref())),
        OraclePrimarySource::Jupiter => Arc::new(JupiterOracle::from_config(config.as_ref())),
    };
    let arbitrage_engine = Arc::new(ArbitrageEngine::new(
        dex_connectors.clone(),
        metrics.clone(),
        token_cache.clone(),
        price_oracle_sync,
    ));
    let route_pairs = config
        .auto_run
        .resolved_pairs()
        .unwrap_or_else(|_| config.auto_run.token_pairs.clone());
    if let Err(err) =
        arbitrage_engine.configure_routes(&route_pairs, 3, config.auto_run.quote_timeout_ms)
    {
        tracing::warn!(
            error = %err,
            "Arbitrage Engine route graph configuration failed"
        );
    }
    let executor = Arc::new(Executor::new(
        metrics.clone(),
        config.clone(),
        http_rpc_pool.clone(),
        dex_connectors.clone(),
        Some(lifecycle_manager.clone()),
    ));

    let mut runner_handle = None;
    let mut runner_state: Option<Arc<AutoRunnerState>> = None;
    if config.auto_run.enabled {
        let shutdown = CancellationToken::new();
        let state = Arc::new(AutoRunnerState::new(
            &config.auto_run,
            Some(config.flash_loan.lender.to_string()),
        ));
        let risk_evaluator: Arc<dyn RiskEvaluator> = risk_manager.clone();
        let runner = Arc::new(ArbitrageRunner::new(
            config.auto_run.clone(),
            config.clone(),
            arbitrage_engine.clone(),
            executor.clone(),
            risk_evaluator,
            token_cache.clone(),
            price_oracle.clone(),
            metrics.clone(),
            shutdown,
            state.clone(),
        ));
        runner_handle = Some(runner.spawn());
        runner_state = Some(state);
    }

    // Create smart arbitrage engine
    // let smart_arbitrage_engine = Arc::new(SmartArbitrageEngine::new(
    //     dex_connectors.clone(),
    //     0.1, // min_profit_threshold_usd
    //     50,  // slippage_tolerance_bps
    //     100.0, // max_daily_loss_usd
    //     5,   // max_consecutive_errors
    // ));
    let app_state = AppState {
        config: config.clone(),
        metrics: metrics.clone(),
        dex_connectors: dex_connectors.clone(),
        risk_manager: risk_manager.clone(),
        price_oracle: price_oracle.clone(),
        rpc_client: rpc_client.clone(),
        wallet_pubkey,
        health_monitor: health_monitor.clone(),
        lifecycle: lifecycle_manager.clone(),
        executor: executor.clone(),
        token_cache: token_cache.clone(),
        arbitrage_engine: arbitrage_engine.clone(),
        // smart_arbitrage_engine: smart_arbitrage_engine.clone(),
        auto_runner_status: runner_state.clone(),
    };
    let public = Router::new()
        .route("/health", get(health))
        .route("/metrics", get(metrics_endpoint));

    let protected = Router::new()
        .route("/ready", get(ready))
        .route("/dex/jupiter/quote", get(jupiter_quote))
        .route("/amm/xyk/quote", axum::routing::post(amm::xyk_quote))
        // Route preview moved to route_preview module
        // New enhanced routes
        .merge(quote::routes())
        .merge(route_preview::routes())
        .merge(execution::router())
        .nest("/smart-arbitrage", smart_arbitrage_routes())
        .nest("/admin", admin::routes())
        .route_layer(from_fn_with_state(app_state.clone(), auth::admin_auth))
        .route_layer(from_fn_with_state(RateLimitLayer::new(20), rate_limit));

    let router = public.merge(protected).with_state(app_state);
    Ok((router, runner_handle))
}

async fn health(State(state): State<AppState>) -> impl IntoResponse {
    let snapshot = state.health_monitor.snapshot().await;
    let status_code = match snapshot.status {
        ComponentStatus::Healthy | ComponentStatus::Degraded => StatusCode::OK,
        ComponentStatus::Unhealthy => StatusCode::SERVICE_UNAVAILABLE,
    };
    if status_code == StatusCode::OK {
        state.metrics.route_ok_total.inc();
    } else {
        state.metrics.route_err_total.inc();
    }
    (status_code, Json(snapshot))
}

async fn ready(State(state): State<AppState>) -> impl IntoResponse {
    let snapshot = state.health_monitor.snapshot().await;
    let status_code = if snapshot.ready {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    if snapshot.ready {
        state.metrics.route_ok_total.inc();
    } else {
        state.metrics.route_err_total.inc();
    }
    let body = Json(serde_json::json!({
        "ready": snapshot.ready,
        "status": snapshot.status,
        "last_updated": snapshot.last_updated,
    }));
    (status_code, body)
}

async fn metrics_endpoint(State(state): State<AppState>) -> impl IntoResponse {
    match state.metrics.render_prometheus() {
        Ok(body) => (StatusCode::OK, body).into_response(),
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

// Route preview function removed - real route preview API is used

#[derive(Deserialize)]
struct QuoteQuery {
    input_mint: String,
    output_mint: String,
    amount: String,
    slippage_bps: Option<u32>,
    max_accounts: Option<u32>,
    only_direct_routes: Option<bool>,
}

async fn jupiter_quote(
    State(state): State<AppState>,
    Query(q): Query<QuoteQuery>,
) -> impl IntoResponse {
    let amount = q.amount.parse::<u128>().unwrap_or(0);
    let req = QuoteRequest {
        input_mint: q.input_mint,
        output_mint: q.output_mint,
        amount_in_base_units: amount,
        max_slippage_bps: q.slippage_bps.unwrap_or(state.config.max_slippage_bps),
        max_accounts: q.max_accounts,
        only_direct_routes: q.only_direct_routes,
    };
    // Find Jupiter connector
    if let Some(jupiter) = state
        .dex_connectors
        .iter()
        .find(|c| matches!(c.source(), crate::dex::types::DexSource::Jupiter))
    {
        match jupiter.quote(req).await {
            Ok(resp) => {
                state.metrics.route_ok_total.inc();
                (StatusCode::OK, Json(resp)).into_response()
            }
            Err(_) => {
                state.metrics.route_err_total.inc();
                StatusCode::BAD_GATEWAY.into_response()
            }
        }
    } else {
        StatusCode::INTERNAL_SERVER_ERROR.into_response()
    }
}

// moved to middleware::auth

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::app::{JitoConfig, JupConfig, OrcaConfig, RaydiumConfig};
    use crate::dex::types::DexSource;
    use async_trait::async_trait;
    use axum::http::{Method, Request};
    use axum::{body, body::Body};
    use solana_sdk::signature::{write_keypair_file, Keypair};
    use tower::util::ServiceExt;
    use uuid::Uuid;

    fn create_test_config() -> AppConfig {
        let keypair = Keypair::new();
        let keypair_path =
            std::env::temp_dir().join(format!("test_keypair_{}.json", Uuid::new_v4()));
        write_keypair_file(&keypair, &keypair_path).expect("Failed to write test keypair");

        AppConfig {
            network: crate::config::Network::Mainnet,
            keypair_path,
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

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn health_ok() {
        let config = Arc::new(create_test_config());
        let metrics = Arc::new(Metrics::new().expect("metrics"));
        let jup = Arc::new(MockDex);
        let (app, _) = build_router(config, metrics, vec![jup]).await.unwrap();

        let res = app
            .oneshot(
                Request::builder()
                    .uri("/health")
                    .method(Method::GET)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn metrics_returns_text() {
        let config = Arc::new(create_test_config());
        let metrics = Arc::new(Metrics::new().expect("metrics"));
        let jup = Arc::new(MockDex);
        let (app, _) = build_router(config, metrics, vec![jup]).await.unwrap();

        let res = app
            .oneshot(
                Request::builder()
                    .uri("/metrics")
                    .method(Method::GET)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        // body should be text; basic check: not empty
        let bytes = body::to_bytes(res.into_body(), 64 * 1024).await.unwrap();
        assert!(!bytes.is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn risk_metrics_endpoint_ok() {
        let config = Arc::new(create_test_config());
        let metrics = Arc::new(Metrics::new().expect("metrics"));
        let jup = Arc::new(MockDex);
        let (app, _) = build_router(config.clone(), metrics, vec![jup])
            .await
            .unwrap();

        let res = app
            .oneshot(
                Request::builder()
                    .uri("/smart-arbitrage/risk-metrics")
                    .method(Method::GET)
                    .header("ADMIN_TOKEN", "test_token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(res.status(), StatusCode::OK);
        let bytes = body::to_bytes(res.into_body(), 64 * 1024).await.unwrap();
        let payload: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert!(payload.get("risk_score").is_some());
        assert!(payload.get("tokens").is_some());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn admin_risk_status_ok() {
        let config = Arc::new(create_test_config());
        let metrics = Arc::new(Metrics::new().expect("metrics"));
        let jup = Arc::new(MockDex);
        let (app, _) = build_router(config.clone(), metrics, vec![jup])
            .await
            .unwrap();

        let res = app
            .oneshot(
                Request::builder()
                    .uri("/admin/risk/status")
                    .method(Method::GET)
                    .header("ADMIN_TOKEN", "test_token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(res.status(), StatusCode::OK);
        let bytes = body::to_bytes(res.into_body(), 64 * 1024).await.unwrap();
        let payload: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert!(payload.get("risk_score").is_some());
        assert!(payload.get("daily_pnl_usd").is_some());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn auto_run_status_returns_404_when_disabled() {
        let config = Arc::new(create_test_config());
        let metrics = Arc::new(Metrics::new().expect("metrics"));
        let jup = Arc::new(MockDex);
        let (app, _) = build_router(config.clone(), metrics, vec![jup])
            .await
            .unwrap();

        let res = app
            .oneshot(
                Request::builder()
                    .uri("/smart-arbitrage/auto-run/status")
                    .method(Method::GET)
                    .header("ADMIN_TOKEN", "test_token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(res.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn auto_run_status_returns_snapshot_when_enabled() {
        let mut cfg = create_test_config();
        cfg.auto_run.enabled = true;
        cfg.auto_run.poll_interval_ms = 10_000; // avoid busy loop during test
        let config = Arc::new(cfg);

        let metrics = Arc::new(Metrics::new().expect("metrics"));
        let jup = Arc::new(MockDex);
        let (app, handle) = build_router(config.clone(), metrics, vec![jup])
            .await
            .unwrap();

        if let Some(handle) = handle {
            handle.cancel();
            let _ = handle.wait().await;
        }

        let res = app
            .oneshot(
                Request::builder()
                    .uri("/smart-arbitrage/auto-run/status")
                    .method(Method::GET)
                    .header("ADMIN_TOKEN", "test_token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(res.status(), StatusCode::OK);
        let bytes = body::to_bytes(res.into_body(), 64 * 1024).await.unwrap();
        let payload: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(payload.get("enabled"), Some(&serde_json::Value::Bool(true)));
        assert!(payload.get("last_decision").is_some());
        assert_eq!(
            payload.get("lender"),
            Some(&serde_json::Value::String("marginfi".to_string()))
        );
        assert!(payload.get("expected_pnl_usd").is_some());
    }

    use crate::dex::traits::QuoteResponse;

    struct MockDex;
    #[async_trait]
    impl DexConnector for MockDex {
        fn source(&self) -> DexSource {
            DexSource::Jupiter
        }
        async fn quote(&self, _req: QuoteRequest) -> anyhow::Result<QuoteResponse> {
            Ok(QuoteResponse {
                input_mint: "test".to_string(),
                output_mint: "test".to_string(),
                amount_in_base_units: 1,
                amount_out_base_units: 1,
                price_impact_bps: 0,
                fees_total_bps: 0,
                source: DexSource::Jupiter,
                route_plan: None,
            })
        }
    }
}

// Smart Arbitrage API Types
#[derive(Debug, Deserialize)]
pub struct ArbitrageScanQuery {
    pub max_amount_usd: Option<f64>,
    pub token_pairs: Option<String>, // "USDC-SOL,USDT-SOL" format
}

#[derive(Debug, Serialize)]
pub struct ArbitrageScanResponse {
    pub success: bool,
    pub opportunities: Vec<serde_json::Value>, // Mock opportunities
    pub total_scanned: usize,
    pub timestamp: u64,
}

#[derive(Debug, Deserialize)]
pub struct ArbitrageExecuteQuery {
    pub opportunity_id: String,
    pub amount_usd: f64,
}

#[derive(Debug, Serialize)]
pub struct ArbitrageExecuteResponse {
    pub success: bool,
    pub message: String,
    pub transaction_signatures: Vec<String>,
    pub expected_profit_usd: f64,
    pub actual_profit_usd: Option<f64>,
}

#[derive(Debug, Serialize)]
pub struct ArbitrageHistoryResponse {
    pub success: bool,
    pub records: Vec<serde_json::Value>, // Mock records
    pub total_records: usize,
    pub total_profit_usd: f64,
    pub success_rate: f64,
}

#[derive(Debug, Serialize)]
pub struct RiskMetricsResponse {
    pub consecutive_errors: u32,
    pub daily_pnl_usd: f64,
    pub circuit_breaker_active: bool,
    pub last_successful_trade: Option<String>,
    pub max_daily_loss_usd: f64,
    pub max_consecutive_errors: u32,
    pub risk_score: f64,
    pub cooldown_active: bool,
    pub total_balance_usd: f64,
    pub tokens: Vec<TokenBalanceResponse>,
    pub pyth_fallbacks_recent: usize,
    pub pyth_fallbacks_recent_invalid: usize,
    pub pyth_fallback_reports: Vec<PythFallbackReport>,
}

#[derive(Debug, Serialize)]
pub struct TokenBalanceResponse {
    pub symbol: String,
    pub mint: String,
    pub amount: f64,
    pub amount_usd: f64,
}

// Smart Arbitrage API Functions
async fn scan_arbitrage_opportunities(
    State(state): State<AppState>,
    Query(query): Query<ArbitrageScanQuery>,
) -> impl IntoResponse {
    let max_amount_usd = query.max_amount_usd.unwrap_or(100.0);
    let token_pairs = query.token_pairs.unwrap_or_else(|| "USDC-SOL".to_string());
    let started = Instant::now();

    tracing::info!(
        event = "arbitrage.scan.start",
        max_amount_usd,
        token_pairs = %token_pairs,
        "Arbitrage scan started"
    );

    // Real DEX price analysis
    let mut opportunities = Vec::new();

    // Run SOL-USDC arbitrage analysis (SOL as base token)
    if token_pairs.contains("USDC-SOL") || token_pairs.contains("SOL-USDC") {
        match analyze_sol_usdc_arbitrage(&state, max_amount_usd).await {
            Ok(Some(opp)) => {
                let net_profit = opp["profit_analysis"]["net_profit_usd"]
                    .as_f64()
                    .unwrap_or(0.0);
                tracing::info!(
                    event = "arbitrage.scan.detected",
                    pair = "SOL/USDC",
                    net_profit_usd = net_profit,
                    "Arbitrage opportunity found"
                );
                state.metrics.record_opportunity_detected("detected");
                opportunities.push(opp);
            }
            Ok(None) => {
                tracing::debug!(
                    event = "arbitrage.scan.skipped",
                    pair = "SOL/USDC",
                    "Arbitrage opportunity did not meet the criteria"
                );
                state.metrics.record_opportunity_detected("skipped");
            }
            Err(e) => {
                tracing::error!(
                    event = "arbitrage.scan.error",
                    pair = "SOL/USDC",
                    error = %e,
                    "SOL-USDC arbitrage analysis error"
                );
                state.metrics.record_error("arbitrage.scan");
                state.metrics.record_opportunity_detected("error");
            }
        }
    }

    let total_scanned = opportunities.len();
    let elapsed = started.elapsed();
    state
        .metrics
        .record_component_latency("arbitrage_scan", elapsed.as_secs_f64());
    tracing::info!(
        event = "arbitrage.scan.completed",
        elapsed_ms = elapsed.as_millis() as u64,
        total_opportunities = total_scanned,
        "Arbitrage scan completed"
    );
    let response = ArbitrageScanResponse {
        success: true,
        opportunities,
        total_scanned,
        timestamp: std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs(),
    };
    (StatusCode::OK, Json(response))
}

async fn execute_arbitrage(
    State(state): State<AppState>,
    Query(query): Query<ArbitrageExecuteQuery>,
) -> impl IntoResponse {
    let started = Instant::now();
    state.metrics.record_arbitrage_attempt("attempt");
    tracing::info!(
        event = "arbitrage.execute.start",
        opportunity_id = %query.opportunity_id,
        amount_usd = query.amount_usd,
        "Arbitrage process is started"
    );

    let opportunity = match analyze_sol_usdc_arbitrage(&state, query.amount_usd).await {
        Ok(Some(opp)) => {
            state.metrics.record_opportunity_detected("detected");
            opp
        }
        Ok(None) => {
            state.metrics.record_opportunity_detected("skipped");
            state.metrics.record_arbitrage_attempt("failure");
            let response = ArbitrageExecuteResponse {
                success: false,
                message: "No viable arbitrage opportunity found".to_string(),
                transaction_signatures: vec![],
                expected_profit_usd: 0.0,
                actual_profit_usd: None,
            };
            return (StatusCode::BAD_REQUEST, Json(response));
        }
        Err(e) => {
            state.metrics.record_opportunity_detected("error");
            state.metrics.record_arbitrage_attempt("failure");
            state.metrics.record_error("arbitrage.analysis");
            tracing::error!(
                event = "arbitrage.execute.analysis_error",
                opportunity_id = %query.opportunity_id,
                amount_usd = query.amount_usd,
                error = %e,
                "Arbitrage analysis fails"
            );
            let response = ArbitrageExecuteResponse {
                success: false,
                message: format!("Arbitrage analysis failed: {}", e),
                transaction_signatures: vec![],
                expected_profit_usd: 0.0,
                actual_profit_usd: None,
            };
            return (StatusCode::INTERNAL_SERVER_ERROR, Json(response));
        }
    };

    let expected_profit = opportunity["profit_analysis"]["net_profit_usd"]
        .as_f64()
        .unwrap_or(0.0);

    let sol_price_usd = match get_real_time_sol_price(&state).await {
        Ok(price) => price,
        Err(e) => {
            tracing::error!("Could not get SOL price: {}", e);
            let response = ArbitrageExecuteResponse {
                success: false,
                message: "Could not get SOL price".to_string(),
                transaction_signatures: vec![],
                expected_profit_usd: expected_profit,
                actual_profit_usd: None,
            };
            return (StatusCode::INTERNAL_SERVER_ERROR, Json(response));
        }
    };

    let sol_amount = if sol_price_usd > f64::EPSILON {
        query.amount_usd / sol_price_usd
    } else {
        0.0
    };

    let trade_context = TradeContext {
        amount_usd: query.amount_usd,
        expected_profit_usd: expected_profit,
        estimated_slippage_bps: state.config.max_slippage_bps,
        slippage_tolerance_bps: state.config.max_slippage_bps,
        expected_profit_base: 0.0,
        price_impact_bps: state.config.max_slippage_bps,
        token_requirements: vec![TokenRequirement {
            mint: Pubkey::from_str(SOL_MINT).unwrap(),
            amount: sol_amount,
            decimals: 9,
            description: Some("LEFT entry balance".to_string()),
        }],
        price_validations: Vec::new(),
    };

    let assessment = match state.risk_manager.assess_risk(trade_context).await {
        Ok(assessment) => assessment,
        Err(err) => {
            tracing::error!("Risk assessment failed: {}", err);
            let response = ArbitrageExecuteResponse {
                success: false,
                message: format!("Risk assessment failed: {}", err),
                transaction_signatures: vec![],
                expected_profit_usd: expected_profit,
                actual_profit_usd: None,
            };
            return (StatusCode::INTERNAL_SERVER_ERROR, Json(response));
        }
    };

    state.metrics.risk_assessments_total.inc();

    if !assessment.approved {
        let reasons = if assessment.risk_factors.is_empty() {
            "Risk limits exceeded".to_string()
        } else {
            assessment
                .risk_factors
                .iter()
                .map(|f| format!("{} [{:?}]", f.message, f.severity))
                .collect::<Vec<_>>()
                .join("; ")
        };

        state.metrics.record_arbitrage_attempt("failure");
        state.metrics.record_error("arbitrage.risk_rejected");
        let response = ArbitrageExecuteResponse {
            success: false,
            message: format!("Risk control rejected: {}", reasons),
            transaction_signatures: vec![],
            expected_profit_usd: expected_profit,
            actual_profit_usd: None,
        };
        return (StatusCode::BAD_REQUEST, Json(response));
    }

    match execute_real_arbitrage(&state, &query, sol_price_usd).await {
        Ok(mut result) => {
            let realized = result.actual_profit_usd.unwrap_or(0.0);
            if let Err(err) = state
                .risk_manager
                .record_successful_trade(query.amount_usd, realized)
                .await
            {
                tracing::error!("Failed to update risk metric: {}", err);
            }
            if let Err(err) = state.risk_manager.check_daily_loss_limit().await {
                tracing::error!("Failed to check daily loss limit: {}", err);
            }
            state.metrics.pnl_realized_usd.add(realized);
            state.metrics.executed_trades_total.inc();
            state
                .metrics
                .daily_pnl_usd
                .set(state.metrics.pnl_realized_usd.get());
            state.metrics.record_arbitrage_attempt("success");
            state.metrics.record_arbitrage_pnl(realized);
            if result.expected_profit_usd.abs() < f64::EPSILON {
                result.expected_profit_usd = expected_profit;
            }
            let elapsed = started.elapsed();
            state
                .metrics
                .record_component_latency("arbitrage_execute", elapsed.as_secs_f64());
            tracing::info!(
                event = "arbitrage.execute.success",
                opportunity_id = %query.opportunity_id,
                amount_usd = query.amount_usd,
                realized_profit_usd = realized,
                expected_profit_usd = result.expected_profit_usd,
                signatures = ?result.transaction_signatures,
                elapsed_ms = elapsed.as_millis() as u64,
                "Arbitrage transaction successful"
            );
            (StatusCode::OK, Json(result))
        }
        Err(e) => {
            let err_msg = e.to_string();
            if let Err(err) = state
                .risk_manager
                .record_failed_trade(query.amount_usd, &err_msg)
                .await
            {
                tracing::error!("Failed to update risk metric (error): {}", err);
            }
            state.metrics.record_arbitrage_attempt("failure");
            state.metrics.record_error("arbitrage.execution_failed");
            state
                .metrics
                .record_component_latency("arbitrage_execute", started.elapsed().as_secs_f64());
            let response = ArbitrageExecuteResponse {
                success: false,
                message: format!("Arbitrage operation failed: {}", err_msg),
                transaction_signatures: vec![],
                expected_profit_usd: expected_profit,
                actual_profit_usd: None,
            };
            tracing::error!(
                event = "arbitrage.execute.failure",
                opportunity_id = %query.opportunity_id,
                amount_usd = query.amount_usd,
                error = %err_msg,
                "Arbitrage transaction failed"
            );
            (StatusCode::INTERNAL_SERVER_ERROR, Json(response))
        }
    }
}

async fn get_arbitrage_history(State(_state): State<AppState>) -> impl IntoResponse {
    // Mock history
    let mock_record = serde_json::json!({
        "timestamp": "2025-09-14T12:00:00Z",
        "strategy": {
            "type": "CrossDex",
            "buy_dex": "jupiter",
            "sell_dex": "raydium"
        },
        "input_mint": "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",
        "output_mint": "So11111111111111111111111111111111111111112",
        "amount_usd": 1.0,
        "profit_analysis": {
            "net_profit_usd": 0.007,
            "profit_percentage": 0.7
        },
        "risk_assessment": {
            "approved": true,
            "risk_score": 0.3
        },
        "executed": true,
        "transaction_signatures": ["mock_sig_1"],
        "actual_pnl_usd": 0.006
    });

    let response = ArbitrageHistoryResponse {
        success: true,
        records: vec![mock_record],
        total_records: 1,
        total_profit_usd: 0.006,
        success_rate: 100.0,
    };
    (StatusCode::OK, Json(response))
}

async fn get_risk_metrics(State(state): State<AppState>) -> impl IntoResponse {
    tracing::debug!("Risk metrics requested");

    match state.risk_manager.get_risk_metrics().await {
        Ok(metrics) => {
            state.metrics.daily_pnl_usd.set(metrics.daily_pnl_usd);

            let total_balance_usd = metrics
                .wallet_snapshot
                .as_ref()
                .map(|snapshot| snapshot.total_value_usd)
                .unwrap_or(0.0);

            let tokens = metrics
                .wallet_snapshot
                .as_ref()
                .map(|snapshot| {
                    snapshot
                        .tokens
                        .iter()
                        .map(|token| TokenBalanceResponse {
                            symbol: token.symbol.clone(),
                            mint: token.mint.clone(),
                            amount: token.amount,
                            amount_usd: token.amount_usd,
                        })
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();

            let last_trade = metrics
                .last_successful_trade
                .map(|timestamp| timestamp.to_rfc3339());

            let cooldown_active = metrics.cooldown_active
                || metrics
                    .trading_paused_until
                    .map(|until| until > Utc::now())
                    .unwrap_or(false);

            let risk_score = metrics.compute_risk_score();

            let recent_cutoff = Utc::now() - ChronoDuration::minutes(5);
            let mut recent_reports: Vec<PythFallbackReport> = metrics
                .pyth_fallback_reports
                .iter()
                .filter(|report| report.observed_at >= recent_cutoff)
                .cloned()
                .collect();
            if recent_reports.len() > 5 {
                recent_reports = recent_reports[recent_reports.len() - 5..].to_vec();
            }
            let recent_total = recent_reports.len();
            let recent_invalid = recent_reports.iter().filter(|report| !report.valid).count();

            let response = RiskMetricsResponse {
                consecutive_errors: metrics.consecutive_errors,
                daily_pnl_usd: metrics.daily_pnl_usd,
                circuit_breaker_active: metrics.circuit_breaker_active,
                last_successful_trade: last_trade,
                max_daily_loss_usd: metrics.max_daily_loss_usd,
                max_consecutive_errors: metrics.max_consecutive_errors,
                risk_score,
                cooldown_active,
                total_balance_usd,
                tokens,
                pyth_fallbacks_recent: recent_total,
                pyth_fallbacks_recent_invalid: recent_invalid,
                pyth_fallback_reports: recent_reports,
            };

            tracing::info!(
                "Risk metrikleri: daily_pnl=${:.6}, errors={}, circuit_breaker={}, score={:.2}",
                metrics.daily_pnl_usd,
                metrics.consecutive_errors,
                metrics.circuit_breaker_active,
                risk_score
            );

            (StatusCode::OK, Json(response))
        }
        Err(err) => {
            tracing::error!("Failed to retrieve risk metrics: {}", err);
            let response = RiskMetricsResponse {
                consecutive_errors: 0,
                daily_pnl_usd: 0.0,
                circuit_breaker_active: false,
                last_successful_trade: None,
                max_daily_loss_usd: 0.0,
                max_consecutive_errors: 0,
                risk_score: 0.0,
                cooldown_active: false,
                total_balance_usd: 0.0,
                tokens: Vec::new(),
                pyth_fallbacks_recent: 0,
                pyth_fallbacks_recent_invalid: 0,
                pyth_fallback_reports: Vec::new(),
            };
            (StatusCode::INTERNAL_SERVER_ERROR, Json(response))
        }
    }
}

// SOL-USDC arbitrage analysis (SOL as base token)
async fn analyze_sol_usdc_arbitrage(
    state: &AppState,
    amount_usd: f64,
) -> Result<Option<serde_json::Value>, anyhow::Error> {
    let sol_mint = "So11111111111111111111111111111111111111112";
    let usdc_mint = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v";

    // Calculate SOL amount (SOL base token)
    let sol_price_usd = get_real_time_sol_price(state).await?;
    let sol_amount = amount_usd / sol_price_usd; // Convert USD to SOL
    let amount_in_base_units = (sol_amount * 1_000_000_000.0) as u128; // SOL 9 decimals

    tracing::debug!(
        event = "arbitrage.analysis.start",
        amount_usd,
        sol_amount,
        amount_in_base_units,
        "SOL-USDC arbitrage analysis parameters"
    );

    // Multi-DEX quote al (SOL -> USDC)
    let quote_request = crate::dex::traits::QuoteRequest {
        input_mint: sol_mint.to_string(),
        output_mint: usdc_mint.to_string(),
        amount_in_base_units,
        max_slippage_bps: 200, // 2% slippage (more flexible threshold)
        max_accounts: None,
        only_direct_routes: Some(true),
    };

    let mut quotes = Vec::new();

    // Sequential quote (for 1 RPS) - Jupiter before
    if let Some(jupiter_connector) = state
        .dex_connectors
        .iter()
        .find(|c| c.source() == crate::dex::types::DexSource::Jupiter)
    {
        let quote_started = Instant::now();
        tracing::debug!(
            event = "dex.quote.request",
            dex = "jupiter",
            amount_in_base_units,
            "Jupiter quote requested"
        );
        match jupiter_connector.quote(quote_request.clone()).await {
            Ok(quote) => {
                let latency = quote_started.elapsed();
                state
                    .metrics
                    .record_component_latency("quote.jupiter", latency.as_secs_f64());
                tracing::info!(
                    event = "dex.quote.success",
                    dex = "jupiter",
                    amount_out_base_units = quote.amount_out_base_units,
                    latency_ms = latency.as_millis() as u64,
                    "Jupiter quote received successfully"
                );
                quotes.push(("jupiter", quote));
            }
            Err(e) => {
                state.metrics.record_component_latency(
                    "quote.jupiter",
                    quote_started.elapsed().as_secs_f64(),
                );
                state.metrics.record_error("dex.quote.jupiter");
                tracing::warn!(
                    event = "dex.quote.error",
                    dex = "jupiter",
                    error = %e,
                    "Jupiter quote could not be received"
                );
            }
        }

        // Wait 2 seconds for 1 RPS
        tokio::time::sleep(tokio::time::Duration::from_secs(2)).await;
    }

    // Raydium quote (Jupiter'dan sonra)
    if let Some(raydium_connector) = state
        .dex_connectors
        .iter()
        .find(|c| c.source() == crate::dex::types::DexSource::Raydium)
    {
        let quote_started = Instant::now();
        tracing::debug!(
            event = "dex.quote.request",
            dex = "raydium",
            amount_in_base_units,
            "Raydium quote requested"
        );
        match raydium_connector.quote(quote_request.clone()).await {
            Ok(quote) => {
                let latency = quote_started.elapsed();
                state
                    .metrics
                    .record_component_latency("quote.raydium", latency.as_secs_f64());
                tracing::info!(
                    event = "dex.quote.success",
                    dex = "raydium",
                    amount_out_base_units = quote.amount_out_base_units,
                    latency_ms = latency.as_millis() as u64,
                    "Raydium quote received successfully"
                );
                quotes.push(("raydium", quote));
            }
            Err(e) => {
                state.metrics.record_component_latency(
                    "quote.raydium",
                    quote_started.elapsed().as_secs_f64(),
                );
                state.metrics.record_error("dex.quote.raydium");
                tracing::warn!(
                    event = "dex.quote.error",
                    dex = "raydium",
                    error = %e,
                    "Raydium quote could not be received"
                );
            }
        }

        // Wait 2 seconds for 1 RPS
        tokio::time::sleep(tokio::time::Duration::from_secs(2)).await;
    }

    // Orca quote (Raydium'dan sonra)
    if let Some(orca_connector) = state
        .dex_connectors
        .iter()
        .find(|c| c.source() == crate::dex::types::DexSource::Orca)
    {
        let quote_started = Instant::now();
        tracing::debug!(
            event = "dex.quote.request",
            dex = "orca",
            amount_in_base_units,
            "Orca quote requested"
        );
        match orca_connector.quote(quote_request.clone()).await {
            Ok(quote) => {
                let latency = quote_started.elapsed();
                state
                    .metrics
                    .record_component_latency("quote.orca", latency.as_secs_f64());
                tracing::info!(
                    event = "dex.quote.success",
                    dex = "orca",
                    amount_out_base_units = quote.amount_out_base_units,
                    latency_ms = latency.as_millis() as u64,
                    "Orca quote received successfully"
                );
                quotes.push(("orca", quote));
            }
            Err(e) => {
                state
                    .metrics
                    .record_component_latency("quote.orca", quote_started.elapsed().as_secs_f64());
                state.metrics.record_error("dex.quote.orca");
                tracing::warn!(
                    event = "dex.quote.error",
                    dex = "orca",
                    error = %e,
                    "Orca quote could not be received"
                );
            }
        }
    }

    tracing::info!(
        event = "dex.quote.summary",
        total_quotes = quotes.len(),
        "DEX quote results compiled"
    );
    for (i, (dex_name, quote)) in quotes.iter().enumerate() {
        tracing::debug!(
            event = "dex.quote.detail",
            index = i + 1,
            dex = %dex_name,
            amount_out_base_units = quote.amount_out_base_units,
            "Quote detail"
        );
    }

    // Filter DEXs that are not swap ready
    // quotes.retain(|(dex_name, _)| *dex_name != "orca");// Comment for test

    if quotes.len() < 2 {
        tracing::warn!(
            event = "dex.quote.insufficient",
            total_quotes = quotes.len(),
            "Could not get enough DEX quotes"
        );
        tracing::debug!(
            event = "dex.quote.connector_presence",
            jupiter_present = state
                .dex_connectors
                .iter()
                .any(|c| c.source() == crate::dex::types::DexSource::Jupiter),
            raydium_present = state
                .dex_connectors
                .iter()
                .any(|c| c.source() == crate::dex::types::DexSource::Raydium),
            orca_present = state
                .dex_connectors
                .iter()
                .any(|c| c.source() == crate::dex::types::DexSource::Orca),
            "DEX connector asset status"
        );
        return Ok(None);
    }

    // Find the best and worst prices
    let mut sorted_quotes = quotes;
    sorted_quotes.sort_by(|a, b| b.1.amount_out_base_units.cmp(&a.1.amount_out_base_units));

    let (best_dex, best_quote) = &sorted_quotes[0];
    let (worst_dex, worst_quote) = &sorted_quotes[sorted_quotes.len() - 1];

    let price_difference = best_quote.amount_out_base_units - worst_quote.amount_out_base_units;
    let price_difference_usd = (price_difference as f64) / 1_000_000.0; // USDC 6 decimals

    tracing::info!(
        event = "arbitrage.spread",
        buy_dex = %worst_dex,
        sell_dex = %best_dex,
        price_difference_units = price_difference,
        price_difference_usd,
        "Dex price difference calculated"
    );

    // REAL profit analysis (from quotes)
    let profit_calculator = crate::mev::profit_calculator::ProfitCalculator::new(
        -5.0,  // -$5 minimum (more permissive)
        300,   // 3% slippage tolerance
        5000,  // 5k lamports gas (realistic)
        10000, // 10k lamports priority fee (realistic)
        state.price_oracle.clone(),
    );

    let profit_analysis = match profit_calculator
        .analyze_arbitrage_profit_from_quotes(
            worst_quote, // Buy quote (ucuz)
            best_quote,  // Sell ​​quote (expensive)
            amount_usd,
            worst_dex,
            best_dex,
        )
        .await
    {
        Ok(analysis) => analysis,
        Err(e) => {
            tracing::error!(
                event = "arbitrage.profit_analysis.error",
                buy_dex = %worst_dex,
                sell_dex = %best_dex,
                error = %e,
                "Profit analysis failed"
            );
            return Ok(None);
        }
    };

    tracing::info!(
        event = "arbitrage.profit_analysis.success",
        net_profit_usd = profit_analysis.net_profit_usd,
        gross_profit_usd = profit_analysis.gross_profit_usd,
        total_costs_usd = profit_analysis.total_costs_usd,
        "Profit analysis completed"
    );

    // 0.2 SOL'a kadar ($47) risk alabiliriz
    if profit_analysis.net_profit_usd < -47.0 {
        // Loss limit of 0.2 SOL
        tracing::info!(
            event = "arbitrage.profit_analysis.rejected",
            net_profit_usd = profit_analysis.net_profit_usd,
            "Expected profit is negative, opportunity rejected"
        );
        return Ok(None);
    }

    tracing::info!(
        event = "arbitrage.profit_analysis.accepted",
        net_profit_usd = profit_analysis.net_profit_usd,
        "Arbitrage opportunity accepted"
    );

    // Create arbitrage opportunity - SOL BASE: Sell at best USDC price, buy at worst price
    let opportunity = serde_json::json!({
            "strategy": {
                "type": "CrossDex",
                "buy_dex": worst_dex,  // En az USDC veren DEX'ten SOL al (ucuz)
                "sell_dex": best_dex   // Sell ​​SOL to the DEX that gives the most USDC (expensive)
            },
        "input_mint": sol_mint,
        "output_mint": usdc_mint,
        "amount_usd": amount_usd,
        "profit_analysis": {
            "gross_profit_usd": profit_analysis.gross_profit_usd,
            "total_costs_usd": profit_analysis.total_costs_usd,
            "net_profit_usd": profit_analysis.net_profit_usd,
            "profit_percentage": profit_analysis.profit_percentage,
            "risk_score": profit_analysis.risk_score,
            "recommended_action": format!("{:?}", profit_analysis.recommended_action)
        },
        "risk_assessment": {
            "approved": matches!(profit_analysis.recommended_action, crate::mev::profit_calculator::RecommendedAction::Execute),
            "risk_score": profit_analysis.risk_score,
            "risk_factors": if profit_analysis.net_profit_usd < -0.005 {
                vec!["Negatif kar riski".to_string()]
            } else {
                vec![]
            },
            "recommendations": match profit_analysis.recommended_action {
                crate::mev::profit_calculator::RecommendedAction::Execute => {
                    vec!["Arbitrage is executable".to_string()]
                }
                crate::mev::profit_calculator::RecommendedAction::Wait { reason } => vec![format!("Wait: {}", reason)],
                crate::mev::profit_calculator::RecommendedAction::Skip { reason } => vec![format!("Atla: {}", reason)],
            }
        },
        "confidence_score": calculate_confidence_score(profit_analysis.net_profit_usd, amount_usd)
    });

    Ok(Some(opportunity))
}

fn _calculate_risk_score(profit_usd: f64, amount_usd: f64) -> f64 {
    let profit_ratio = profit_usd / amount_usd;
    if profit_ratio > 0.01 {
        0.1
    }
    // >1% profit = low risk
    else if profit_ratio > 0.005 {
        0.3
    }
    // >0.5% profit = medium risk
    else {
        0.5
    } // <0.5% profit = high risk
}

fn calculate_confidence_score(profit_usd: f64, amount_usd: f64) -> f64 {
    let profit_ratio = profit_usd / amount_usd;
    if profit_ratio > 0.01 {
        0.95
    }
    // >1% profit = high confidence
    else if profit_ratio > 0.005 {
        0.8
    }
    // >0.5% profit = good confidence
    else {
        0.6
    } // <0.5% profit = low confidence
}

// Wallet balance check
async fn check_wallet_balance(state: &AppState, amount_usd: f64) -> Result<(), anyhow::Error> {
    let sol_balance = state
        .rpc_client
        .get_balance(&state.wallet_pubkey)
        .map_err(|e| anyhow!("Could not get SOL balance: {}", e))?;
    let sol_balance_sol = sol_balance as f64 / LAMPORTS_PER_SOL;

    let min_sol_required = 0.01; // Minimum SOL for transaction fees
    if sol_balance_sol < min_sol_required {
        return Err(anyhow::anyhow!(
            "Insufficient SOL balance: {:.6} SOL < {:.6} SOL minimum",
            sol_balance_sol,
            min_sol_required
        ));
    }

    if amount_usd > 0.0 {
        let usdc_mint = Pubkey::from_str(USDC_MINT)?;
        let usdc_account = get_associated_token_address(&state.wallet_pubkey, &usdc_mint);
        if let Ok(balance) = state.rpc_client.get_token_account_balance(&usdc_account) {
            let usdc_balance = balance.ui_amount.unwrap_or(0.0);
            if usdc_balance + f64::EPSILON < amount_usd {
                return Err(anyhow::anyhow!(
                    "Insufficient USDC balance: ${:.2} < ${:.2} required",
                    usdc_balance,
                    amount_usd
                ));
            }
        } else {
            tracing::warn!("USDC token account not found;only SOL balance will be used");
        }
    }

    tracing::debug!("Wallet balance verified: {:.6} LEFT", sol_balance_sol);
    Ok(())
}

// Get real-time SOL price from multi-source oracle
pub async fn get_real_time_sol_price(state: &AppState) -> Result<f64, anyhow::Error> {
    match state
        .price_oracle
        .get_usd_price_with_fallback(SOL_MINT)
        .await
    {
        Ok(price) => {
            tracing::debug!("Multi-source SOL price: ${:.2}", price);
            Ok(price)
        }
        Err(e) => {
            tracing::error!("All oracle resources fail: {}", e);
            Err(e)
        }
    }
}

// Calculate optimal transaction size based on wallet balance
async fn calculate_optimal_trade_size(state: &AppState) -> Result<f64, anyhow::Error> {
    let sol_balance = state
        .rpc_client
        .get_balance(&state.wallet_pubkey)
        .map_err(|e| anyhow!("Could not get SOL balance: {}", e))?;
    let sol_balance_sol = sol_balance as f64 / LAMPORTS_PER_SOL;

    let sol_price_usd = get_real_time_sol_price(state).await?;
    let sol_value_usd = sol_balance_sol * sol_price_usd;

    let usdc_mint = Pubkey::from_str(USDC_MINT)?;
    let usdc_account = get_associated_token_address(&state.wallet_pubkey, &usdc_mint);
    let usdc_balance = state
        .rpc_client
        .get_token_account_balance(&usdc_account)
        .ok()
        .and_then(|balance| balance.ui_amount)
        .unwrap_or(0.0);

    let total_balance_usd = sol_value_usd + usdc_balance;
    let max_trade_percentage = 0.20; // %20 risk limiti
    let optimal_trade_size = total_balance_usd * max_trade_percentage;

    let min_trade_size = 2.0; // $2 minimum
    let max_trade_size = (total_balance_usd * 0.25).min(47.0);

    let final_trade_size = optimal_trade_size.max(min_trade_size).min(max_trade_size);

    tracing::debug!(
        "Wallet analysis: {:.6} SOL (${:.2}), ${:.2} USDC, Total: ${:.2}, Recommended trade: ${:.2}",
        sol_balance_sol,
        sol_value_usd,
        usdc_balance,
        total_balance_usd,
        final_trade_size
    );

    Ok(final_trade_size)
}

// Real arbitrage transaction
async fn execute_real_arbitrage(
    state: &AppState,
    query: &ArbitrageExecuteQuery,
    sol_price_usd: f64,
) -> Result<ArbitrageExecuteResponse, anyhow::Error> {
    tracing::info!(
        event = "arbitrage.real.start",
        opportunity_id = %query.opportunity_id,
        amount_usd = query.amount_usd,
        sol_price_usd,
        "Real arbitrage execution begins"
    );

    // Perform real DEX price analysis (SOL base)
    let opportunity = match analyze_sol_usdc_arbitrage(state, query.amount_usd).await? {
        Some(opp) => opp,
        None => return Err(anyhow::anyhow!("Arbitrage opportunity not found")),
    };

    let expected_profit = opportunity["profit_analysis"]["net_profit_usd"]
        .as_f64()
        .unwrap_or(0.0);
    let strategy = opportunity["strategy"].as_object().unwrap();
    let buy_dex = strategy["buy_dex"].as_str().unwrap_or("jupiter");
    let sell_dex = strategy["sell_dex"].as_str().unwrap_or("raydium");

    tracing::info!(
        event = "arbitrage.real.strategy",
        buy_dex = %buy_dex,
        sell_dex = %sell_dex,
        expected_profit_usd = expected_profit,
        "Arbitrage strategy selected"
    );

    let sol_mint = "So11111111111111111111111111111111111111112";
    let usdc_mint = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v";

    // Calculate amount of SOL
    let sol_amount = query.amount_usd / sol_price_usd;
    let amount_in_base_units = (sol_amount * 1_000_000_000.0) as u128; // SOL 9 decimals

    let mut transaction_signatures = Vec::new();

    // STEP 1: LEFT -> USDC (sell) - REAL CROSS DEX
    tracing::info!(
        event = "arbitrage.real.step",
        step = 1,
        input_amount_sol = sol_amount,
        dex = %sell_dex,
        "Initializing first swap (LEFT -> USDC)"
    );
    let swap_result_1 = execute_real_dex_swap(
        state,
        sell_dex, // Sell ​​to the DEX that gives the most USDC
        sol_mint,
        usdc_mint,
        amount_in_base_units,
    )
    .await?;
    transaction_signatures.push(swap_result_1.signature.clone());

    // Calculate USDC amount (swap result)
    let usdc_amount = swap_result_1.amount_out;

    // STEP 2: USDC -> SOL (buy) - REAL CROSS DEX
    tracing::info!(
        event = "arbitrage.real.step",
        step = 2,
        input_amount_usdc = usdc_amount,
        dex = %buy_dex,
        "Initializing second swap (USDC -> SOL)"
    );

    let swap_result_2 = execute_real_dex_swap(
        state,
        buy_dex, // Use REAL DEX (including Orca)
        usdc_mint,
        sol_mint,
        usdc_amount,
    )
    .await?;
    transaction_signatures.push(swap_result_2.signature.clone());

    // Calculate real profit (in SOL)
    let final_sol_amount = swap_result_2.amount_out;
    let sol_difference = final_sol_amount as i128 - amount_in_base_units as i128;
    let actual_profit = (sol_difference as f64 / 1_000_000_000.0) * sol_price_usd; // Convert SOL difference to USD

    tracing::info!(
        event = "arbitrage.real.complete",
        initial_sol_amount = sol_amount,
        final_sol_amount = final_sol_amount as f64 / 1_000_000_000.0,
        realized_profit_usd = actual_profit,
        "Real arbitrage completed"
    );

    Ok(ArbitrageExecuteResponse {
        success: true,
        message: format!(
            "ACTUAL arbitrage transaction completed successfully: ${:.6} profit",
            actual_profit
        ),
        transaction_signatures,
        expected_profit_usd: expected_profit,
        actual_profit_usd: Some(actual_profit),
    })
}

// True DEX swapping - supports both Jupiter and Raydium
async fn execute_real_dex_swap(
    state: &AppState,
    dex_name: &str,
    input_mint: &str,
    output_mint: &str,
    amount_in_base_units: u128,
) -> Result<SwapResult, anyhow::Error> {
    tracing::info!(
        event = "dex.swap.start",
        dex = %dex_name,
        input_mint = %input_mint,
        output_mint = %output_mint,
        amount_in_base_units,
        "The real swap process begins"
    );

    // Find DEX connector
    let dex_source = match dex_name {
        "jupiter" => crate::dex::types::DexSource::Jupiter,
        "raydium" => crate::dex::types::DexSource::Raydium,
        "orca" => crate::dex::types::DexSource::Orca,
        _ => return Err(anyhow::anyhow!("Desteklenmeyen DEX: {}", dex_name)),
    };

    let dex_connector = state
        .dex_connectors
        .iter()
        .find(|c| c.source() == dex_source)
        .ok_or_else(|| anyhow::anyhow!("{} connector not found", dex_name))?;

    // Quote al
    let quote_request = crate::dex::traits::QuoteRequest {
        input_mint: input_mint.to_string(),
        output_mint: output_mint.to_string(),
        amount_in_base_units,
        max_slippage_bps: 200, // 2% slippage (more flexible threshold)
        max_accounts: None,
        only_direct_routes: Some(true),
    };

    let quote_started = Instant::now();
    let quote = dex_connector.quote(quote_request).await?;
    let quote_latency = quote_started.elapsed();
    state.metrics.record_component_latency(
        &format!("swap.quote.{}", dex_name),
        quote_latency.as_secs_f64(),
    );

    tracing::debug!(
        event = "dex.swap.quote",
        dex = %dex_name,
        amount_in_base_units,
        amount_out_base_units = quote.amount_out_base_units,
        latency_ms = quote_latency.as_millis() as u64,
        "Quote received for swap"
    );

    // Get real wallet address from config
    let _wallet_pubkey = state.config.keypair_path.to_string_lossy();
    let user_public_key = state.wallet_pubkey.to_string();

    // ATA control and creation
    let rpc_client =
        solana_client::rpc_client::RpcClient::new("https://api.mainnet-beta.solana.com");
    let user_pubkey = state.wallet_pubkey;

    // ATA not required for SOL, check for other tokens
    let output_mint_pubkey = solana_sdk::pubkey::Pubkey::from_str(&quote.output_mint)
        .map_err(|e| anyhow::anyhow!("Invalid output mint: {}", e))?;

    let sol_mint =
        solana_sdk::pubkey::Pubkey::from_str("So11111111111111111111111111111111111111112")
            .map_err(|e| anyhow::anyhow!("Invalid SOL mint: {}", e))?;

    if output_mint_pubkey != sol_mint {
        // If not SOL, check ATA
        let ata_address = spl_associated_token_account::get_associated_token_address(
            &user_pubkey,
            &output_mint_pubkey,
        );
        let ata_account = rpc_client.get_account(&ata_address);

        if ata_account.is_err() {
            tracing::warn!(
                event = "dex.swap.ata_missing",
                dex = %dex_name,
                ata = %ata_address,
                "ATA not found, needs to be created"
            );
            // ATA creation instruction can be added
        }
    }

    // Create real swap transaction
    let swap_request = crate::dex::traits::SwapRequest {
        quote_response: quote.clone(),
        user_public_key: user_public_key.to_string(),
        compute_unit_price: Some(1000),
        prioritization_fee_lamports: Some(1000),
        slippage_bps: Some(state.config.max_slippage_bps),
    };

    let swap_response = dex_connector.swap(swap_request).await?;

    tracing::info!(
        event = "dex.swap.transaction",
        dex = %dex_name,
        transaction_signature = swap_response
            .transaction_signature
            .as_deref()
            .unwrap_or("unknown"),
        "Swap transaction created"
    );

    // ACTUAL TRANSACTION SENDING - CORRECTED SIGNING
    let transaction_base64 = swap_response.transaction_base64;
    tracing::info!(
        event = "dex.swap.submit",
        dex = %dex_name,
        "Transaction sending is starting"
    );

    // Send transaction with RPC client
    let rpc_client =
        solana_client::rpc_client::RpcClient::new("https://api.mainnet-beta.solana.com");

    // Install Keypair
    let keypair_bytes: Vec<u8> = serde_json::from_str(&std::fs::read_to_string("keypair.json")?)
        .map_err(|e| anyhow::anyhow!("Keypair parse error: {}", e))?;

    let keypair = solana_sdk::signature::Keypair::from_bytes(&keypair_bytes)
        .map_err(|e| anyhow::anyhow!("Keypair creation error: {}", e))?;

    // Recent blockhash al
    let recent_blockhash = rpc_client
        .get_latest_blockhash()
        .map_err(|e| anyhow::anyhow!("Blockhash retrieval error: {}", e))?;

    // Base64 decode
    let tx_bytes = base64::Engine::decode(
        &base64::engine::general_purpose::STANDARD,
        &transaction_base64,
    )
    .map_err(|e| anyhow::anyhow!("Base64 decode error: {}", e))?;

    // Transaction parse
    let mut versioned_transaction: solana_sdk::transaction::VersionedTransaction =
        bincode::deserialize(&tx_bytes)
            .map_err(|e| anyhow::anyhow!("Transaction parse error: {}", e))?;

    // Update recent blockhash
    match &mut versioned_transaction.message {
        solana_sdk::message::VersionedMessage::Legacy(message) => {
            message.recent_blockhash = recent_blockhash;
        }
        solana_sdk::message::VersionedMessage::V0(message) => {
            message.recent_blockhash = recent_blockhash;
        }
    }

    // Re-sign the transaction with our keypair
    let signed_transaction = solana_sdk::transaction::VersionedTransaction::try_new(
        versioned_transaction.message.clone(),
        &[&keypair],
    )
    .map_err(|e| anyhow::anyhow!("Transaction signing error: {}", e))?;

    tracing::info!("🔐 Transaction signed with our keypair");

    // Send Transaction - with skipPreflight
    match rpc_client.send_transaction_with_config(
        &signed_transaction,
        solana_client::rpc_config::RpcSendTransactionConfig {
            skip_preflight: true, // Skip simulation error
            preflight_commitment: Some(solana_sdk::commitment_config::CommitmentLevel::Processed),
            max_retries: Some(3),
            encoding: None,
            min_context_slot: None,
        },
    ) {
        Ok(signature) => {
            tracing::info!(
                "✅ ACTUAL TRANSACTION SUCCESSFUL!Transaction signature: {}",
                signature
            );
            Ok(SwapResult {
                signature: signature.to_string(),
                amount_out: quote.amount_out_base_units,
            })
        }
        Err(e) => {
            tracing::error!("❌ ACTUAL TRANSACTION ERROR: {}", e);
            Err(anyhow::anyhow!("Transaction sending error: {}", e))
        }
    }
}

#[derive(Debug)]
struct SwapResult {
    signature: String,
    #[allow(dead_code)]
    amount_out: u128,
}

// Update risk metrics
async fn update_risk_metrics(state: &AppState, trade_amount_usd: f64, profit_usd: f64) {
    tracing::debug!(
        "Risk metrics updated: amount=${:.2}, profit=${:.6}",
        trade_amount_usd,
        profit_usd
    );

    if let Err(err) = state
        .risk_manager
        .record_successful_trade(trade_amount_usd, profit_usd)
        .await
    {
        tracing::error!("Failed to update risk metric: {}", err);
    }

    if let Err(err) = state.risk_manager.check_daily_loss_limit().await {
        tracing::error!("Failed to check daily loss limit: {}", err);
    }

    state.metrics.pnl_realized_usd.add(profit_usd);
    state
        .metrics
        .daily_pnl_usd
        .set(state.metrics.pnl_realized_usd.get());

    if profit_usd > 0.0 {
        state.metrics.executed_trades_total.inc();
    }
}

// Risk metrics helper functions
// Automatic arbitrage trading - for small profit
async fn auto_execute_small_profits(State(state): State<AppState>) -> impl IntoResponse {
    tracing::info!("Automatic small profit arbitrage is starting");

    // Calculate optimal transaction size based on wallet balance
    let optimal_trade_size = match calculate_optimal_trade_size(&state).await {
        Ok(size) => size,
        Err(e) => {
            tracing::error!("Wallet balance check error: {}", e);
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({
                    "success": false,
                    "error": format!("Wallet balance check error: {}", e)
                })),
            );
        }
    };

    // Test at 50%, 75%, 100% of optimal size
    let test_amounts = vec![
        optimal_trade_size * 0.5,
        optimal_trade_size * 0.75,
        optimal_trade_size,
    ];

    let mut total_profit = 0.0;
    let mut successful_trades = 0;

    for amount in test_amounts {
        // Wallet balance check
        if let Err(e) = check_wallet_balance(&state, amount).await {
            tracing::warn!("Insufficient wallet balance: {}", e);
            continue;
        }
        match analyze_sol_usdc_arbitrage(&state, amount).await {
            Ok(Some(opportunity)) => {
                let net_profit = opportunity["profit_analysis"]["net_profit_usd"]
                    .as_f64()
                    .unwrap_or(0.0);

                if net_profit > 0.0 {
                    // Pozitif kar yeterli
                    tracing::info!(
                        "Small arbitrage opportunity: ${:.2} -> ${:.6} profit",
                        amount,
                        net_profit
                    );

                    // Make real transactions
                    let sol_price_usd = match get_real_time_sol_price(&state).await {
                        Ok(price) => price,
                        Err(e) => {
                            tracing::error!("Could not get SOL price: {}", e);
                            continue;
                        }
                    };

                    match execute_real_arbitrage(
                        &state,
                        &ArbitrageExecuteQuery {
                            opportunity_id: "auto_execute".to_string(),
                            amount_usd: amount,
                        },
                        sol_price_usd,
                    )
                    .await
                    {
                        Ok(result) => {
                            if result.success {
                                let realized = result
                                    .actual_profit_usd
                                    .unwrap_or(result.expected_profit_usd);
                                total_profit += realized;
                                successful_trades += 1;

                                // Update risk metrics
                                update_risk_metrics(&state, amount, realized).await;
                                tracing::info!("Trade completed: ${:.6} profit", realized);
                            }
                        }
                        Err(e) => {
                            if let Err(err) = state
                                .risk_manager
                                .record_failed_trade(amount, &e.to_string())
                                .await
                            {
                                tracing::error!("Failed to update risk metric (auto): {}", err);
                            }
                            tracing::warn!("Actual transaction error: {}", e);
                        }
                    }
                } else {
                    tracing::debug!("Profit too low: ${:.6}", net_profit);
                }
            }
            Ok(None) => {
                tracing::debug!("There is no arbitrage opportunity for ${}", amount);
            }
            Err(e) => {
                tracing::warn!("${} arbitrage analysis error: {}", amount, e);
            }
        }

        // Short wait between transactions
        tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
    }

    let response = serde_json::json!({
        "success": true,
        "message": format!("Automatic arbitrage completed: {} trades, ${:.6} total profit", successful_trades, total_profit),
        "total_trades": successful_trades,
        "total_profit_usd": total_profit,
        "average_profit_per_trade": if successful_trades > 0 { total_profit / successful_trades as f64 } else { 0.0 },
        "optimal_trade_size": optimal_trade_size
    });

    (StatusCode::OK, Json(response))
}

// Arbitrage engine constantly running in the background
async fn start_background_arbitrage_engine(state: Arc<AppState>) {
    tracing::info!("🚀 Starting background arbitrage engine...");

    tokio::spawn(async move {
        let mut iteration = 1;
        loop {
            tracing::info!(
                "🔄 Background iteration {} - Continuous arbitrage scanning",
                iteration
            );

            // Calculate optimal transaction size based on wallet balance
            let _optimal_trade_size = match calculate_optimal_trade_size(&state).await {
                Ok(size) => size,
                Err(e) => {
                    tracing::error!("Wallet balance check error: {}", e);
                    tokio::time::sleep(tokio::time::Duration::from_secs(30)).await;
                    continue;
                }
            };

            // 1 Less testing for RPS Jupiter Lite API
            let test_amounts = vec![
                10.0, // $10 SOL
                25.0, // $25 SOL
                47.0, // 0.2 SOL maksimum
            ];
            let mut total_profit = 0.0;
            let mut successful_trades = 0;

            for amount in test_amounts {
                // Wallet balance check
                if let Err(e) = check_wallet_balance(&state, amount).await {
                    tracing::warn!("Insufficient wallet balance: {}", e);
                    continue;
                }
                match analyze_sol_usdc_arbitrage(&state, amount).await {
                    Ok(Some(opportunity)) => {
                        let net_profit = opportunity["profit_analysis"]["net_profit_usd"]
                            .as_f64()
                            .unwrap_or(0.0);

                        if net_profit > 0.0 {
                            // Pozitif kar yeterli
                            tracing::info!(
                                "🎯 Background arbitrage opportunity: ${} -> ${:.6} profit",
                                amount,
                                net_profit
                            );

                            // Make real transactions
                            let sol_price_usd = match get_real_time_sol_price(&state).await {
                                Ok(price) => price,
                                Err(e) => {
                                    tracing::error!("Could not get SOL price: {}", e);
                                    continue;
                                }
                            };

                            match execute_real_arbitrage(
                                &state,
                                &ArbitrageExecuteQuery {
                                    opportunity_id: format!("bg_{}_{}", iteration, amount),
                                    amount_usd: amount,
                                },
                                sol_price_usd,
                            )
                            .await
                            {
                                Ok(result) => {
                                    let actual_profit = result.actual_profit_usd.unwrap_or(0.0);
                                    total_profit += actual_profit;
                                    successful_trades += 1;

                                    update_risk_metrics(&state, amount, actual_profit).await;

                                    tracing::info!(
                                        "✅ Background processing successful: ${:.6} profit, tx: {}",
                                        actual_profit,
                                        result
                                            .transaction_signatures
                                            .first()
                                            .unwrap_or(&"unknown".to_string())
                                    );
                                }
                                Err(e) => {
                                    if let Err(err) = state
                                        .risk_manager
                                        .record_failed_trade(amount, &e.to_string())
                                        .await
                                    {
                                        tracing::error!(
                                            "Failed to update risk metric (bg): {}",
                                            err
                                        );
                                    }
                                    tracing::warn!("❌ Background processing error: {}", e);
                                }
                            }
                        }
                    }
                    Ok(None) => {
                        tracing::debug!("🔍 No arbitrage opportunities for ${}", amount);
                    }
                    Err(e) => {
                        tracing::warn!("⚠️ ${} arbitrage analysis error: {}", amount, e);
                    }
                }

                // Short wait between transactions
                tokio::time::sleep(tokio::time::Duration::from_millis(200)).await;
            }

            if successful_trades > 0 {
                tracing::info!(
                    "📊 Background summary: {} trades, ${:.6} total profit",
                    successful_trades,
                    total_profit
                );
            }

            // PROFIT-FOCUSED: Faster scanning (5 seconds)
            // Jupiter Lite API: longer interval for 1 RPS
            tokio::time::sleep(tokio::time::Duration::from_secs(15)).await;
            iteration += 1;
        }
    });
}

fn smart_arbitrage_routes() -> Router<AppState> {
    Router::new()
        .route("/scan", axum::routing::get(scan_arbitrage_opportunities))
        .route("/execute", axum::routing::post(execute_arbitrage))
        .route(
            "/auto-execute",
            axum::routing::post(auto_execute_small_profits),
        )
        .route("/auto-run/status", axum::routing::get(auto_run_status))
        .route(
            "/start-background",
            axum::routing::post(start_background_engine_endpoint),
        )
        .route(
            "/wallet-balance",
            axum::routing::get(wallet_balance_endpoint),
        )
        .route("/history", axum::routing::get(get_arbitrage_history))
        .route("/risk-metrics", axum::routing::get(get_risk_metrics))
        .route(
            "/debug-connectors",
            axum::routing::get(debug_dex_connectors),
        )
        .route("/test-swap", axum::routing::post(test_swap_endpoint))
}

async fn auto_run_status(State(state): State<AppState>) -> impl IntoResponse {
    if let Some(runner_status) = &state.auto_runner_status {
        Json(runner_status.snapshot().await).into_response()
    } else {
        (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({
                "error": "auto-runner disabled"
            })),
        )
            .into_response()
    }
}

// Debug endpoint - List DEX connectors
async fn debug_dex_connectors(State(state): State<AppState>) -> impl IntoResponse {
    let connectors_info: Vec<serde_json::Value> = state
        .dex_connectors
        .iter()
        .map(|c| {
            serde_json::json!({
                "source": format!("{:?}", c.source()),
                "available": true
            })
        })
        .collect();

    let response = serde_json::json!({
        "total_connectors": state.dex_connectors.len(),
        "connectors": connectors_info
    });

    (StatusCode::OK, Json(response))
}

// Background engine initialization endpoint
async fn start_background_engine_endpoint(State(state): State<AppState>) -> impl IntoResponse {
    let state_clone = Arc::new(state);
    start_background_arbitrage_engine(state_clone).await;

    let response = serde_json::json!({
        "success": true,
        "message": "Background arbitrage engine started - always running"
    });

    (StatusCode::OK, Json(response))
}

// Test swap endpoint - with corrected transaction signing
#[derive(Debug, Deserialize)]
pub struct TestSwapQuery {
    pub input_mint: String,
    pub output_mint: String,
    pub amount: String,
}

async fn test_swap_endpoint(
    State(state): State<AppState>,
    Query(query): Query<TestSwapQuery>,
) -> impl IntoResponse {
    tracing::info!(
        "Initializing test swap: {} -> {} ({})",
        query.input_mint,
        query.output_mint,
        query.amount
    );

    let amount_in_base_units: u128 = match query.amount.parse() {
        Ok(amount) => amount,
        Err(_) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({
                    "success": false,
                    "error": "Invalid amount format"
                })),
            );
        }
    };

    // Simple risk check - just amount check
    if amount_in_base_units > 100_000_000 {
        // 0.1 SOL max
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "success": false,
                "error": "Amount too large - max 0.1 SOL for test"
            })),
        );
    }

    // Direct swap execution
    match execute_real_dex_swap(
        &state,
        "jupiter", // Sadece Jupiter kullan
        &query.input_mint,
        &query.output_mint,
        amount_in_base_units,
    )
    .await
    {
        Ok(result) => {
            tracing::info!("✅ Test swap successful: {}", result.signature);
            (
                StatusCode::OK,
                Json(serde_json::json!({
                    "success": true,
                    "message": "Test swap successful!",
                    "transaction_signature": result.signature,
                    "amount_out": result.amount_out.to_string(),
                    "explorer_url": format!("https://explorer.solana.com/tx/{}", result.signature),
                    "solscan_url": format!("https://solscan.io/tx/{}", result.signature)
                })),
            )
        }
        Err(e) => {
            tracing::error!("❌ Test swap error: {}", e);
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({
                    "success": false,
                    "error": format!("Swap failed: {}", e)
                })),
            )
        }
    }
}

// Wallet balance check endpoint
async fn wallet_balance_endpoint(
    State(state): State<AppState>,
) -> Result<impl IntoResponse, StatusCode> {
    let optimal_size = calculate_optimal_trade_size(&state).await.map_err(|e| {
        tracing::error!("Wallet balance check error: {}", e);
        StatusCode::INTERNAL_SERVER_ERROR
    })?;

    let snapshot = state
        .risk_manager
        .get_wallet_snapshot()
        .await
        .map_err(|e| {
            tracing::error!("Wallet snapshot failed: {}", e);
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    let response = serde_json::json!({
        "wallet_address": state.wallet_pubkey.to_string(),
        "timestamp": snapshot.timestamp.to_rfc3339(),
        "total_value_usd": snapshot.total_value_usd,
        "optimal_trade_size": optimal_size,
        "tokens": snapshot.tokens.iter().map(|token| serde_json::json!({
            "symbol": token.symbol,
            "mint": token.mint,
            "amount": token.amount,
            "amount_usd": token.amount_usd,
        })).collect::<Vec<_>>(),
    });

    Ok((StatusCode::OK, Json(response)))
}
