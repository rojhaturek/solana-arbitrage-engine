#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{anyhow, Result};
use async_trait::async_trait;
use chrono::Utc;
use solana_client::rpc_client::RpcClient;
use solana_mevbot_rust::dex::traits::DexConnector;
use solana_mevbot_rust::dex::types::DexSource;
use solana_mevbot_rust::mev::risk_manager::{RiskManager, RiskManagerConfig, RiskManagerInit};
use solana_mevbot_rust::mev::smart_arbitrage_engine::{
    ArbitrageStrategy, PriceOracleFacade, SmartArbitrageEngine,
};
use solana_mevbot_rust::oracle::multi_source::{
    PairPriceReport, PriceSourceKind, SourcePrice, TokenPriceSnapshot,
};
use solana_mevbot_rust::oracle::token_registry::TokenRegistry;
use solana_mevbot_rust::oracle::types::AsyncPriceOracle;
use solana_sdk::pubkey::Pubkey;

#[path = "support.rs"]
mod support;
use support::{MockDex, SOL_MINT, USDC_MINT};

fn default_prices() -> HashMap<String, f64> {
    HashMap::from([(SOL_MINT.to_string(), 100.0), (USDC_MINT.to_string(), 1.0)])
}

#[derive(Clone)]
struct StubOracle {
    registry: TokenRegistry,
    prices: HashMap<String, f64>,
}

impl StubOracle {
    fn new_with_prices(prices: HashMap<String, f64>) -> Self {
        let registry = TokenRegistry::new(1_000);
        Self { registry, prices }
    }

    fn new() -> Self {
        Self::new_with_prices(default_prices())
    }

    fn price(&self, mint: &str) -> Result<f64> {
        if let Some(price) = self.prices.get(mint) {
            return Ok(*price);
        }
        if let Some(meta) = self.registry.get(mint) {
            if meta.is_stable() {
                return Ok(1.0);
            }
        }
        Err(anyhow!("price missing for {mint}"))
    }

    fn snapshot(&self, mint: &str) -> Result<TokenPriceSnapshot> {
        let meta = self
            .registry
            .get(mint)
            .ok_or_else(|| anyhow!("metadata missing for {}", mint))?;
        let price = self.price(mint)?;
        Ok(TokenPriceSnapshot {
            mint: meta.mint.clone(),
            symbol: meta.symbol.clone(),
            reference_price: price,
            sources: vec![SourcePrice {
                source: PriceSourceKind::Jupiter,
                price,
                confidence: Some(0.95),
                publish_time_unix: Some(Utc::now().timestamp()),
                context_slot: None,
            }],
        })
    }
}

#[async_trait]
impl AsyncPriceOracle for StubOracle {
    async fn get_usd_price_async(&self, mint: &str) -> Result<f64> {
        self.price(mint)
    }

    async fn get_usd_price_with_fallback(&self, mint: &str) -> Result<f64> {
        self.price(mint)
    }

    async fn get_price_confidence(&self, _mint: &str) -> Result<f64> {
        Ok(0.95)
    }
}

#[async_trait]
impl PriceOracleFacade for StubOracle {
    fn token_registry(&self) -> &TokenRegistry {
        &self.registry
    }

    async fn evaluate_pair_price(
        &self,
        base_mint: &str,
        quote_mint: &str,
        dex_price: f64,
    ) -> Result<PairPriceReport> {
        let base = self.snapshot(base_mint)?;
        let quote = self.snapshot(quote_mint)?;
        let reference_price = base.reference_price / quote.reference_price;
        let deviation = if reference_price.abs() <= f64::EPSILON {
            0.0
        } else {
            ((dex_price - reference_price) / reference_price) * 10_000.0
        };
        let threshold = self.registry.max_price_deviation_bps;
        Ok(PairPriceReport {
            base,
            quote,
            reference_price,
            dex_price,
            deviation_bps: deviation,
            threshold_bps: threshold,
            within_threshold: deviation.abs() <= threshold as f64,
        })
    }
}

async fn build_risk_manager<P>(
    config: RiskManagerConfig,
    oracle: Arc<P>,
) -> Result<Arc<RiskManager>>
where
    P: AsyncPriceOracle + Send + Sync + 'static,
{
    let rpc = Arc::new(RpcClient::new("http://localhost:8899".to_string()));
    let path = std::env::temp_dir().join(format!(
        "smart_engine_integration_{}.json",
        Utc::now().timestamp_nanos_opt().unwrap_or(0)
    ));
    let oracle_trait: Arc<dyn AsyncPriceOracle> = oracle.clone();
    let init = RiskManagerInit {
        config,
        wallet_pubkey: Pubkey::default(),
        rpc_client: rpc,
        price_oracle: oracle_trait,
        state_path: path,
    };
    Ok(Arc::new(RiskManager::new(init).await?))
}

async fn build_test_harness() -> Result<(
    Vec<Arc<dyn DexConnector>>,
    Arc<StubOracle>,
    Arc<RiskManager>,
)> {
    let oracle = Arc::new(StubOracle::new());
    let mut config = RiskManagerConfig::default();
    config.tracked_tokens = Vec::new();
    config.max_consecutive_errors = 5;
    let risk_manager = build_risk_manager(config, oracle.clone()).await?;

    let decimals = support::test_decimals();
    let raydium = Arc::new(
        MockDex::new(DexSource::Raydium, decimals.clone())
            .with_rate(USDC_MINT, SOL_MINT, 0.0105)
            .with_rate(SOL_MINT, USDC_MINT, 95.0),
    );
    let orca = Arc::new(
        MockDex::new(DexSource::Orca, decimals.clone())
            .with_rate(USDC_MINT, SOL_MINT, 0.0095)
            .with_rate(SOL_MINT, USDC_MINT, 104.0),
    );
    let connectors: Vec<Arc<dyn DexConnector>> = vec![raydium, orca];
    Ok((connectors, oracle, risk_manager))
}

#[tokio::test]
async fn cross_dex_route_prefers_best_spread() -> Result<()> {
    let (connectors, oracle, risk_manager) = build_test_harness().await?;

    let engine = SmartArbitrageEngine::new(connectors, 0.5, 100, risk_manager, oracle);
    let opportunities = engine
        .scan_opportunities(&[(USDC_MINT.to_string(), SOL_MINT.to_string())], 100.0)
        .await?;

    let cross = opportunities
        .iter()
        .find(|opp| matches!(opp.strategy, ArbitrageStrategy::CrossDex { .. }))
        .expect("cross dex opportunity");

    match &cross.strategy {
        ArbitrageStrategy::CrossDex { buy_dex, sell_dex } => {
            assert_eq!(buy_dex, "raydium");
            assert_eq!(sell_dex, "orca");
        }
        _ => unreachable!(),
    }

    assert!(cross.profit_analysis.net_profit_usd > 0.0);
    assert!(cross.risk_assessment.approved);
    assert!(cross.confidence_score > 0.7);
    Ok(())
}

#[tokio::test]
async fn risk_circuit_breaker_blocks_new_opportunities() -> Result<()> {
    let (connectors, oracle, risk_manager) = build_test_harness().await?;
    let engine = SmartArbitrageEngine::new(connectors, 0.5, 100, risk_manager.clone(), oracle);

    // Baseline: opportunity exists when risk limits are healthy
    let base = engine
        .scan_opportunities(&[(USDC_MINT.to_string(), SOL_MINT.to_string())], 100.0)
        .await?;
    assert!(!base.is_empty());

    // Trigger consecutive error breaker
    let metrics = risk_manager.get_risk_metrics().await?;
    for _ in 0..metrics.max_consecutive_errors {
        risk_manager
            .record_failed_trade(50.0, "forced_error")
            .await?;
    }
    assert!(risk_manager.is_circuit_breaker_active().await);

    let blocked = engine
        .scan_opportunities(&[(USDC_MINT.to_string(), SOL_MINT.to_string())], 100.0)
        .await?;
    assert!(blocked.is_empty());

    // Reset breaker and trigger daily loss stop
    risk_manager.deactivate_circuit_breaker().await?;
    risk_manager.reset_daily_pnl().await?;
    let limits = risk_manager.get_risk_metrics().await?;
    risk_manager
        .record_successful_trade(500.0, -limits.max_daily_loss_usd - 10.0)
        .await?;
    risk_manager.check_daily_loss_limit().await?;
    assert!(risk_manager.is_circuit_breaker_active().await);

    let blocked_loss = engine
        .scan_opportunities(&[(USDC_MINT.to_string(), SOL_MINT.to_string())], 100.0)
        .await?;
    assert!(blocked_loss.is_empty());

    Ok(())
}

#[tokio::test]
#[ignore = "Requires mainnet RPC, API access, and funded keypair"]
async fn mainnet_smoke_test_executes_scan() -> Result<()> {
    use solana_mevbot_rust::config::AppConfig;
    use solana_mevbot_rust::dex::{
        orca_clean::OrcaConnector, raydium_clean::RaydiumConnector, traits::DexConnector,
    };
    use solana_mevbot_rust::metrics::Metrics;
    use solana_mevbot_rust::oracle::multi_source::MultiSourceOracle;

    let config = Arc::new(AppConfig::load()?);
    let metrics = Arc::new(Metrics::new()?);
    let rpc = Arc::new(RpcClient::new(
        config
            .rpc_http_urls
            .first()
            .cloned()
            .ok_or_else(|| anyhow!("rpc_http_urls is empty"))?,
    ));

    let price_oracle = Arc::new(MultiSourceOracle::new(&config, rpc.clone()));
    let raydium = Arc::new(RaydiumConnector::new(&config, metrics.clone())?);
    let orca = Arc::new(OrcaConnector::new(&config)?);

    let risk_config = RiskManagerConfig {
        tracked_tokens: Vec::new(),
        ..RiskManagerConfig::default()
    };
    let risk_manager = build_risk_manager(risk_config, price_oracle.clone()).await?;

    let connectors: Vec<Arc<dyn DexConnector>> = vec![raydium, orca];

    let engine = SmartArbitrageEngine::new(
        connectors,
        config.min_pnl_usd,
        config.max_slippage_bps,
        risk_manager,
        price_oracle,
    );

    let _ = engine
        .scan_opportunities(&[(USDC_MINT.to_string(), SOL_MINT.to_string())], 10.0)
        .await?;
    Ok(())
}
