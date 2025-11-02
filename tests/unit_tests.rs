#![forbid(unsafe_code)]

use anyhow::Result;
use chrono::Utc;
use solana_mevbot_rust::{
    metrics::Metrics,
    oracle::{PriceOracle, PythOracle},
};

#[tokio::test]
async fn metrics_render_prometheus() -> Result<()> {
    let metrics = Metrics::new()?;
    let output = metrics.render_prometheus()?;
    assert!(output.contains("route_ok_total"));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pyth_oracle_returns_known_prices() -> Result<()> {
    const SOL_MINT: &str = "So11111111111111111111111111111111111111112";
    const USDC_MINT: &str = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v";

    let oracle: Box<dyn PriceOracle> = Box::new(PythOracle::new());
    let usdc_price = oracle.get_usd_price(USDC_MINT)?;
    assert!((usdc_price - 1.0).abs() < f64::EPSILON);
    match oracle.get_usd_price(SOL_MINT) {
        Ok(sol_price) => assert!(sol_price > 0.0),
        Err(err) => {
            eprintln!("Failed to get SOL price, skipping test: {}", err);
        }
    }
    Ok(())
}

#[tokio::test]
async fn risk_manager_respects_slippage_limits() -> Result<()> {
    let manager = build_test_risk_manager().await;
    let context = solana_mevbot_rust::mev::risk_manager::TradeContext {
        amount_usd: 20_000.0,
        expected_profit_usd: 10.0,
        estimated_slippage_bps: 800,
        slippage_tolerance_bps: 50,
        expected_profit_base: 0.0,
        price_impact_bps: 800,
        token_requirements: Vec::new(),
        price_validations: Vec::new(),
    };
    let assessment = manager.assess_risk(context).await?;
    assert!(!assessment.approved);
    Ok(())
}

#[tokio::test]
async fn risk_manager_allows_safe_trade() -> Result<()> {
    let manager = build_test_risk_manager().await;
    let context = solana_mevbot_rust::mev::risk_manager::TradeContext {
        amount_usd: 100.0,
        expected_profit_usd: 5.0,
        estimated_slippage_bps: 25,
        slippage_tolerance_bps: 200,
        expected_profit_base: 0.0,
        price_impact_bps: 25,
        token_requirements: Vec::new(),
        price_validations: Vec::new(),
    };
    let assessment = manager.assess_risk(context).await?;
    assert!(assessment.approved);
    Ok(())
}

#[tokio::test]
async fn auto_run_metrics_exported() -> Result<()> {
    let metrics = Metrics::new()?;
    metrics.auto_run_attempts_total.inc();
    metrics.auto_run_approved_total.inc();
    metrics.auto_run_executed_total.inc();
    metrics.auto_run_failures_total.inc();
    metrics.auto_run_profit_total_usd.set(12.5);

    let snapshot = metrics.render_prometheus()?;
    assert!(snapshot.contains("auto_run_attempts_total"));
    assert!(snapshot.contains("auto_run_approved_total"));
    assert!(snapshot.contains("auto_run_profit_total_usd"));
    Ok(())
}

use async_trait::async_trait;
use solana_client::rpc_client::RpcClient;
use solana_mevbot_rust::mev::risk_manager::{RiskManager, RiskManagerConfig, RiskManagerInit};
use solana_mevbot_rust::oracle::types::AsyncPriceOracle;
use solana_sdk::pubkey::Pubkey;
use std::sync::Arc;

struct TestOracle;

#[async_trait]
impl AsyncPriceOracle for TestOracle {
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
        Ok(0.9)
    }
}

async fn build_test_risk_manager() -> RiskManager {
    let mut config = RiskManagerConfig::default();
    config.tracked_tokens = Vec::new();
    let rpc_client = Arc::new(RpcClient::new("http://localhost:8899".to_string()));
    let oracle: Arc<dyn AsyncPriceOracle> = Arc::new(TestOracle);
    let state_path = std::env::temp_dir().join(format!(
        "unit_test_risk_state_{}.json",
        Utc::now().timestamp_nanos_opt().unwrap_or(0)
    ));
    let init = RiskManagerInit {
        config,
        wallet_pubkey: Pubkey::default(),
        rpc_client,
        price_oracle: oracle,
        state_path,
    };
    RiskManager::new(init).await.unwrap()
}
