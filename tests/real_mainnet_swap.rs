#![forbid(unsafe_code)]

use std::sync::Arc;

use anyhow::Result;
use solana_mevbot_rust::{
    dex::{metadata::TokenMetadataCache, types::DexSource},
    mev::engine::RouteConstraints,
};

#[path = "support.rs"]
mod support;
use support::{build_engine, test_decimals, MockDex, MockRpcClient, SOL_MINT, USDC_MINT};

#[tokio::test]
async fn token_metadata_cache_normalizes_amounts() -> Result<()> {
    let decimals = test_decimals();
    let rpc = Arc::new(MockRpcClient::new(decimals.clone()));
    let cache = TokenMetadataCache::new(rpc);

    let normalized = cache.normalize_amount(USDC_MINT, 1_500_000).await?;
    assert!((normalized - 1.5).abs() < f64::EPSILON);

    let restored = cache.from_normalized(USDC_MINT, 2.25).await?;
    assert_eq!(restored, 2_250_000);
    Ok(())
}

#[tokio::test]
async fn engine_filters_negative_pnl_routes() -> Result<()> {
    let decimals = test_decimals();
    let losing = Arc::new(
        MockDex::new(DexSource::Jupiter, decimals.clone()).with_rate(SOL_MINT, USDC_MINT, 80.0),
    );
    let engine = build_engine(vec![losing])?;

    let constraints = RouteConstraints {
        max_slippage_bps: 200,
        max_price_impact_bps: 1_000,
        min_pnl_usd: 0.0,
        max_accounts: Some(16),
        only_direct_routes: Some(true),
    };

    let routes = engine
        .find_best_routes(SOL_MINT, USDC_MINT, 1_000_000_000, constraints)
        .await?;

    assert!(routes.is_empty());
    Ok(())
}
