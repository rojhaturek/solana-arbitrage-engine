#![forbid(unsafe_code)]

use std::sync::Arc;

use anyhow::Result;
use solana_mevbot_rust::{
    dex::types::DexSource,
    mev::engine::{RouteConstraints, RouteType},
};

#[path = "support.rs"]
mod support;
use support::{build_engine, test_decimals, MockDex, SOL_MINT, USDC_MINT, USDT_MINT};

#[tokio::test]
async fn direct_route_prefers_highest_pnl() -> Result<()> {
    let decimals = test_decimals();
    let good = Arc::new(
        MockDex::new(DexSource::Jupiter, decimals.clone()).with_rate(SOL_MINT, USDC_MINT, 105.0),
    );
    let bad = Arc::new(
        MockDex::new(DexSource::Raydium, decimals.clone()).with_rate(SOL_MINT, USDC_MINT, 95.0),
    );
    let engine = build_engine(vec![good, bad])?;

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

    assert_eq!(routes.len(), 1);
    let best = &routes[0];
    assert_eq!(best.source_chain, vec![DexSource::Jupiter]);
    assert!(best.estimated_pnl_usd > 0.0);
    Ok(())
}

#[tokio::test]
async fn two_hop_route_identifies_profitable_cycle() -> Result<()> {
    let decimals = test_decimals();
    let sol_to_usdc = Arc::new(
        MockDex::new(DexSource::Jupiter, decimals.clone()).with_rate(SOL_MINT, USDC_MINT, 105.0),
    );
    let usdc_to_usdt = Arc::new(
        MockDex::new(DexSource::Orca, decimals.clone()).with_rate(USDC_MINT, USDT_MINT, 1.01),
    );
    let engine = build_engine(vec![sol_to_usdc, usdc_to_usdt])?;

    let constraints = RouteConstraints {
        max_slippage_bps: 200,
        max_price_impact_bps: 1_000,
        min_pnl_usd: 1.0,
        max_accounts: Some(16),
        only_direct_routes: None,
    };

    let routes = engine
        .find_best_routes(SOL_MINT, USDT_MINT, 1_000_000_000, constraints)
        .await?;

    assert!(!routes.is_empty());
    let best = &routes[0];
    assert_eq!(best.source_chain, vec![DexSource::Jupiter, DexSource::Orca]);
    assert!(matches!(best.route_type, RouteType::TwoHop { .. }));
    assert!(best.estimated_pnl_usd > 1.0);
    Ok(())
}

#[tokio::test]
async fn two_hop_route_returns_to_origin_asset() -> Result<()> {
    let decimals = test_decimals();
    let usdc_to_sol = Arc::new(
        MockDex::new(DexSource::Jupiter, decimals.clone()).with_rate(USDC_MINT, SOL_MINT, 0.0105),
    );
    let sol_to_usdc = Arc::new(
        MockDex::new(DexSource::Raydium, decimals.clone()).with_rate(SOL_MINT, USDC_MINT, 110.0),
    );
    let engine = build_engine(vec![usdc_to_sol, sol_to_usdc])?;

    let constraints = RouteConstraints {
        max_slippage_bps: 200,
        max_price_impact_bps: 1_000,
        min_pnl_usd: 0.5,
        max_accounts: Some(16),
        only_direct_routes: None,
    };

    let amount_in = 100_000_000u128; // 100 USDC
    let routes = engine
        .find_best_routes(USDC_MINT, USDC_MINT, amount_in, constraints)
        .await?;

    assert!(!routes.is_empty());
    let best = &routes[0];
    assert!(matches!(best.route_type, RouteType::TwoHop { .. }));
    assert_eq!(
        best.path,
        vec![
            USDC_MINT.to_string(),
            SOL_MINT.to_string(),
            USDC_MINT.to_string()
        ]
    );
    assert!(best.estimated_pnl_usd > 0.5);
    Ok(())
}
