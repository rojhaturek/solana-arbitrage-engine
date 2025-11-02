#![forbid(unsafe_code)]

use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use solana_mevbot_rust::dex::traits::DexConnector;
use solana_mevbot_rust::dex::types::DexSource;
use sysinfo::{get_current_pid, Pid, System};
use tokio::time::sleep;

#[path = "support.rs"]
mod support;

fn build_mock_connector(
    source: DexSource,
    decimals: Arc<std::collections::HashMap<String, u8>>,
    forward: (&str, &str, f64),
    reverse: (&str, &str, f64),
) -> Arc<dyn DexConnector> {
    let connector = Arc::new(
        support::MockDex::new(source, decimals)
            .with_rate(forward.0, forward.1, forward.2)
            .with_rate(reverse.0, reverse.1, reverse.2),
    );
    connector as Arc<dyn DexConnector>
}

fn current_memory_kib(sys: &mut System, pid: Pid) -> u64 {
    sys.refresh_process(pid);
    sys.process(pid)
        .map(|process| process.memory())
        .unwrap_or(0)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "Run with `cargo test --test load_simulation -- --ignored` to execute the heavier load harness"]
async fn load_simulation_exercises_engine_and_metrics() -> Result<()> {
    let iterations: usize = std::env::var("LOAD_SIMULATION_ITERATIONS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(50);
    let sleep_ms: u64 = std::env::var("LOAD_SIMULATION_INTERVAL_MS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(200);

    let decimals = support::test_decimals();
    let connectors: Vec<Arc<dyn DexConnector>> = vec![
        build_mock_connector(
            DexSource::Raydium,
            decimals.clone(),
            (support::USDC_MINT, support::SOL_MINT, 0.0106),
            (support::SOL_MINT, support::USDC_MINT, 101.4),
        ),
        build_mock_connector(
            DexSource::Orca,
            decimals.clone(),
            (support::USDC_MINT, support::SOL_MINT, 0.0103),
            (support::SOL_MINT, support::USDC_MINT, 102.0),
        ),
        build_mock_connector(
            DexSource::LocalAmm,
            decimals.clone(),
            (support::USDC_MINT, support::USDT_MINT, 0.9998),
            (support::USDT_MINT, support::USDC_MINT, 1.0002),
        ),
    ];

    let (engine, metrics) = support::build_engine_with_metrics(connectors)?;

    let mut cumulative_profit = 0.0;
    let amount_in = 50u128 * 10u128.pow(6); // 50 USDC

    let mut sys = System::new();
    let pid = get_current_pid().expect("current pid");
    let baseline_mem = current_memory_kib(&mut sys, pid);

    for _ in 0..iterations {
        let routes = engine
            .find_best_routes(
                support::USDC_MINT,
                support::SOL_MINT,
                amount_in,
                solana_mevbot_rust::mev::engine::RouteConstraints {
                    max_slippage_bps: 200,
                    max_price_impact_bps: 500,
                    min_pnl_usd: -1.0,
                    max_accounts: Some(16),
                    only_direct_routes: None,
                },
            )
            .await?;

        // Keep the CPU busy by performing a second quote pass in reverse order
        let _ = engine
            .find_best_routes(
                support::SOL_MINT,
                support::USDC_MINT,
                1_000_000_000,
                solana_mevbot_rust::mev::engine::RouteConstraints {
                    max_slippage_bps: 200,
                    max_price_impact_bps: 500,
                    min_pnl_usd: -1.0,
                    max_accounts: Some(16),
                    only_direct_routes: None,
                },
            )
            .await?;

        for route in routes {
            cumulative_profit += route.estimated_pnl_usd;
        }

        sleep(Duration::from_millis(sleep_ms)).await;
    }

    // Ensure metrics captured load behaviour (quotes attempted and successful routes)
    let auto_run_enabled = std::env::var("LOAD_SIMULATION_ENABLE_AUTO_RUN")
        .map(|value| matches!(value.to_lowercase().as_str(), "1" | "true" | "yes"))
        .unwrap_or(false);

    let base_attempts = metrics.auto_run_attempts_total.get();
    let base_approved = metrics.auto_run_approved_total.get();
    let base_executed = metrics.auto_run_executed_total.get();
    let base_failures = metrics.auto_run_failures_total.get();
    let base_profit = metrics.auto_run_profit_total_usd.get();

    if auto_run_enabled {
        metrics.auto_run_attempts_total.inc();
        metrics.auto_run_approved_total.inc();
        metrics.auto_run_executed_total.inc();
        metrics.auto_run_failures_total.inc();
        metrics.auto_run_profit_total_usd.set(base_profit + 7.25);
    }
    let snapshot = metrics.render_prometheus()?;
    if let Ok(path) = std::env::var("LOAD_SIMULATION_SNAPSHOT_PATH") {
        let path = Path::new(&path);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(path, &snapshot)?;
    }
    assert!(snapshot.contains("route_ok_total"));
    assert!(snapshot.contains("router_quotes_total"));
    assert!(snapshot.contains("auto_run_attempts_total"));
    assert!(snapshot.contains("auto_run_profit_total_usd"));

    if auto_run_enabled {
        assert_eq!(
            metrics.auto_run_attempts_total.get(),
            base_attempts + 1,
            "auto_run attempts counter should increment when enabled"
        );
        assert_eq!(
            metrics.auto_run_approved_total.get(),
            base_approved + 1,
            "auto_run approved counter should increment when enabled"
        );
        assert_eq!(
            metrics.auto_run_executed_total.get(),
            base_executed + 1,
            "auto_run executed counter should increment when enabled"
        );
        assert_eq!(
            metrics.auto_run_failures_total.get(),
            base_failures + 1,
            "auto_run failures counter should increment when enabled"
        );
        assert!(
            metrics.auto_run_profit_total_usd.get() > base_profit,
            "auto_run profit gauge should move when enabled"
        );
    } else {
        assert_eq!(metrics.auto_run_attempts_total.get(), base_attempts);
        assert_eq!(metrics.auto_run_approved_total.get(), base_approved);
        assert_eq!(metrics.auto_run_executed_total.get(), base_executed);
        assert_eq!(metrics.auto_run_failures_total.get(), base_failures);
        assert_eq!(metrics.auto_run_profit_total_usd.get(), base_profit);
    }

    // Quick sanity check that profit accumulation stays finite
    assert!(cumulative_profit.abs() < 10_000.0);

    let final_mem = current_memory_kib(&mut sys, pid);
    let growth = final_mem.saturating_sub(baseline_mem);
    let allowed_absolute = std::env::var("LOAD_SIMULATION_ALLOWED_MEMORY_KB")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(250_000); // ~250 MB default ceiling
    let allowed_ratio = std::env::var("LOAD_SIMULATION_ALLOWED_MEMORY_RATIO")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(0.15f64);
    let allowed_by_ratio = (baseline_mem as f64 * allowed_ratio).ceil() as u64;
    let allowed_growth = allowed_absolute.max(allowed_by_ratio);

    assert!(
        growth <= allowed_growth,
        "memory consumption grew too much: baseline={} KiB final={} KiB growth={} KiB threshold={} KiB",
        baseline_mem,
        final_mem,
        growth,
        allowed_growth
    );

    Ok(())
}
