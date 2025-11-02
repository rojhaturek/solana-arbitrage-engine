use std::{env, io, sync::Arc};

use anyhow::{anyhow, Result};
use solana_client::nonblocking::rpc_client::RpcClient as AsyncRpcClient;
use solana_client::rpc_client::RpcClient;
use solana_mevbot_rust::config::{AppConfig, ExecutionMode};
use solana_mevbot_rust::dex::jupiter::JupiterConnector;
use solana_mevbot_rust::dex::orca_clean::OrcaConnector;
use solana_mevbot_rust::dex::raydium_clean::RaydiumConnector;
use solana_mevbot_rust::dex::traits::DexConnector;
use solana_mevbot_rust::dex::types::DexSource;
use solana_mevbot_rust::executor::service::Executor;
use solana_mevbot_rust::metrics::Metrics;
use solana_mevbot_rust::mev::engine::{RouteCandidate, RouteType};
use solana_mevbot_rust::oracle::multi_source::MultiSourceOracle;
use solana_mevbot_rust::orchestrator::lifecycle::{LifecycleConfig, TradeLifecycleManager};
use solana_mevbot_rust::utils::rpc::HttpRpcPool;
use solana_sdk::signature::{read_keypair_file, Signer};
use tracing_subscriber::{fmt, EnvFilter};

#[tokio::main]
async fn main() -> Result<()> {
    let _ = fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .with_writer(io::stderr)
        .try_init();

    let args: Vec<String> = env::args().collect();
    let dex = args.get(1).map(|s| s.as_str()).unwrap_or("raydium");
    let mode = args
        .get(2)
        .map(|s| s.as_str())
        .map(|m| {
            if m.eq_ignore_ascii_case("live") {
                ExecutionMode::Live
            } else {
                ExecutionMode::Shadow
            }
        })
        .unwrap_or(ExecutionMode::Shadow);
    let amount_in: u128 = args
        .get(3)
        .and_then(|a| a.parse::<u128>().ok())
        .unwrap_or(1_000_000); // default 0.001 SOL

    let config = Arc::new(AppConfig::load()?);
    let metrics = Arc::new(Metrics::new()?);
    let rpc = Arc::new(HttpRpcPool::from_config(&config)?);

    let mut connectors: Vec<Arc<dyn DexConnector>> = Vec::new();
    connectors.push(Arc::new(RaydiumConnector::new(&config, metrics.clone())?));
    connectors.push(Arc::new(OrcaConnector::new(&config)?));
    connectors.push(Arc::new(JupiterConnector::new(&config)?));

    let rpc_endpoint = config
        .rpc_http_urls
        .first()
        .cloned()
        .unwrap_or_else(|| "https://api.mainnet-beta.solana.com".to_string());

    let async_rpc = Arc::new(AsyncRpcClient::new(rpc_endpoint.clone()));
    let blocking_rpc = Arc::new(RpcClient::new(rpc_endpoint));
    let price_oracle = Arc::new(MultiSourceOracle::new(&config, blocking_rpc));

    let lifecycle_config = LifecycleConfig::from_app_config(config.as_ref());
    let wallet_pubkey = read_keypair_file(&config.keypair_path)
        .map_err(|e| anyhow!("Failed to load keypair: {}", e))?
        .pubkey();

    let lifecycle_manager = Arc::new(
        TradeLifecycleManager::new(
            lifecycle_config,
            async_rpc,
            price_oracle,
            None,
            wallet_pubkey,
            metrics.clone(),
        )
        .await?,
    );

    let executor = Executor::new(
        metrics,
        config.clone(),
        rpc,
        connectors,
        Some(lifecycle_manager),
    );

    let (dex_source, default_input, default_output) = match dex.to_lowercase().as_str() {
        "orca" => (
            DexSource::Orca,
            "So11111111111111111111111111111111111111112",
            "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",
        ),
        "raydium" => (
            DexSource::Raydium,
            "So11111111111111111111111111111111111111112",
            "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",
        ),
        other => {
            eprintln!("Unsupported dex '{}', choose raydium|orca", other);
            std::process::exit(1);
        }
    };

    let input_mint = args
        .get(4)
        .cloned()
        .unwrap_or_else(|| default_input.to_string());
    let output_mint = args
        .get(5)
        .cloned()
        .unwrap_or_else(|| default_output.to_string());

    let route = RouteCandidate {
        path: vec![input_mint.clone(), output_mint.clone()],
        amount_in,
        expected_out: 0,
        total_price_impact_bps: 0,
        total_fees_bps: 0,
        source_chain: vec![dex_source],
        estimated_pnl_usd: 0.0,
        route_type: RouteType::Direct,
    };

    println!(
        "Executing {:?} {:?} swap {} -> {} for amount_in={} base units",
        dex_source, mode, input_mint, output_mint, amount_in
    );
    let outcome = executor.execute(&route, mode).await?;
    if let Some(pnl) = outcome.realized_pnl_usd {
        println!(
            "Execution finished successfully (realized PnL = {:.6} USD)",
            pnl
        );
    } else {
        println!("Execution finished successfully (simulation mode)");
    }
    if !outcome.signatures.is_empty() {
        println!("Signatures: {}", outcome.signatures.join(","));
    }
    Ok(())
}
