#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{anyhow, Result};
use async_trait::async_trait;
use solana_mevbot_rust::{
    dex::{
        metadata::TokenMetadataCache,
        traits::{DexConnector, QuoteRequest, QuoteResponse, SwapRequest, SwapResponse},
        types::DexSource,
    },
    metrics::Metrics,
    mev::engine::ArbitrageEngine,
    oracle::PriceOracle,
    utils::rpc::{RpcClient, SimulationResult},
};

pub const SOL_MINT: &str = "So11111111111111111111111111111111111111112";
pub const USDC_MINT: &str = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v";
pub const USDT_MINT: &str = "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB";

#[derive(Clone)]
pub struct MockDex {
    source: DexSource,
    rates: HashMap<(String, String), f64>,
    decimals: Arc<HashMap<String, u8>>,
    price_impact_bps: u32,
    fees_bps: u32,
}

#[allow(dead_code)]
impl MockDex {
    pub fn new(source: DexSource, decimals: Arc<HashMap<String, u8>>) -> Self {
        Self {
            source,
            rates: HashMap::new(),
            decimals,
            price_impact_bps: 15,
            fees_bps: 10,
        }
    }

    pub fn with_rate(mut self, input: &str, output: &str, rate: f64) -> Self {
        self.rates
            .insert((input.to_string(), output.to_string()), rate);
        self
    }
}

#[async_trait]
impl DexConnector for MockDex {
    fn source(&self) -> DexSource {
        self.source
    }

    async fn quote(&self, req: QuoteRequest) -> Result<QuoteResponse> {
        let key = (req.input_mint.clone(), req.output_mint.clone());
        let rate = self.rates.get(&key).ok_or_else(|| {
            anyhow!(
                "unsupported pair: {} -> {}",
                req.input_mint,
                req.output_mint
            )
        })?;

        let decimals_in = *self
            .decimals
            .get(&req.input_mint)
            .ok_or_else(|| anyhow!("missing decimals for {}", req.input_mint))?;
        let decimals_out = *self
            .decimals
            .get(&req.output_mint)
            .ok_or_else(|| anyhow!("missing decimals for {}", req.output_mint))?;

        let amount_in = req.amount_in_base_units as f64 / 10f64.powi(decimals_in as i32);
        let amount_out = amount_in * rate;
        let amount_out_base_units = (amount_out * 10f64.powi(decimals_out as i32)).round() as u128;

        Ok(QuoteResponse {
            input_mint: req.input_mint,
            output_mint: req.output_mint,
            amount_in_base_units: req.amount_in_base_units,
            amount_out_base_units,
            price_impact_bps: self.price_impact_bps,
            fees_total_bps: self.fees_bps,
            source: self.source,
            route_plan: None,
        })
    }

    async fn swap(&self, _req: SwapRequest) -> Result<SwapResponse> {
        Err(anyhow!("swap not supported in mock"))
    }
}

#[derive(Clone)]
pub struct MockRpcClient {
    decimals: Arc<HashMap<String, u8>>,
}

impl MockRpcClient {
    pub fn new(decimals: Arc<HashMap<String, u8>>) -> Self {
        Self { decimals }
    }
}

#[async_trait]
impl RpcClient for MockRpcClient {
    async fn get_latest_blockhash(&self) -> Result<String> {
        Err(anyhow!("not implemented"))
    }

    async fn get_account_info(&self, account: &str) -> Result<serde_json::Value> {
        let decimals = self
            .decimals
            .get(account)
            .ok_or_else(|| anyhow!("unknown account: {}", account))?;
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
        Err(anyhow!("not implemented"))
    }

    async fn simulate_transaction(&self, _tx_base64: &str) -> Result<SimulationResult> {
        Ok(SimulationResult {
            success: true,
            error: None,
            compute_units_consumed: 0,
            logs: vec![],
        })
    }

    async fn send_transaction_race(&self, _tx_base64: &str) -> Result<String> {
        Err(anyhow!("not implemented"))
    }

    async fn send_transaction_with_fresh_blockhash(&self, _tx_base64: &str) -> Result<String> {
        Err(anyhow!("not implemented"))
    }
}

pub fn test_decimals() -> Arc<HashMap<String, u8>> {
    Arc::new(HashMap::from([
        (SOL_MINT.to_string(), 9u8),
        (USDC_MINT.to_string(), 6u8),
        (USDT_MINT.to_string(), 6u8),
    ]))
}

#[allow(dead_code)]
pub fn build_engine(connectors: Vec<Arc<dyn DexConnector>>) -> Result<ArbitrageEngine> {
    let (engine, _) = build_engine_with_metrics(connectors)?;
    Ok(engine)
}

pub fn build_engine_with_metrics(
    connectors: Vec<Arc<dyn DexConnector>>,
) -> Result<(ArbitrageEngine, Arc<Metrics>)> {
    let decimals = test_decimals();
    let rpc = Arc::new(MockRpcClient::new(decimals.clone()));
    let token_cache = Arc::new(TokenMetadataCache::new(rpc));
    let metrics = Arc::new(Metrics::new()?);
    let oracle: Arc<dyn PriceOracle> = Arc::new(MockPriceOracle);
    let engine = ArbitrageEngine::new(connectors, metrics.clone(), token_cache, oracle);
    engine.configure_routes(
        &[
            format!("{}-{}", USDC_MINT, SOL_MINT),
            format!("{}-{}", SOL_MINT, USDC_MINT),
            format!("{}-{}", USDC_MINT, USDT_MINT),
            format!("{}-{}", USDT_MINT, USDC_MINT),
        ],
        3,
        150,
    )?;
    Ok((engine, metrics))
}

struct MockPriceOracle;

impl PriceOracle for MockPriceOracle {
    fn get_usd_price(&self, mint: &str) -> Result<f64> {
        match mint {
            SOL_MINT => Ok(100.0),
            USDC_MINT | USDT_MINT => Ok(1.0),
            _ if mint.eq_ignore_ascii_case("SOL") => Ok(100.0),
            _ if mint.eq_ignore_ascii_case("USDC") || mint.eq_ignore_ascii_case("USDT") => Ok(1.0),
            _ => Ok(1.0),
        }
    }
}
