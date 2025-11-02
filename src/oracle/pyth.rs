#![forbid(unsafe_code)]

use anyhow::{anyhow, Context, Result};
use chrono::Utc;
use solana_client::rpc_client::RpcClient;
use solana_sdk::clock::Clock;
use tracing::{debug, warn};

use crate::config::app::OraclePrimarySource;
use crate::config::AppConfig;
use crate::oracle::jupiter::JupiterOracle;
use crate::oracle::token_registry::{TokenMetadata, TokenRegistry};
use crate::oracle::types::PriceOracle;

const DEFAULT_RPC_URL: &str = "https://api.mainnet-beta.solana.com";

pub struct PythOracle {
    rpc_client: RpcClient,
    token_registry: TokenRegistry,
    fallback: Option<JupiterOracle>,
}

impl Default for PythOracle {
    fn default() -> Self {
        Self::new()
    }
}

impl PythOracle {
    pub fn new() -> Self {
        Self {
            rpc_client: RpcClient::new(DEFAULT_RPC_URL.to_string()),
            token_registry: TokenRegistry::default(),
            fallback: None,
        }
    }

    pub fn from_config(config: &AppConfig) -> Self {
        let rpc_url = config
            .rpc_http_urls
            .first()
            .cloned()
            .unwrap_or_else(|| DEFAULT_RPC_URL.to_string());

        let fallback = if config.oracle_primary_source() == OraclePrimarySource::Pyth {
            Some(JupiterOracle::from_config(config))
        } else {
            None
        };

        Self {
            rpc_client: RpcClient::new(rpc_url),
            token_registry: TokenRegistry::from_config(config),
            fallback,
        }
    }

    fn read_pyth_price(&self, metadata: &TokenMetadata) -> Result<f64> {
        let price_account = metadata
            .pyth_price_account
            .ok_or_else(|| anyhow!("Pyth price account is not defined for {}", metadata.symbol))?;

        let mut account = self
            .rpc_client
            .get_account(&price_account)
            .with_context(|| format!("Could not get Pyth account: {}", price_account))?;

        let price_feed = pyth_sdk_solana::state::SolanaPriceAccount::account_to_feed(
            &price_account,
            &mut account,
        )
        .map_err(|err| anyhow!("Could not parse Pyth account: {}", err))?;

        let now = load_chain_timestamp(&self.rpc_client)?;
        let stale = super::multi_source::DEFAULT_PRICE_STALENESS_SECS;
        let price = price_feed
            .get_price_no_older_than(now, stale)
            .ok_or_else(|| anyhow!("Pyth price is out of date"))?;

        let reference_price = price.price as f64 * 10f64.powi(price.expo);
        debug!(
            symbol = %metadata.symbol,
            price = reference_price,
            "Pyth price (synchronous) received"
        );

        Ok(reference_price)
    }
}

fn load_chain_timestamp(rpc_client: &RpcClient) -> Result<i64> {
    match rpc_client.get_account(&solana_sdk::sysvar::clock::ID) {
        Ok(clock_account) => {
            let clock: Clock = bincode::deserialize(&clock_account.data)
                .context("Clock sysvar parse edilemedi")?;
            Ok(clock.unix_timestamp)
        }
        Err(err) => {
            warn!(error = %err, "Failed to get clock sysvar, we use local time");
            Ok(Utc::now().timestamp())
        }
    }
}

impl PriceOracle for PythOracle {
    fn get_usd_price(&self, mint: &str) -> Result<f64> {
        let metadata = self
            .token_registry
            .get(mint)
            .cloned()
            .ok_or_else(|| anyhow!("Desteklenmeyen token: {}", mint))?;

        if metadata.is_stable() {
            return Ok(1.0);
        }

        match self.read_pyth_price(&metadata) {
            Ok(price) => Ok(price),
            Err(err) => {
                warn!(
                    symbol = %metadata.symbol,
                    error = %err,
                    "Pyth price could not be received, fallback will be tried"
                );
                if let Some(fallback) = &self.fallback {
                    match fallback.get_usd_price(mint) {
                        Ok(price) => {
                            debug!(
                                symbol = %metadata.symbol,
                                "Fallback Jupiter price received successfully"
                            );
                            return Ok(price);
                        }
                        Err(fallback_err) => {
                            warn!(
                                symbol = %metadata.symbol,
                                error = %fallback_err,
                                "Fallback Jupiter price could not be obtained"
                            );
                        }
                    }
                }
                Err(err)
            }
        }
    }
}
