#![forbid(unsafe_code)]

use anyhow::{anyhow, Context, Result};
use reqwest::blocking::Client;
use reqwest::StatusCode;
use std::time::Duration;
use tokio::runtime::Handle;
use tokio::task;
use tracing::{debug, warn};

use crate::config::AppConfig;
use crate::oracle::multi_source::normalize_jupiter_quote_urls;
use crate::oracle::token_registry::{TokenMetadata, TokenRegistry};
use crate::oracle::types::PriceOracle;

const USDC_MINT: &str = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v";
const USDC_DECIMALS: u8 = 6;

pub struct JupiterOracle {
    client: Client,
    token_registry: TokenRegistry,
    quote_urls: Vec<String>,
    api_key: Option<String>,
}

impl JupiterOracle {
    pub fn from_config(config: &AppConfig) -> Self {
        let build_client = || {
            Client::builder()
                .timeout(Duration::from_secs(10))
                .build()
                .expect("HTTP client could not be created")
        };

        let client = match Handle::try_current() {
            Ok(_) => task::block_in_place(build_client),
            Err(_) => build_client(),
        };

        let quote_urls = normalize_jupiter_quote_urls(config);
        let token_registry = TokenRegistry::from_config(config);
        let api_key = config.jup.api_key.clone();

        Self {
            client,
            token_registry,
            quote_urls,
            api_key,
        }
    }

    fn compute_unit_amount(metadata: &TokenMetadata) -> Result<u128> {
        let decimals = metadata.decimals() as u32;
        10u128
            .checked_pow(decimals)
            .ok_or_else(|| anyhow!("Token decimal value is too large: {}", decimals))
    }

    fn build_quote_url(&self, base: &str, metadata: &TokenMetadata) -> Result<String> {
        let amount = Self::compute_unit_amount(metadata)?;
        Ok(format!(
            "{}?inputMint={}&outputMint={}&amount={}&slippageBps=0",
            base, metadata.mint, USDC_MINT, amount
        ))
    }

    fn request_price(&self, url: &str) -> Result<f64> {
        let mut request = self
            .client
            .get(url)
            .header("accept", "application/json")
            .header("user-agent", "solana-arbitrage-engine/1.0");

        if let Some(ref key) = self.api_key {
            request = request.header("x-api-key", key);
        }

        let response = request
            .send()
            .map_err(|err| anyhow!("Jupiter price request failed: {err}"))?;

        if response.status() != StatusCode::OK {
            return Err(anyhow!(
                "Jupiter returned unexpected status code: {}",
                response.status()
            ));
        }

        let body = response
            .text()
            .map_err(|err| anyhow!("Failed to read Jupiter response: {err}"))?;

        Self::parse_price_from_response(&body)
    }

    fn parse_price_from_response(body: &str) -> Result<f64> {
        let payload: serde_json::Value =
            serde_json::from_str(body).context("Jupiter response JSON could not be parsed")?;

        let out_amount = payload
            .get("outAmount")
            .and_then(|value| value.as_str())
            .ok_or_else(|| anyhow!("OutAmount field not found in Jupiter response"))?;

        let out_amount: f64 = out_amount
            .parse::<f64>()
            .with_context(|| format!("outAmount could not be converted to number: {out_amount}"))?;

        let price = out_amount / 10f64.powi(USDC_DECIMALS as i32);
        Ok(price)
    }
}

impl PriceOracle for JupiterOracle {
    fn get_usd_price(&self, mint: &str) -> Result<f64> {
        let metadata = self
            .token_registry
            .get(mint)
            .cloned()
            .ok_or_else(|| anyhow!("Desteklenmeyen token: {mint}"))?;

        if metadata.is_stable() {
            return Ok(1.0);
        }

        if self.quote_urls.is_empty() {
            return Err(anyhow!("Jupiter quote endpoint is not defined"));
        }

        let mut last_error: Option<anyhow::Error> = None;
        for base in &self.quote_urls {
            match self
                .build_quote_url(base, &metadata)
                .and_then(|url| self.request_price(&url))
            {
                Ok(price) => {
                    debug!(
                        symbol = %metadata.symbol,
                        mint = %metadata.mint,
                        price,
                        "Jupiter price received"
                    );
                    return Ok(price);
                }
                Err(err) => {
                    warn!(
                        symbol = %metadata.symbol,
                        mint = %metadata.mint,
                        error = %err,
                        endpoint = %base,
                        "Jupiter price could not be obtained"
                    );
                    last_error = Some(err);
                }
            }
        }

        Err(last_error.unwrap_or_else(|| anyhow!("Jupiter price could not be obtained")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_quote_response() {
        let json = "{\"outAmount\":\"210700156\"}";
        let price = JupiterOracle::parse_price_from_response(json).unwrap();
        assert!((price - 210.700156).abs() < 1e-6);
    }

    #[test]
    fn missing_out_amount_returns_error() {
        let json = "{\"foo\":\"bar\"}";
        let err = JupiterOracle::parse_price_from_response(json).unwrap_err();
        assert!(format!("{err}").contains("outAmount"));
    }
}
