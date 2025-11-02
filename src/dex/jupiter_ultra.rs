#![forbid(unsafe_code)]

use std::sync::Arc;
use std::time::Duration;
use std::collections::HashMap;

use anyhow::{Context, Result};
use async_trait::async_trait;
use governor::{Quota, RateLimiter, clock::DefaultClock, state::{InMemoryState, NotKeyed}};
use moka::sync::Cache;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use tracing::{debug, warn};

use super::traits::{DexConnector, QuoteRequest, QuoteResponse, SwapRequest, SwapResponse};
use super::types::DexSource;

/// Jupiter Ultra API connector - 5 RPS, API key required
#[derive(Clone)]
pub struct JupiterUltraConnector {
    client: Client,
    base_url: String,
    api_key: String,
    limiter: Arc<RateLimiter<NotKeyed, InMemoryState, DefaultClock>>,
    cache: Cache<String, QuoteResponse>,
}

#[derive(Debug, Deserialize)]
struct UltraOrderResponse {
    order_id: String,
    input_amount: String,
    output_amount: String,
    price_impact_pct: Option<f64>,
    fees_total_bps: u16,
    swap_transaction: String, // Base64 encoded transaction
}

#[derive(Debug, Serialize)]
struct UltraOrderRequest {
    input_mint: String,
    output_mint: String,
    amount: String,
    slippage_bps: u16,
}

#[derive(Debug, Serialize)]
struct UltraExecuteRequest {
    order_id: String,
    user_public_key: String,
}

#[derive(Debug, Deserialize)]
struct UltraExecuteResponse {
    transaction_id: String,
    status: String,
    input_amount: String,
    output_amount: String,
}

impl JupiterUltraConnector {
    pub fn new(api_key: String) -> Result<Self> {
        let client = Client::builder()
            .timeout(Duration::from_secs(10))
            .build()?;
        
        // Ultra API: 5 RPS base rate limit
        let limiter = Arc::new(RateLimiter::direct(
            Quota::per_second(std::num::NonZeroU32::new(5).unwrap())
        ));
        
        let cache = Cache::builder()
            .time_to_live(Duration::from_secs(5)) // Ultra is real-time, shorter cache
            .max_capacity(5_000)
            .build();

        Ok(Self {
            client,
            base_url: "https://api.jup.ag/ultra".to_string(),
            api_key,
            limiter,
            cache,
        })
    }

    /// Ultra API order endpoint - get quote
    async fn get_order(&self, req: &QuoteRequest) -> Result<UltraOrderResponse> {
        self.limiter.until_ready().await;

        let ultra_req = UltraOrderRequest {
            input_mint: req.input_mint.clone(),
            output_mint: req.output_mint.clone(),
            amount: req.amount_in_base_units.to_string(),
            slippage_bps: req.max_slippage_bps,
        };

        let url = format!("{}/v1/order", self.base_url);
        
        let response = self.client
            .post(&url)
            .header("x-api-key", &self.api_key)
            .header("Content-Type", "application/json")
            .json(&ultra_req)
            .send()
            .await
            .context("Ultra API order request failed")?;

        if !response.status().is_success() {
            let status = response.status();
            let text = response.text().await.unwrap_or_default();
            return Err(anyhow::anyhow!("Ultra API error {}: {}", status, text));
        }

        let ultra_response: UltraOrderResponse = response.json().await
            .context("Failed to parse Ultra order response")?;

        debug!("Ultra order response: order_id={}, output_amount={}", 
               ultra_response.order_id, ultra_response.output_amount);

        Ok(ultra_response)
    }
}

#[async_trait]
impl DexConnector for JupiterUltraConnector {
    fn source(&self) -> DexSource { 
        DexSource::Jupiter 
    }

    async fn quote(&self, req: QuoteRequest) -> Result<QuoteResponse> {
        let cache_key = format!("ultra:{}:{}:{}:{}", 
            req.input_mint, req.output_mint, req.amount_in_base_units, req.max_slippage_bps);
        
        if let Some(cached) = self.cache.get(&cache_key) {
            return Ok(cached.clone());
        }

        let ultra_order = self.get_order(&req).await?;

        let quote_response = QuoteResponse {
            amount_in_base_units: req.amount_in_base_units,
            amount_out_base_units: ultra_order.output_amount.parse()
                .context("Failed to parse Ultra output amount")?,
            price_impact_bps: ultra_order.price_impact_pct
                .map(|p| (p * 10000.0) as u16)
                .unwrap_or(0),
            fees_total_bps: ultra_order.fees_total_bps,
            route_plan: vec![], // Ultra handles routing internally
            swap_transaction: Some(ultra_order.swap_transaction),
            other_amount_threshold: None,
        };

        self.cache.insert(cache_key, quote_response.clone());
        Ok(quote_response)
    }

    async fn swap(&self, req: SwapRequest) -> Result<SwapResponse> {
        // Ultra API executes swaps in an order → execute flow
        // Fetch the order first
        let quote_req = QuoteRequest {
            input_mint: req.input_mint.clone(),
            output_mint: req.output_mint.clone(),
            amount_in_base_units: req.amount_in_base_units,
            max_slippage_bps: req.max_slippage_bps,
            max_accounts: None,
            only_direct_routes: Some(true),
        };

        let ultra_order = self.get_order(&quote_req).await?;

        // Execute order
        self.limiter.until_ready().await;

        let execute_req = UltraExecuteRequest {
            order_id: ultra_order.order_id.clone(),
            user_public_key: req.user_public_key.clone(),
        };

        let url = format!("{}/v1/execute", self.base_url);
        
        let response = self.client
            .post(&url)
            .header("x-api-key", &self.api_key)
            .header("Content-Type", "application/json")
            .json(&execute_req)
            .send()
            .await
            .context("Ultra API execute request failed")?;

        if !response.status().is_success() {
            let status = response.status();
            let text = response.text().await.unwrap_or_default();
            return Err(anyhow::anyhow!("Ultra API execute error {}: {}", status, text));
        }

        let execute_response: UltraExecuteResponse = response.json().await
            .context("Failed to parse Ultra execute response")?;

        Ok(SwapResponse {
            transaction_signature: execute_response.transaction_id,
            amount_in_base_units: execute_response.input_amount.parse().unwrap_or(0),
            amount_out_base_units: execute_response.output_amount.parse().unwrap_or(0),
            success: execute_response.status == "success",
            quote: QuoteResponse {
                amount_in_base_units: req.amount_in_base_units,
                amount_out_base_units: ultra_order.output_amount.parse().unwrap_or(0),
                price_impact_bps: ultra_order.price_impact_bps,
                fees_total_bps: ultra_order.fees_total_bps,
                route_plan: vec![],
                swap_transaction: Some(ultra_order.swap_transaction),
                other_amount_threshold: None,
            },
        })
    }
}

