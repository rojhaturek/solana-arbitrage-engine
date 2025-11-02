#![forbid(unsafe_code)]

use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use governor::{
    clock::DefaultClock,
    state::{InMemoryState, NotKeyed},
    Quota, RateLimiter,
};
use moka::sync::Cache;
use rand::{thread_rng, Rng};
use reqwest::{header::RETRY_AFTER, Client, StatusCode};
use tokio::time::sleep;
use tracing::{debug, warn};

use super::traits::{DexConnector, QuoteRequest, QuoteResponse, SwapRequest, SwapResponse};
use super::types::{
    DexSource, JupiterErrorResponse, JupiterQuoteRaw, JupiterSwapRequest, JupiterSwapResponse,
    PrioritizationFeeLamports, PriorityLevelWithMaxLamports,
};
use crate::config::AppConfig;

#[derive(Clone)]
pub struct JupiterConnector {
    client: Client,
    base_url: String,
    quote_endpoints: Vec<String>,
    #[allow(dead_code)]
    api_key: Option<String>, // Optional Ultra API key (currently unused)
    limiter: Arc<RateLimiter<NotKeyed, InMemoryState, DefaultClock>>,
    cache: Cache<String, QuoteResponse>,
    retry_attempts: u32,
    retry_base_delay: Duration,
    retry_max_delay: Duration,
}

impl JupiterConnector {
    pub fn new(cfg: &AppConfig) -> Result<Self> {
        let client = Client::builder()
            .timeout(Duration::from_secs(5))
            .user_agent("solana-arbitrage-engine/0.2 (jupiter)")
            .build()?;

        let max_rps = cfg.jup.max_rps.max(1);
        let burst = cfg.jup.rate_limit_burst.max(1);
        let per_second = NonZeroU32::new(max_rps).unwrap_or_else(|| NonZeroU32::new(1).unwrap());
        let burst_nz = NonZeroU32::new(burst).unwrap_or(per_second);
        let quota = Quota::per_second(per_second).allow_burst(burst_nz);
        let limiter = Arc::new(RateLimiter::direct(quota));

        let cache = Cache::builder()
            .time_to_live(Duration::from_secs(30))
            .max_capacity(10_000)
            .build();
        let base_url = cfg.jup.base_url.trim_end_matches('/').to_string();
        let quote_endpoints = if cfg.jup.quote_endpoints.is_empty() {
            vec!["/v6/quote".to_string()]
        } else {
            cfg.jup
                .quote_endpoints
                .iter()
                .map(|endpoint| {
                    if endpoint.is_empty() {
                        "/v6/quote".to_string()
                    } else if endpoint.starts_with('/') {
                        endpoint.clone()
                    } else {
                        format!("/{}", endpoint)
                    }
                })
                .collect()
        };

        let retry_attempts = cfg.jup.retry_attempts.max(1);
        let base_backoff_ms = cfg.jup.retry_backoff_ms.max(100);
        let max_backoff_ms = cfg.jup.retry_backoff_max_ms.max(base_backoff_ms);
        let retry_base_delay = Duration::from_millis(base_backoff_ms);
        let retry_max_delay = Duration::from_millis(max_backoff_ms);

        Ok(Self {
            client,
            base_url,
            quote_endpoints,
            api_key: cfg.jup.api_key.clone(), // Ultra API key
            limiter,
            cache,
            retry_attempts,
            retry_base_delay,
            retry_max_delay,
        })
    }

    async fn get_with_retry(&self, url: &str, operation: &str) -> Result<reqwest::Response> {
        let mut attempt: u32 = 0;
        let mut delay = self.retry_base_delay;

        loop {
            self.limiter.until_ready().await;
            debug!(operation = %operation, attempt, url = %url, "Jupiter GET denemesi");

            match self.client.get(url).send().await {
                Ok(resp) => {
                    if resp.status().is_success() {
                        return Ok(resp);
                    }

                    let status = resp.status();
                    let retry_after = self.retry_after_from_headers(&resp);
                    let body = resp.text().await.unwrap_or_default();

                    if attempt >= self.retry_attempts || !self.should_retry_status(status) {
                        return Err(anyhow!(
                            "Jupiter {} request HTTP {}:{}",
                            operation,
                            status,
                            body
                        ));
                    }

                    attempt += 1;
                    let sleep_duration = self.compute_sleep_duration(delay, retry_after);
                    warn!(
                        operation = %operation,
                        attempt,
                        status = %status,
                        sleep_ms = sleep_duration.as_millis(),
                        "Jupiter {} retry ediliyor",
                        operation
                    );
                    sleep(sleep_duration).await;
                    delay = self.increase_delay(delay);
                }
                Err(err) => {
                    if attempt >= self.retry_attempts {
                        return Err(err).context(format!("Jupiter {} request failed", operation));
                    }

                    attempt += 1;
                    let sleep_duration = self.compute_sleep_duration(delay, None);
                    warn!(
                        operation = %operation,
                        attempt,
                        error = %err,
                        sleep_ms = sleep_duration.as_millis(),
                        "Jupiter {} network error, will try again",
                        operation
                    );
                    sleep(sleep_duration).await;
                    delay = self.increase_delay(delay);
                }
            }
        }
    }

    fn retry_after_from_headers(&self, resp: &reqwest::Response) -> Option<Duration> {
        resp.headers()
            .get(RETRY_AFTER)
            .and_then(|value| value.to_str().ok())
            .and_then(|raw| raw.parse::<u64>().ok())
            .map(Duration::from_secs)
            .map(|duration| duration.min(self.retry_max_delay))
    }

    fn should_retry_status(&self, status: StatusCode) -> bool {
        status == StatusCode::TOO_MANY_REQUESTS
            || status == StatusCode::REQUEST_TIMEOUT
            || status.is_server_error()
            || status.as_u16() == 499
    }

    fn compute_sleep_duration(&self, base: Duration, retry_after: Option<Duration>) -> Duration {
        if let Some(explicit) = retry_after {
            return explicit;
        }

        let base_ms = base.as_millis().max(1) as u64;
        let jitter_bound = (base_ms / 2).max(1);
        let jitter = thread_rng().gen_range(0..=jitter_bound);
        let total_ms = base_ms.saturating_add(jitter);
        let clamped_ms = total_ms.min(self.retry_max_delay.as_millis() as u64);
        Duration::from_millis(clamped_ms)
    }

    fn increase_delay(&self, current: Duration) -> Duration {
        let current_ms = current.as_millis();
        let next_ms = current_ms
            .saturating_mul(2)
            .min(self.retry_max_delay.as_millis());
        Duration::from_millis(next_ms as u64)
    }
}

fn priority_level_for(lamports: u64) -> String {
    match lamports {
        0..=5_000 => "medium",
        5_001..=25_000 => "high",
        _ => "veryHigh",
    }
    .to_string()
}

#[async_trait]
impl DexConnector for JupiterConnector {
    fn source(&self) -> DexSource {
        DexSource::Jupiter
    }

    async fn quote(&self, req: QuoteRequest) -> Result<QuoteResponse> {
        let cache_key = format!(
            "{}:{}:{}:{}:{:?}:{:?}",
            self.base_url,
            req.input_mint,
            req.output_mint,
            req.amount_in_base_units,
            req.max_accounts,
            req.only_direct_routes
        );
        if let Some(v) = self.cache.get(&cache_key) {
            return Ok(v.clone());
        }

        let max_accounts = req.max_accounts.unwrap_or(64);
        let only_direct = req.only_direct_routes.unwrap_or(false);

        let mut last_error: Option<anyhow::Error> = None;
        for endpoint in &self.quote_endpoints {
            let url = format!(
                "{}{}?inputMint={}&outputMint={}&amount={}&slippageBps={}&maxAccounts={}&onlyDirectRoutes={}",
                self.base_url,
                endpoint,
                req.input_mint,
                req.output_mint,
                req.amount_in_base_units,
                req.max_slippage_bps,
                max_accounts,
                only_direct
            );
            match self.get_with_retry(&url, "quote").await {
                Ok(resp) => {
                    let body = resp
                        .text()
                        .await
                        .context("Jupiter quote response could not be read")?;

                    match serde_json::from_str::<JupiterQuoteRaw>(&body) {
                        Ok(raw) => {
                            let amount_out_base_units: u128 = raw.out_amount.parse().unwrap_or(0);
                            let price_impact_bps =
                                (raw.price_impact_pct.parse::<f64>().unwrap_or(0.0) * 10_000.0)
                                    as u32;
                            let fees_total_bps = if let Some(platform_fee) = &raw.platform_fee {
                                platform_fee.amount.parse::<u32>().unwrap_or(0)
                            } else {
                                0
                            };
                            let out = QuoteResponse {
                                input_mint: raw.input_mint.clone(),
                                output_mint: raw.output_mint.clone(),
                                amount_in_base_units: raw.in_amount.parse().unwrap_or(0),
                                amount_out_base_units,
                                price_impact_bps,
                                fees_total_bps,
                                source: DexSource::Jupiter,
                                route_plan: Some(raw.route_plan.clone()),
                            };
                            self.cache.insert(cache_key.clone(), out.clone());
                            return Ok(out);
                        }
                        Err(parse_err) => {
                            if let Ok(err_resp) =
                                serde_json::from_str::<JupiterErrorResponse>(&body)
                            {
                                let err_code =
                                    err_resp.error_code.unwrap_or_else(|| "UNKNOWN".to_string());
                                let err_msg =
                                    err_resp.message.unwrap_or_else(|| err_resp.error.clone());
                                warn!(
                                    endpoint = %endpoint,
                                    error_code = %err_code,
                                    error = %err_msg,
                                    "Jupiter quote error response received"
                                );
                                last_error = Some(anyhow!(
                                    "Jupiter quote error [{}]: {}",
                                    err_code,
                                    err_msg
                                ));
                            } else {
                                warn!(
                                    endpoint = %endpoint,
                                    error = %parse_err,
                                    body = %body,
                                    "Jupiter quote parse edilemedi"
                                );
                                last_error = Some(anyhow!(
                                    "Jupiter quote json parse failed: {}",
                                    parse_err
                                ));
                            }
                        }
                    }
                }
                Err(err) => {
                    warn!(endpoint = %endpoint, error = %err, "Jupiter quote attempt failed");
                    last_error = Some(err);
                }
            }
        }
        Err(last_error.unwrap_or_else(|| anyhow!("Jupiter quote fails")))
    }

    async fn swap(&self, req: SwapRequest) -> Result<SwapResponse> {
        let quote_response = &req.quote_response;
        let route_plan = quote_response.route_plan.clone().unwrap_or_default();
        let slippage_bps = req.slippage_bps.unwrap_or(1_000);

        let jupiter_quote = JupiterQuoteRaw {
            input_mint: quote_response.input_mint.clone(),
            in_amount: quote_response.amount_in_base_units.to_string(),
            output_mint: quote_response.output_mint.clone(),
            out_amount: quote_response.amount_out_base_units.to_string(),
            other_amount_threshold: Some(quote_response.amount_out_base_units.to_string()),
            swap_mode: Some("ExactIn".to_string()),
            slippage_bps: Some(slippage_bps),
            platform_fee: None,
            price_impact_pct: (quote_response.price_impact_bps as f64 / 10_000.0).to_string(),
            route_plan,
            context_slot: Some(0),
            time_taken: Some(0.0),
            swap_usd_value: Some("0".to_string()),
            simpler_route_used: Some(false),
            most_reliable_amms_quote_report: None,
        };

        let prioritization_fee = req.prioritization_fee_lamports.and_then(|lamports| {
            if lamports == 0 {
                None
            } else {
                Some(PrioritizationFeeLamports {
                    priority_level_with_max_lamports: PriorityLevelWithMaxLamports {
                        max_lamports: lamports,
                        priority_level: priority_level_for(lamports),
                    },
                })
            }
        });

        let swap_req_template = JupiterSwapRequest {
            quote_response: jupiter_quote,
            user_public_key: req.user_public_key,
            wrap_and_unwrap_sol: Some(true),
            use_shared_accounts: Some(false),
            fee_account: None,
            tracking_account: None,
            prioritization_fee_lamports: prioritization_fee,
            dynamic_compute_unit_limit: Some(true),
        };

        let url = format!("{}/swap", self.base_url);
        let mut attempt: u32 = 0;
        let max_retries = self.retry_attempts;
        let mut delay = self.retry_base_delay;
        let mut use_shared_accounts = false;
        let mut shared_accounts_required_retry_attempted = false;
        let mut shared_accounts_not_supported_retry_attempted = false;

        loop {
            self.limiter.until_ready().await;

            let mut swap_req = swap_req_template.clone();
            swap_req.use_shared_accounts = Some(use_shared_accounts);

            debug!(attempt, use_shared_accounts, "Jupiter swap denemesi");

            match self.client.post(&url).json(&swap_req).send().await {
                Ok(resp) => {
                    if resp.status().is_success() {
                        let swap_resp: JupiterSwapResponse =
                            resp.json().await.context("Jupiter swap json parse")?;
                        return Ok(SwapResponse {
                            transaction_base64: swap_resp.swap_transaction.clone(),
                            signature: Some("jupiter_swap_pending".to_string()),
                            transaction_signature: Some("jupiter_swap_pending".to_string()),
                        });
                    }

                    let status = resp.status();
                    let retry_after = self.retry_after_from_headers(&resp);
                    let body = resp.text().await.unwrap_or_default();
                    let body_lower = body.to_ascii_lowercase();

                    if !shared_accounts_required_retry_attempted
                        && (body_lower.contains("shared accounts required")
                            || body_lower.contains("requires shared accounts"))
                    {
                        warn!(
                            "Jupiter requires shared accounts, accounts shared as fallback will be enabled"
                        );
                        use_shared_accounts = true;
                        shared_accounts_required_retry_attempted = true;
                        shared_accounts_not_supported_retry_attempted = false;
                        attempt = 0;
                        delay = self.retry_base_delay;
                        continue;
                    }

                    if use_shared_accounts
                        && !shared_accounts_not_supported_retry_attempted
                        && (body_lower.contains("shared accounts unsupported")
                            || body_lower.contains("not supported with shared accounts"))
                    {
                        warn!(
                            "Jupiter does not support shared accounts, will try again with user accounts"
                        );
                        use_shared_accounts = false;
                        shared_accounts_not_supported_retry_attempted = true;
                        attempt = 0;
                        delay = self.retry_base_delay;
                        continue;
                    }

                    if attempt >= max_retries || !self.should_retry_status(status) {
                        return Err(anyhow!("Jupiter swap failed: {} - {}", status, body));
                    }

                    attempt += 1;
                    let sleep_duration = self.compute_sleep_duration(delay, retry_after);
                    warn!(
                        attempt,
                        status = %status,
                        sleep_ms = sleep_duration.as_millis(),
                        "Jupiter swap retry ediliyor"
                    );
                    sleep(sleep_duration).await;
                    delay = self.increase_delay(delay);
                }
                Err(err) => {
                    if attempt >= max_retries {
                        return Err(err).context("Jupiter swap request err");
                    }

                    attempt += 1;
                    let sleep_duration = self.compute_sleep_duration(delay, None);
                    warn!(
                        attempt,
                        error = %err,
                        sleep_ms = sleep_duration.as_millis(),
                        "Jupiter swap network error, will try again"
                    );
                    sleep(sleep_duration).await;
                    delay = self.increase_delay(delay);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn parse_jup_quote() {
        let raw = JupiterQuoteRaw {
            input_mint: "in".to_string(),
            in_amount: "100".to_string(),
            output_mint: "out".to_string(),
            out_amount: "123456789".to_string(),
            other_amount_threshold: Some("0".to_string()),
            swap_mode: Some("ExactIn".to_string()),
            slippage_bps: Some(100),
            platform_fee: None,
            price_impact_pct: "0.0123".to_string(),
            route_plan: Vec::new(),
            context_slot: Some(0),
            time_taken: Some(0.0),
            swap_usd_value: Some("0".to_string()),
            simpler_route_used: Some(false),
            most_reliable_amms_quote_report: None,
        };
        assert_eq!(raw.out_amount, "123456789");
        assert_eq!(raw.price_impact_pct, "0.0123");
    }
}
