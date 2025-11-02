#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration as StdDuration, Instant};

use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use chrono::Utc;
use reqwest::Client;
use serde::Deserialize;
use serde_json::Value;
use solana_client::rpc_client::RpcClient;
use solana_sdk::clock::Clock;
use tokio::{sync::RwLock, task};
use tracing::{debug, info, warn};

use crate::config::AppConfig;
use crate::oracle::chainlink::load_latest_round;
use crate::oracle::token_registry::{TokenMetadata, TokenRegistry};
use crate::oracle::types::AsyncPriceOracle;
use crate::risk::{PriceFallbackReporter, PythFallbackReport};

const USDC_MINT: &str = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v";
pub(crate) const DEFAULT_PRICE_STALENESS_SECS: u64 = 120;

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

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum PriceSourceKind {
    Pyth,
    Jupiter,
    Chainlink,
}

#[derive(Clone, Debug, serde::Serialize)]
pub struct SourcePrice {
    pub source: PriceSourceKind,
    pub price: f64,
    pub confidence: Option<f64>,
    pub publish_time_unix: Option<i64>,
    pub context_slot: Option<u64>,
}

#[derive(Clone, Debug, serde::Serialize)]
pub struct TokenPriceSnapshot {
    pub mint: String,
    pub symbol: String,
    pub reference_price: f64,
    pub sources: Vec<SourcePrice>,
}

#[derive(Clone, Debug, serde::Serialize)]
pub struct PairPriceReport {
    pub base: TokenPriceSnapshot,
    pub quote: TokenPriceSnapshot,
    pub reference_price: f64,
    pub dex_price: f64,
    pub deviation_bps: f64,
    pub threshold_bps: u32,
    pub within_threshold: bool,
}

pub struct MultiSourceOracle {
    rpc_client: Arc<RpcClient>,
    http_client: Client,
    pub(crate) token_registry: TokenRegistry,
    jupiter_quote_urls: Vec<String>,
    jupiter_api_key: Option<String>,
    jupiter_cache: Arc<RwLock<HashMap<String, CachedJupiterPrice>>>,
    fallback_reporter: Arc<RwLock<Arc<dyn PriceFallbackReporter>>>,
}

struct CachedJupiterPrice {
    price: SourcePrice,
    fetched_at: Instant,
}

struct NoopFallbackReporter;

#[async_trait]
impl PriceFallbackReporter for NoopFallbackReporter {
    async fn report_pyth_fallback(&self, _report: PythFallbackReport) -> Result<()> {
        Ok(())
    }
}

const JUPITER_ORACLE_CACHE_TTL: StdDuration = StdDuration::from_secs(60);

impl MultiSourceOracle {
    pub fn new(config: &AppConfig, rpc_client: Arc<RpcClient>) -> Self {
        let http_client = Client::builder()
            .timeout(StdDuration::from_secs(10))
            .build()
            .expect("HTTP client could not be created");

        let jupiter_quote_urls = normalize_jupiter_quote_urls(config);
        let jupiter_api_key = config.jup.api_key.clone();
        let token_registry = TokenRegistry::from_config(config);
        let noop_reporter: Arc<dyn PriceFallbackReporter> = Arc::new(NoopFallbackReporter);

        Self {
            rpc_client,
            http_client,
            token_registry,
            jupiter_quote_urls,
            jupiter_api_key,
            jupiter_cache: Arc::new(RwLock::new(HashMap::new())),
            fallback_reporter: Arc::new(RwLock::new(noop_reporter)),
        }
    }

    pub fn from_parts(
        rpc_client: Arc<RpcClient>,
        http_client: Client,
        token_registry: TokenRegistry,
        jupiter_quote_urls: Vec<String>,
        jupiter_api_key: Option<String>,
    ) -> Self {
        let noop_reporter: Arc<dyn PriceFallbackReporter> = Arc::new(NoopFallbackReporter);
        Self {
            rpc_client,
            http_client,
            token_registry,
            jupiter_quote_urls,
            jupiter_api_key,
            jupiter_cache: Arc::new(RwLock::new(HashMap::new())),
            fallback_reporter: Arc::new(RwLock::new(noop_reporter)),
        }
    }

    pub fn token_registry(&self) -> &TokenRegistry {
        &self.token_registry
    }

    pub async fn set_fallback_reporter(&self, reporter: Arc<dyn PriceFallbackReporter>) {
        let mut guard = self.fallback_reporter.write().await;
        *guard = reporter;
    }

    pub async fn aggregated_token_price(&self, mint: &str) -> Result<TokenPriceSnapshot> {
        let metadata = self
            .token_registry
            .get(mint)
            .cloned()
            .ok_or_else(|| anyhow!("Desteklenmeyen token: {}", mint))?;

        if metadata.is_stable() {
            let publish_time = load_chain_timestamp(&self.rpc_client)?;
            return Ok(TokenPriceSnapshot {
                mint: metadata.mint.clone(),
                symbol: metadata.symbol.clone(),
                reference_price: 1.0,
                sources: vec![SourcePrice {
                    source: PriceSourceKind::Jupiter,
                    price: 1.0,
                    confidence: Some(0.0),
                    publish_time_unix: Some(publish_time),
                    context_slot: None,
                }],
            });
        }

        let (pyth_price, chainlink_price) = tokio::try_join!(
            self.fetch_pyth_price(&metadata),
            self.fetch_chainlink_price(&metadata),
        )?;

        let jupiter_price = self.fetch_jupiter_price(&metadata).await?;

        let mut sources: Vec<SourcePrice> = Vec::new();
        if let Some(price) = pyth_price {
            sources.push(price);
        }
        if let Some(price) = chainlink_price {
            sources.push(price);
        }
        if let Some(price) = jupiter_price {
            sources.push(price);
        }

        if sources.is_empty() {
            return Err(anyhow!(
                "No price sources found for {} ({})",
                metadata.symbol,
                metadata.mint
            ));
        }

        let mut price_values: Vec<f64> = sources.iter().map(|s| s.price).collect();
        let reference_price = median(&mut price_values);

        info!(
            symbol = %metadata.symbol,
            mint = %metadata.mint,
            price = reference_price,
            sources = sources.len(),
            "Token reference price calculated"
        );

        Ok(TokenPriceSnapshot {
            mint: metadata.mint,
            symbol: metadata.symbol,
            reference_price,
            sources,
        })
    }

    pub async fn evaluate_pair_price(
        &self,
        base_mint: &str,
        quote_mint: &str,
        dex_price: f64,
    ) -> Result<PairPriceReport> {
        let (base_snapshot, quote_snapshot) = tokio::try_join!(
            self.aggregated_token_price(base_mint),
            self.aggregated_token_price(quote_mint)
        )?;

        if dex_price <= f64::EPSILON {
            return Err(anyhow!("DEX price invalid: {}", dex_price));
        }

        let reference_price = base_snapshot.reference_price / quote_snapshot.reference_price;
        let deviation = if reference_price.abs() <= f64::EPSILON {
            0.0
        } else {
            ((dex_price - reference_price) / reference_price) * 10_000.0
        };

        let abs_deviation = deviation.abs();
        let threshold = self.token_registry.max_price_deviation_bps;
        let within = abs_deviation <= threshold as f64;

        Ok(PairPriceReport {
            base: base_snapshot,
            quote: quote_snapshot,
            reference_price,
            dex_price,
            deviation_bps: deviation,
            threshold_bps: threshold,
            within_threshold: within,
        })
    }

    async fn fetch_pyth_price(&self, metadata: &TokenMetadata) -> Result<Option<SourcePrice>> {
        if metadata.pyth_price_account.is_none() {
            return self
                .fetch_pyth_price_via_feed(metadata, "missing_onchain_price")
                .await;
        }

        let Some(price_account) = metadata.pyth_price_account else {
            return Ok(None);
        };

        let rpc = self.rpc_client.clone();
        let symbol = metadata.symbol.clone();
        let feed_fallback = metadata.pyth_price_feed_id.clone();

        let handle = task::spawn_blocking(move || -> Result<Option<SourcePrice>> {
            let mut account = match rpc.get_account(&price_account) {
                Ok(account) => account,
                Err(error) => {
                    debug!(
                        symbol = %symbol,
                        %price_account,
                        %error,
                        "Failed to get Pyth account, going to fallback"
                    );
                    return Ok(None);
                }
            };
            let price_feed = match pyth_sdk_solana::state::SolanaPriceAccount::account_to_feed(
                &price_account,
                &mut account,
            ) {
                Ok(feed) => feed,
                Err(error) => {
                    debug!(
                        symbol = %symbol,
                        %price_account,
                        %error,
                        "Pyth account could not be parsed"
                    );
                    return Ok(None);
                }
            };

            let now = load_chain_timestamp(&rpc)?;
            let stale = DEFAULT_PRICE_STALENESS_SECS;
            match price_feed.get_price_no_older_than(now, stale) {
                Some(price) => {
                    let reference_price = price.price as f64 * 10f64.powi(price.expo);
                    let confidence = price.conf as f64 * 10f64.powi(price.expo);

                    debug!(
                        symbol = %symbol,
                        price = reference_price,
                        conf = confidence,
                        "Pyth price received"
                    );

                    Ok(Some(SourcePrice {
                        source: PriceSourceKind::Pyth,
                        price: reference_price,
                        confidence: Some(confidence),
                        publish_time_unix: Some(price.publish_time),
                        context_slot: None,
                    }))
                }
                None => {
                    warn!(symbol = %symbol, "Pyth price is out of date");
                    Ok(None)
                }
            }
        });

        match handle.await?? {
            Some(price) => Ok(Some(price)),
            None => {
                if feed_fallback.is_some() {
                    self.fetch_pyth_price_via_feed(metadata, "primary_unavailable")
                        .await
                } else {
                    Ok(None)
                }
            }
        }
    }

    async fn notify_pyth_fallback(&self, report: PythFallbackReport) {
        let symbol = report.symbol.clone();
        let reporter = { self.fallback_reporter.read().await.clone() };
        if let Err(err) = reporter.report_pyth_fallback(report).await {
            warn!(symbol = %symbol, error = %err, "Pyth fallback raporu iletilemedi");
        }
    }

    async fn fetch_pyth_price_via_feed(
        &self,
        metadata: &TokenMetadata,
        reason: &str,
    ) -> Result<Option<SourcePrice>> {
        let Some(feed_id) = metadata.pyth_price_feed_id.as_ref() else {
            return Ok(None);
        };

        #[derive(Deserialize)]
        struct HermesFeedResponse {
            price: HermesPrice,
        }

        #[derive(Deserialize)]
        struct HermesPrice {
            price: String,
            conf: String,
            expo: i32,
            #[serde(default)]
            publish_time: Option<i64>,
        }

        let url = format!(
            "https://hermes.pyth.network/api/latest_price_feeds?ids[]={}",
            feed_id
        );
        let response = self.http_client.get(&url).send().await?;
        let status = response.status();
        if !status.is_success() {
            warn!(symbol = %metadata.symbol, %status, url, "Hermes request fails");
            return Ok(None);
        }

        let feeds: Vec<HermesFeedResponse> = response.json().await?;
        let Some(feed) = feeds.first() else {
            return Ok(None);
        };

        let price_raw: f64 = feed.price.price.parse::<f64>()?;
        let conf_raw: f64 = feed.price.conf.parse::<f64>()?;
        let expo = feed.price.expo;
        let scale = 10f64.powi(expo);

        let price = price_raw * scale;
        let confidence = conf_raw * scale;

        let now_ts = Utc::now().timestamp();
        let staleness = feed.price.publish_time.map(|ts| now_ts - ts);
        let is_stale = staleness
            .map(|delta| delta > DEFAULT_PRICE_STALENESS_SECS as i64)
            .unwrap_or(true);
        let confidence_ratio = if price.abs() > f64::EPSILON {
            Some((confidence.abs() / price.abs()).min(1.0))
        } else {
            None
        };
        let confidence_ok = confidence_ratio.map(|ratio| ratio <= 0.05).unwrap_or(false);
        let valid = !is_stale && confidence_ok;

        let report = PythFallbackReport {
            symbol: metadata.symbol.clone(),
            feed_id: feed_id.clone(),
            price,
            confidence: confidence.abs(),
            publish_time: feed.price.publish_time,
            staleness_seconds: staleness,
            confidence_ratio,
            valid,
            is_stale,
            confidence_ok,
            reason: reason.to_string(),
            observed_at: Utc::now(),
        };
        self.notify_pyth_fallback(report).await;

        Ok(Some(SourcePrice {
            source: PriceSourceKind::Pyth,
            price,
            confidence: Some(confidence.abs()),
            publish_time_unix: feed.price.publish_time,
            context_slot: None,
        }))
    }

    async fn fetch_chainlink_price(&self, metadata: &TokenMetadata) -> Result<Option<SourcePrice>> {
        let Some(feed_account) = metadata.chainlink_feed_account else {
            return Ok(None);
        };

        let rpc = self.rpc_client.clone();
        let symbol = metadata.symbol.clone();

        let handle = task::spawn_blocking(move || -> Result<Option<SourcePrice>> {
            match load_latest_round(&rpc, &feed_account)? {
                Some(round) => {
                    let decimals = round.decimals as i32;
                    let price = round.answer as f64 / 10f64.powi(decimals);

                    debug!(symbol = %symbol, price = price, "Chainlink price received");

                    Ok(Some(SourcePrice {
                        source: PriceSourceKind::Chainlink,
                        price,
                        confidence: None,
                        publish_time_unix: Some(round.timestamp as i64),
                        context_slot: Some(round.slot),
                    }))
                }
                None => Ok(None),
            }
        });

        handle.await??.map_or(Ok(None), |price| Ok(Some(price)))
    }

    async fn fetch_jupiter_price(&self, metadata: &TokenMetadata) -> Result<Option<SourcePrice>> {
        if metadata.mint == USDC_MINT {
            let publish_time = load_chain_timestamp(&self.rpc_client)?;
            return Ok(Some(SourcePrice {
                source: PriceSourceKind::Jupiter,
                price: 1.0,
                confidence: Some(0.0),
                publish_time_unix: Some(publish_time),
                context_slot: None,
            }));
        }

        if let Some(price) = self.get_cached_jupiter_price(&metadata.mint).await {
            return Ok(Some(price));
        }

        let Some(url) = self.jupiter_quote_urls.first() else {
            return Ok(None);
        };

        let amount: u128 = 10u128
            .checked_pow(metadata.decimals as u32)
            .ok_or_else(|| anyhow!("Token decimal value is too large: {}", metadata.decimals))?;

        let endpoint = format!(
            "{}?inputMint={}&outputMint={}&amount={}&slippageBps=0",
            url, metadata.mint, USDC_MINT, amount
        );

        let mut request = self.http_client.get(&endpoint);
        if let Some(api_key) = &self.jupiter_api_key {
            request = request.header("x-api-key", api_key);
        }

        let response = request.send().await?.error_for_status()?;
        let data: Value = response.json().await?;

        let out_amount = data
            .get("outAmount")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("OutAmount field not found in Jupiter response"))?;

        let out_amount_lamports: f64 = out_amount
            .parse::<u128>()
            .map(|value| value as f64)
            .map_err(|e| anyhow!("Jupiter outAmount parse edilemedi: {}", e))?;

        let usdc_amount = out_amount_lamports / 10f64.powi(6);

        if usdc_amount <= f64::EPSILON {
            return Err(anyhow!("Jupiter price returned invalid value"));
        }

        debug!(
            symbol = %metadata.symbol,
            price = usdc_amount,
            "Jupiter price received"
        );

        let price = SourcePrice {
            source: PriceSourceKind::Jupiter,
            price: usdc_amount,
            confidence: None,
            publish_time_unix: Some(load_chain_timestamp(&self.rpc_client)?),
            context_slot: data.get("contextSlot").and_then(Value::as_u64),
        };

        self.store_jupiter_price(metadata.mint.clone(), price.clone())
            .await;

        Ok(Some(price))
    }

    async fn get_cached_jupiter_price(&self, mint: &str) -> Option<SourcePrice> {
        let cache = self.jupiter_cache.read().await;
        cache.get(mint).and_then(|entry| {
            if entry.fetched_at.elapsed() <= JUPITER_ORACLE_CACHE_TTL {
                Some(entry.price.clone())
            } else {
                None
            }
        })
    }

    async fn store_jupiter_price(&self, mint: String, price: SourcePrice) {
        let mut cache = self.jupiter_cache.write().await;
        cache.insert(
            mint,
            CachedJupiterPrice {
                price,
                fetched_at: Instant::now(),
            },
        );
    }
}

#[async_trait]
impl AsyncPriceOracle for MultiSourceOracle {
    async fn get_usd_price_async(&self, mint: &str) -> Result<f64> {
        let snapshot = self.aggregated_token_price(mint).await?;
        Ok(snapshot.reference_price)
    }

    async fn get_usd_price_with_fallback(&self, mint: &str) -> Result<f64> {
        match self.get_usd_price_async(mint).await {
            Ok(price) => Ok(price),
            Err(primary_err) => {
                warn!(mint = %mint, error = %primary_err, "Main oracle failed, fallback is implemented");
                if let Some(metadata) = self.token_registry.get(mint) {
                    if let Ok(Some(jupiter)) = self.fetch_jupiter_price(metadata).await {
                        return Ok(jupiter.price);
                    }
                }
                Err(primary_err)
            }
        }
    }

    async fn get_price_confidence(&self, mint: &str) -> Result<f64> {
        let snapshot = self.aggregated_token_price(mint).await?;
        let prices: Vec<f64> = snapshot.sources.iter().map(|s| s.price).collect();

        if prices.len() < 2 {
            return Ok(0.6);
        }

        let mean = prices.iter().sum::<f64>() / prices.len() as f64;
        let variance = prices.iter().map(|p| (p - mean).powi(2)).sum::<f64>() / prices.len() as f64;
        let std_dev = variance.sqrt();

        let confidence = if std_dev < mean * 0.005 {
            0.95
        } else if std_dev < mean * 0.01 {
            0.85
        } else if std_dev < mean * 0.02 {
            0.7
        } else {
            0.4
        };

        Ok(confidence)
    }
}

fn median(values: &mut [f64]) -> f64 {
    values.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let mid = values.len() / 2;
    if values.len() % 2 == 0 {
        (values[mid - 1] + values[mid]) / 2.0
    } else {
        values[mid]
    }
}

pub(crate) fn normalize_jupiter_quote_urls(config: &AppConfig) -> Vec<String> {
    if config.jup.quote_endpoints.is_empty() {
        let base = config.jup.base_url.trim_end_matches('/');
        return vec![format!("{}/v6/quote", base)];
    }

    config
        .jup
        .quote_endpoints
        .iter()
        .map(|endpoint| {
            if endpoint.starts_with("http://") || endpoint.starts_with("https://") {
                endpoint.clone()
            } else {
                format!(
                    "{}/{}",
                    config.jup.base_url.trim_end_matches('/'),
                    endpoint.trim_start_matches('/')
                )
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::Result;
    use reqwest::Client;
    use solana_client::rpc_client::RpcClient;
    use std::sync::Arc;

    const USDT_MINT: &str = "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB";

    #[test]
    fn median_handles_even_and_odd_inputs() {
        let mut odd = vec![3.0, 1.0, 5.0];
        assert_eq!(median(&mut odd), 3.0);

        let mut even = vec![10.0, 2.0, 8.0, 4.0];
        let expected = (4.0 + 8.0) / 2.0;
        assert!((median(&mut even) - expected).abs() < f64::EPSILON);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn evaluate_pair_price_respects_deviation_threshold() -> Result<()> {
        let rpc_client = Arc::new(RpcClient::new_mock("succeeds".to_string()));
        let http_client = Client::builder().build().unwrap();
        let mut registry = TokenRegistry::default();
        registry.max_price_deviation_bps = 100;

        let oracle = MultiSourceOracle::from_parts(rpc_client, http_client, registry, vec![], None);

        let within = oracle
            .evaluate_pair_price(USDC_MINT, USDT_MINT, 1.005)
            .await?;
        assert!(within.within_threshold);
        assert!((within.deviation_bps - 50.0).abs() < 1e-6);

        let breach = oracle
            .evaluate_pair_price(USDC_MINT, USDT_MINT, 1.02)
            .await?;
        assert!(!breach.within_threshold);
        assert!((breach.deviation_bps - 200.0).abs() < 1e-6);

        Ok(())
    }
}
