#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::str::FromStr;
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
use std::sync::Arc;
use std::time::Duration;

use crate::config::AppConfig;
use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use base64::{engine::general_purpose, Engine as _};
use governor::{
    clock::DefaultClock,
    state::{InMemoryState, NotKeyed},
    Quota, RateLimiter,
};
use reqwest::{Client, Url};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::Value;
use solana_sdk::{
    hash::Hash,
    pubkey::Pubkey,
    signature::{read_keypair_file, Keypair, Signer},
    transaction::VersionedTransaction,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::sleep;
use tracing::warn;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SimulationResult {
    pub success: bool,
    pub error: Option<serde_json::Value>,
    pub compute_units_consumed: u64,
    pub logs: Vec<String>,
}

#[async_trait]
pub trait RpcClient: Send + Sync {
    async fn get_latest_blockhash(&self) -> Result<String>;
    async fn get_account_info(&self, account: &str) -> Result<serde_json::Value>;
    async fn send_transaction(&self, tx_base64: &str) -> Result<String>;
    async fn simulate_transaction(&self, tx_base64: &str) -> Result<SimulationResult>;
    async fn send_transaction_race(&self, tx_base64: &str) -> Result<String>;
    async fn send_transaction_with_fresh_blockhash(&self, tx_base64: &str) -> Result<String>;
}

#[derive(Debug, Clone)]
struct EndpointState {
    url: Url,
    health_score: f32, // 0..1
    backoff_ms: u64,
}

impl EndpointState {
    fn new(url: Url) -> Self {
        Self {
            url,
            health_score: 1.0,
            backoff_ms: 0,
        }
    }
}

pub struct HttpRpcPool {
    client: Client,
    endpoints: Arc<tokio::sync::RwLock<Vec<EndpointState>>>,
    rr_index: Arc<AtomicUsize>,
    // retained for future per-request override; client already has timeout
    #[allow(dead_code)]
    timeout: Duration,
    semaphore: Arc<Semaphore>,
    limiter: Arc<RateLimiter<NotKeyed, InMemoryState, DefaultClock>>, // global RPS
    resigners: Arc<HashMap<Pubkey, Arc<Keypair>>>,
}

impl HttpRpcPool {
    fn build_request_url(base: &Url, path: &str) -> Result<Url> {
        if path.is_empty() || path == "/" {
            return Ok(base.clone());
        }

        if let Some(query) = path.strip_prefix('?') {
            let mut url = base.clone();
            if query.is_empty() {
                url.set_query(None);
            } else {
                url.set_query(Some(query));
            }
            return Ok(url);
        }

        base.join(path).context("URL join")
    }

    pub fn new(
        urls: Vec<String>,
        timeout: Duration,
        max_concurrency: usize,
        rps: u32,
        resigners: Vec<Arc<Keypair>>,
    ) -> Result<Self> {
        let client = Client::builder().timeout(timeout).build()?;
        let endpoints = urls
            .into_iter()
            .filter_map(|u| Url::parse(&u).ok())
            .map(EndpointState::new)
            .collect::<Vec<_>>();

        anyhow::ensure!(!endpoints.is_empty(), "Empty RPC endpoint list");

        let resigner_map: HashMap<Pubkey, Arc<Keypair>> =
            resigners.into_iter().map(|kp| (kp.pubkey(), kp)).collect();

        Ok(Self {
            client,
            endpoints: Arc::new(tokio::sync::RwLock::new(endpoints)),
            rr_index: Arc::new(AtomicUsize::new(0)),
            timeout,
            semaphore: Arc::new(Semaphore::new(max_concurrency)),
            limiter: Arc::new(RateLimiter::direct(Quota::per_second(
                std::num::NonZeroU32::new(rps).unwrap(),
            ))),
            resigners: Arc::new(resigner_map),
        })
    }

    pub fn from_config(cfg: &AppConfig) -> Result<Self> {
        let urls = cfg.rpc_http_urls.clone();
        let timeout = Duration::from_millis(cfg.rpc_timeout_ms);
        let max_concurrency = cfg.rpc_max_concurrency;
        let rps = cfg.rpc_rps;
        let resigners = if cfg.keypair_path.exists() {
            match read_keypair_file(&cfg.keypair_path) {
                Ok(keypair) => vec![Arc::new(keypair)],
                Err(err) => {
                    warn!(
                        "Failed to load keypair for re-signing ({}), blockhash refreshes disabled",
                        err
                    );
                    Vec::new()
                }
            }
        } else {
            warn!(
                path = ?cfg.keypair_path,
                "Keypair path not found, no re-signing for blockhash renewals"
            );
            Vec::new()
        };
        Self::new(urls, timeout, max_concurrency, rps, resigners)
    }

    async fn acquire(&self) -> OwnedSemaphorePermit {
        self.semaphore
            .clone()
            .acquire_owned()
            .await
            .expect("semaphore")
    }

    async fn pick_endpoint(&self) -> Url {
        let endpoints = self.endpoints.read().await;
        let idx = self.rr_index.fetch_add(1, AtomicOrdering::Relaxed) % endpoints.len();
        endpoints[idx].url.clone()
    }

    async fn mark_failure(&self, url: &Url) {
        let mut endpoints = self.endpoints.write().await;
        if let Some(ep) = endpoints.iter_mut().find(|e| &e.url == url) {
            ep.health_score = (ep.health_score * 0.8).max(0.1);
            ep.backoff_ms = (ep.backoff_ms * 2).clamp(100, 5_000);
        }
    }

    async fn mark_success(&self, url: &Url) {
        let mut endpoints = self.endpoints.write().await;
        if let Some(ep) = endpoints.iter_mut().find(|e| &e.url == url) {
            ep.health_score = (ep.health_score + 0.05).min(1.0);
            ep.backoff_ms = 0;
        }
    }

    async fn post_json<T: DeserializeOwned>(
        &self,
        path: &str,
        body: serde_json::Value,
    ) -> Result<T> {
        self.limiter.until_ready().await;
        let _permit = self.acquire().await;

        // exponential backoff loop across endpoints
        for attempt in 0..3 {
            let url = self.pick_endpoint().await;
            let full = Self::build_request_url(&url, path)?;
            let backoff = {
                let endpoints = self.endpoints.read().await;
                endpoints
                    .iter()
                    .find(|e| e.url == url)
                    .map(|e| e.backoff_ms)
                    .unwrap_or(0)
            };
            if backoff > 0 {
                sleep(Duration::from_millis(backoff)).await;
            }
            let res = self
                .client
                .post(full)
                .header("content-type", "application/json")
                .json(&body)
                .send()
                .await;

            match res {
                Ok(resp) => {
                    if resp.status().is_success() {
                        let payload: Value = resp.json().await.context("JSON decode")?;
                        if let Some(err) = payload.get("error") {
                            let method = body
                                .get("method")
                                .and_then(|m| m.as_str())
                                .unwrap_or("<unknown>");
                            warn!(method, error = %err, "RPC logical error");
                            self.mark_failure(&url).await;
                            continue;
                        }
                        let parsed = serde_json::from_value::<T>(payload).context("JSON decode")?;
                        self.mark_success(&url).await;
                        return Ok(parsed);
                    } else {
                        warn!(status = ?resp.status(), "RPC non-200");
                        self.mark_failure(&url).await;
                    }
                }
                Err(e) => {
                    warn!(error = %e, "RPC request error");
                    self.mark_failure(&url).await;
                }
            }
            // jittered backoff
            let sleep_ms = (100u64 << attempt) + (rand::random::<u8>() as u64);
            sleep(Duration::from_millis(sleep_ms)).await;
        }
        Err(anyhow::anyhow!("RPC retry exhausted"))
    }

    async fn post_json_to<T: DeserializeOwned>(
        &self,
        base: &Url,
        path: &str,
        body: serde_json::Value,
    ) -> Result<T> {
        self.limiter.until_ready().await;
        let _permit = self.acquire().await;
        let full = Self::build_request_url(base, path)?;
        let res = self
            .client
            .post(full)
            .header("content-type", "application/json")
            .json(&body)
            .send()
            .await?;
        if !res.status().is_success() {
            return Err(anyhow::anyhow!("non-200"));
        }
        let payload: Value = res.json().await.context("JSON decode")?;
        if let Some(err) = payload.get("error") {
            return Err(anyhow::anyhow!("RPC error: {}", err));
        }
        let parsed = serde_json::from_value::<T>(payload).context("JSON decode")?;
        Ok(parsed)
    }
}

#[async_trait]
impl RpcClient for HttpRpcPool {
    async fn get_latest_blockhash(&self) -> Result<String> {
        #[derive(Deserialize)]
        struct Resp {
            result: RespInner,
        }

        #[derive(Deserialize)]
        struct RespInner {
            value: RespValue,
        }

        #[derive(Deserialize)]
        struct RespValue {
            blockhash: String,
        }
        let v: Resp = self
            .post_json(
                "/",
                serde_json::json!({"jsonrpc":"2.0","id":1,"method":"getLatestBlockhash"}),
            )
            .await?;
        Ok(v.result.value.blockhash)
    }

    async fn get_account_info(&self, account: &str) -> Result<serde_json::Value> {
        #[derive(Deserialize)]
        struct Resp {
            result: RespInner,
        }

        #[derive(Deserialize)]
        struct RespInner {
            value: Option<serde_json::Value>,
        }

        let v: Resp = self
            .post_json(
                "/",
                serde_json::json!({
                    "jsonrpc":"2.0",
                    "id":1,
                    "method":"getAccountInfo",
                    "params":[
                        account,
                        {
                            "encoding": "jsonParsed",
                            "commitment": "confirmed"
                        }
                    ]
                }),
            )
            .await?;
        Ok(v.result.value.unwrap_or(serde_json::Value::Null))
    }

    async fn send_transaction(&self, tx_base64: &str) -> Result<String> {
        #[derive(Deserialize)]
        struct Resp {
            result: String,
        }
        let v: Resp = self
            .post_json(
                "/",
                serde_json::json!({
                    "jsonrpc":"2.0",
                    "id":1,
                    "method":"sendTransaction",
                    "params":[
                        tx_base64,
                        {
                            "encoding": "base64"
                        }
                    ]
                }),
            )
            .await?;
        Ok(v.result)
    }

    async fn simulate_transaction(&self, tx_base64: &str) -> Result<SimulationResult> {
        #[derive(Deserialize)]
        struct SimResult {
            err: Option<serde_json::Value>,
            logs: Option<Vec<String>>,
            #[serde(rename = "unitsConsumed")]
            units_consumed: Option<u64>,
        }
        #[derive(Deserialize)]
        struct Resp {
            result: SimResult,
        }

        let v: Resp = self
            .post_json(
                "/",
                serde_json::json!({
                    "jsonrpc":"2.0",
                    "id":1,
                    "method":"simulateTransaction",
                    "params":[
                        tx_base64,
                        {
                            "sigVerify": false,
                            "replaceRecentBlockhash": true,
                            "commitment": "processed",
                            "encoding": "base64"
                        }
                    ]
                }),
            )
            .await?;

        if let Some(err) = v.result.err {
            return Ok(SimulationResult {
                success: false,
                error: Some(err),
                compute_units_consumed: v.result.units_consumed.unwrap_or(0),
                logs: v.result.logs.unwrap_or_default(),
            });
        }

        Ok(SimulationResult {
            success: true,
            error: None,
            compute_units_consumed: v.result.units_consumed.unwrap_or(0),
            logs: v.result.logs.unwrap_or_default(),
        })
    }

    async fn send_transaction_race(&self, tx_base64: &str) -> Result<String> {
        self.send_transaction_race_with_retry(tx_base64, 3).await
    }

    async fn send_transaction_with_fresh_blockhash(&self, tx_base64: &str) -> Result<String> {
        let tx_bytes = general_purpose::STANDARD
            .decode(tx_base64)
            .context("transaction base64 decode edilemedi")?;
        let tx: VersionedTransaction =
            bincode::deserialize(&tx_bytes).context("transaction deserialize edilemedi")?;

        let new_blockhash_str = self.get_latest_blockhash().await?;
        let new_blockhash =
            Hash::from_str(&new_blockhash_str).context("Blockhash parse edilemedi")?;

        if tx.message.recent_blockhash() == &new_blockhash {
            return self.send_transaction_race_with_retry(tx_base64, 2).await;
        }

        let signer_count = tx.message.header().num_required_signatures as usize;
        let static_keys = tx.message.static_account_keys();
        if static_keys.len() < signer_count {
            return Err(anyhow!(
                "The number of transaction signers exceeds the number of static keys ({} > {})",
                signer_count,
                static_keys.len()
            ));
        }

        let mut signer_keypairs: Vec<Arc<Keypair>> = Vec::with_capacity(signer_count);
        for signer_key in static_keys.iter().take(signer_count) {
            match self.resigners.get(signer_key) {
                Some(kp) => signer_keypairs.push(Arc::clone(kp)),
                None => {
                    warn!(
                        %signer_key,
                        "Signer keypair for Blockhash renewal could not be found;original transaction will be resent"
                    );
                    return self.send_transaction_race_with_retry(tx_base64, 2).await;
                }
            }
        }

        let signer_refs: Vec<&Keypair> = signer_keypairs.iter().map(|kp| kp.as_ref()).collect();
        let mut message = tx.message.clone();
        message.set_recent_blockhash(new_blockhash);
        let refreshed_tx = VersionedTransaction::try_new(message, &signer_refs[..])
            .map_err(|err| anyhow!("Failed to re-sign transaction: {err}"))?;

        let refreshed_bytes =
            bincode::serialize(&refreshed_tx).context("transaction serialize edilemedi")?;
        let refreshed_base64 = general_purpose::STANDARD.encode(refreshed_bytes);
        self.send_transaction_race_with_retry(&refreshed_base64, 3)
            .await
    }
}

impl HttpRpcPool {
    pub async fn send_transaction_race_with_retry(
        &self,
        tx_base64: &str,
        max_retries: u32,
    ) -> Result<String> {
        #[derive(Deserialize)]
        struct Resp {
            result: String,
        }

        for attempt in 0..max_retries {
            let body = serde_json::json!({
                "jsonrpc":"2.0",
                "id":1,
                "method":"sendTransaction",
                "params":[tx_base64, {
                    "skipPreflight": false,
                    "preflightCommitment": "processed",
                    "maxRetries": 0,
                    "encoding": "base64"
                }]
            });

            let endpoints: Vec<Url> = {
                let eps = self.endpoints.read().await;
                eps.iter().map(|e| e.url.clone()).collect()
            };

            let mut join = tokio::task::JoinSet::new();
            for url in endpoints {
                let this = self.clone_for_task();
                let body_clone = body.clone();
                join.spawn(async move {
                    this.post_json_to::<Resp>(&url, "/", body_clone)
                        .await
                        .map(|r| r.result)
                });
            }

            // Wait for the first successful response
            while let Some(res) = join.join_next().await {
                match res {
                    Ok(Ok(sig)) => {
                        // Success – cancel the remaining tasks
                        join.abort_all();
                        return Ok(sig);
                    }
                    Ok(Err(e)) => {
                        warn!("RPC send failed: {}", e);
                    }
                    Err(e) => {
                        warn!("Task join failed: {}", e);
                    }
                }
            }

            // All RPCs failed – retry
            if attempt < max_retries - 1 {
                let backoff_ms = 100 * (1 << attempt); // Exponential backoff
                warn!(
                    "All RPCs failed, retrying in {}ms (attempt {}/{})",
                    backoff_ms,
                    attempt + 1,
                    max_retries
                );
                sleep(Duration::from_millis(backoff_ms)).await;
            }
        }

        Err(anyhow::anyhow!(
            "sendRace failed after {} attempts",
            max_retries
        ))
    }
}

impl HttpRpcPool {
    fn clone_for_task(&self) -> Self {
        Self {
            client: self.client.clone(),
            endpoints: self.endpoints.clone(),
            rr_index: self.rr_index.clone(),
            timeout: self.timeout,
            semaphore: self.semaphore.clone(),
            limiter: self.limiter.clone(),
            resigners: self.resigners.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::response::IntoResponse;
    use axum::{routing::post, Router};
    use std::net::SocketAddr;
    use std::sync::atomic::{AtomicUsize as StdAtomicUsize, Ordering};
    use std::sync::Arc as StdArc;
    use tokio::net::TcpListener;

    #[test]
    fn build_request_url_keeps_query_for_root_path() {
        let base = Url::parse("https://mainnet.helius-rpc.com/?api-key=test-key").unwrap();
        let resolved = HttpRpcPool::build_request_url(&base, "/").unwrap();
        assert_eq!(resolved.as_str(), base.as_str());
    }

    #[test]
    fn build_request_url_sets_query_from_path_segment() {
        let base = Url::parse("https://mainnet.helius-rpc.com").unwrap();
        let resolved = HttpRpcPool::build_request_url(&base, "?api-key=test-key").unwrap();
        assert_eq!(
            resolved.as_str(),
            "https://mainnet.helius-rpc.com/?api-key=test-key"
        );
    }

    async fn start_mock_server(port: u16, fail_count: usize, delay_ms: u64) -> SocketAddr {
        let calls = StdArc::new(StdAtomicUsize::new(0));
        let calls_cloned = calls.clone();
        let app = Router::new().route(
            "/",
            post(move || {
                let calls = calls_cloned.clone();
                async move {
                    let c = calls.fetch_add(1, Ordering::Relaxed);
                    if c < fail_count {
                        if delay_ms > 0 {
                            sleep(Duration::from_millis(delay_ms)).await;
                        }
                        return axum::http::StatusCode::INTERNAL_SERVER_ERROR.into_response();
                    }
                    axum::Json(serde_json::json!({
                        "jsonrpc": "2.0",
                        "id": 1,
                        "result": {
                            "context": {"slot": 0},
                            "value": {
                                "blockhash": "11111111111111111111111111111111",
                                "lastValidBlockHeight": 0
                            }
                        }
                    }))
                    .into_response()
                }
            }),
        );
        let addr: SocketAddr = ([127, 0, 0, 1], port).into();
        let listener = TcpListener::bind(addr).await.unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        addr
    }

    #[tokio::test]
    async fn retries_on_failures() {
        let _ = tracing_subscriber::fmt().with_test_writer().try_init();
        let a = start_mock_server(31001, 2, 0).await;
        let b = start_mock_server(31002, 0, 0).await;
        let pool = HttpRpcPool::new(
            vec![format!("http://{}", a), format!("http://{}", b)],
            Duration::from_secs(2),
            8,
            100,
            Vec::new(),
        )
        .unwrap();
        let res = pool.get_latest_blockhash().await;
        assert!(res.is_ok());
    }

    #[tokio::test]
    async fn timeouts_trigger_retry() {
        let _ = tracing_subscriber::fmt().with_test_writer().try_init();
        let a = start_mock_server(31003, 10, 50).await; // delays
        let b = start_mock_server(31004, 0, 0).await;
        let pool = HttpRpcPool::new(
            vec![format!("http://{}", a), format!("http://{}", b)],
            Duration::from_millis(10),
            8,
            100,
            Vec::new(),
        )
        .unwrap();
        let res = pool.get_latest_blockhash().await;
        assert!(res.is_ok());
    }
}
