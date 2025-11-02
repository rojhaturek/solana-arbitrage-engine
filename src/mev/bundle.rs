#![forbid(unsafe_code)]

use anyhow::{anyhow, Context, Result};
use base64::{engine::general_purpose, Engine as _};
use bs58;
use jito_sdk_rust::JitoJsonRpcSDK;
use rand::{seq::SliceRandom, thread_rng};
use reqwest::Client;
use serde_json::{json, Value};
use solana_sdk::{
    hash::Hash,
    pubkey::Pubkey,
    signature::Keypair,
    signer::Signer,
    system_instruction,
    transaction::{Transaction, VersionedTransaction},
};
use std::{fs, str::FromStr, sync::Arc, time::Duration};
use tokio::time::sleep;
use tracing::{debug, error, info, warn};

use crate::config::AppConfig;
use crate::metrics::Metrics;

#[derive(Debug, Clone)]
pub struct BundleTx {
    pub tx_base64: String,
}

#[derive(Debug, Clone)]
pub struct BundleSubmitSuccess {
    pub bundle_id: String,
    pub endpoint: String,
    pub tip_account: Option<String>,
}

pub struct BundleService {
    cfg: Arc<AppConfig>,
    metrics: Arc<Metrics>,
    signer: Option<Arc<Keypair>>,
    jito: Option<JitoBundleClient>,
}

impl BundleService {
    pub fn new(cfg: Arc<AppConfig>, metrics: Arc<Metrics>) -> Self {
        let signer = match Self::load_signer(&cfg) {
            Ok(signer) => Some(signer),
            Err(err) => {
                warn!("Jito signer failed to load: {err}");
                None
            }
        };

        let jito = if cfg.jito.enabled {
            match JitoBundleClient::new(cfg.clone()) {
                Ok(client) => Some(client),
                Err(err) => {
                    error!("Failed to start Jito client: {err}");
                    None
                }
            }
        } else {
            None
        };

        Self {
            cfg,
            metrics,
            signer,
            jito,
        }
    }

    pub async fn submit_bundle(&self, txs: Vec<BundleTx>) -> Result<Option<BundleSubmitSuccess>> {
        self.submit_bundle_with_tip(txs, None).await
    }

    pub async fn submit_bundle_with_tip(
        &self,
        txs: Vec<BundleTx>,
        tip_lamports_override: Option<u64>,
    ) -> Result<Option<BundleSubmitSuccess>> {
        self.metrics.frbr_attempts_total.inc();

        if !self.cfg.jito.enabled {
            info!(
                count = txs.len(),
                "Jito bundle is disabled, RPC sending will be used"
            );
            return Ok(None);
        }

        let client = match &self.jito {
            Some(client) => client,
            None => {
                warn!("Jito client is not ready, will fall back to RPC sending");
                return Ok(None);
            }
        };

        let signer = match self.signer.as_deref() {
            Some(signer) => signer,
            None => {
                warn!("No signer found for Jito send, fall back to RPC send");
                return Ok(None);
            }
        };

        if txs.is_empty() {
            return Err(anyhow!("At least one transaction is required for bundle submission"));
        }

        self.metrics.jito_relay_attempts_total.inc();

        let bundle_txs: Vec<String> = txs.into_iter().map(|t| t.tx_base64).collect();
        match client
            .submit_bundle(signer, bundle_txs, tip_lamports_override)
            .await
        {
            Ok(success) => Ok(Some(success)),
            Err(err) => {
                error!("Jito bundle send failed: {err}");
                Err(err)
            }
        }
    }

    pub async fn submit_bundle_ladder(
        &self,
        txs: Vec<BundleTx>,
        tip_levels: &[u64],
    ) -> Result<Vec<BundleSubmitSuccess>> {
        let mut successes = Vec::new();
        for &tip in tip_levels {
            match self.submit_bundle_with_tip(txs.clone(), Some(tip)).await {
                Ok(Some(success)) => successes.push(success),
                Ok(None) => {}
                Err(err) => {
                    error!(tip_lamports = tip, "Bundle ladder variant failed: {err}");
                }
            }
        }
        Ok(successes)
    }

    fn load_signer(cfg: &AppConfig) -> Result<Arc<Keypair>> {
        let data = fs::read_to_string(&cfg.keypair_path)
            .with_context(|| format!("Could not read keypair file: {:?}", cfg.keypair_path))?;
        let trimmed = data.trim();
        let bytes: Vec<u8> = match serde_json::from_str(trimmed) {
            Ok(vec) => vec,
            Err(json_err) => {
                // Some keypair files (produced by solana-keygen) may be plain base58 strings
                // without JSON brackets. Try decoding as base58 before giving up.
                let fallback = trimmed.trim_matches('"');
                match bs58::decode(fallback).into_vec() {
                    Ok(vec) => vec,
                    Err(_) => {
                        return Err(anyhow!("keypair JSON parse failed: {}", json_err));
                    }
                }
            }
        };
        let keypair = Keypair::from_bytes(&bytes).context("keypair deserialize error")?;
        Ok(Arc::new(keypair))
    }
}

struct JitoBundleClient {
    endpoints: Vec<JitoEndpoint>,
    tip_lamports: u64,
    simulate_before_send: bool,
    status_poll_interval: Duration,
    status_poll_attempts: u32,
    uuid: Option<String>,
    http: Client,
}

struct JitoEndpoint {
    base_url: String,
    sdk: JitoJsonRpcSDK,
}

#[derive(Debug, Clone)]
struct BundleStatus {
    confirmation_status: Option<String>,
    err: Option<Value>,
}

impl JitoBundleClient {
    fn new(cfg: Arc<AppConfig>) -> Result<Self> {
        let mut endpoints = Vec::new();
        for raw_url in &cfg.jito.relay_urls {
            let base_url = normalize_base_url(raw_url);
            let sdk = JitoJsonRpcSDK::new(&base_url, cfg.jito.uuid.clone());
            endpoints.push(JitoEndpoint { base_url, sdk });
        }

        if endpoints.is_empty() {
            return Err(anyhow!("Jito relay_urls list is empty"));
        }

        Ok(Self {
            tip_lamports: cfg.jito.tip_lamports,
            simulate_before_send: cfg.jito.simulate_bundle,
            status_poll_interval: Duration::from_millis(cfg.jito.status_poll_interval_ms),
            status_poll_attempts: cfg.jito.status_poll_attempts.max(1),
            uuid: cfg.jito.uuid.clone(),
            http: Client::new(),
            endpoints,
        })
    }

    async fn submit_bundle(
        &self,
        signer: &Keypair,
        mut transactions: Vec<String>,
        tip_override: Option<u64>,
    ) -> Result<BundleSubmitSuccess> {
        if transactions.len() >= 5 {
            return Err(anyhow!(
                "Jito bundle supports up to 4 user transactions;Could not add type"
            ));
        }

        let endpoint = self.pick_endpoint();
        let tip_amount = tip_override.unwrap_or(self.tip_lamports);
        let (tip_tx, tip_account) = self
            .build_tip_transaction(endpoint, signer, transactions[0].as_str(), tip_amount)
            .await?;
        transactions.push(tip_tx);

        if self.simulate_before_send {
            self.simulate_bundle_request(endpoint, &transactions)
                .await?;
        }

        let params = json!([
            transactions,
            {
                "encoding": "base64"
            }
        ]);

        let response = endpoint
            .sdk
            .send_bundle(Some(params), self.uuid.as_deref())
            .await
            .context("Jito sendBundle request failed")?;

        let bundle_id = response
            .get("result")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("Could not get bundle_id from sendBundle response"))?
            .to_string();

        info!(endpoint = %endpoint.base_url, bundle_id, "Jito bundle sent");

        self.wait_for_landing(endpoint, &bundle_id).await?;
        self.verify_final_status(endpoint, &bundle_id).await?;

        Ok(BundleSubmitSuccess {
            bundle_id,
            endpoint: endpoint.base_url.clone(),
            tip_account: Some(tip_account),
        })
    }

    fn pick_endpoint(&self) -> &JitoEndpoint {
        let mut rng = thread_rng();
        self.endpoints
            .choose(&mut rng)
            .unwrap_or(&self.endpoints[0])
    }

    async fn build_tip_transaction(
        &self,
        endpoint: &JitoEndpoint,
        signer: &Keypair,
        anchor_tx_b64: &str,
        tip_lamports: u64,
    ) -> Result<(String, String)> {
        let tip_account = endpoint
            .sdk
            .get_random_tip_account()
            .await
            .context("Jito type accounts could not be retrieved")?;
        let tip_pubkey =
            Pubkey::from_str(&tip_account).context("Jito type account is invalid pubkey")?;
        let blockhash =
            extract_blockhash(anchor_tx_b64).context("Jito bundle blockhash extraction failed")?;

        let tip_ix = system_instruction::transfer(&signer.pubkey(), &tip_pubkey, tip_lamports);
        let mut tip_tx = Transaction::new_with_payer(&[tip_ix], Some(&signer.pubkey()));
        tip_tx
            .try_sign(&[signer], blockhash)
            .context("Jito type transaction could not be signed")?;

        let versioned_tip: VersionedTransaction = tip_tx.into();
        let serialized =
            bincode::serialize(&versioned_tip).context("Jito type operation could not be serialized")?;
        let tip_tx_b64 = general_purpose::STANDARD.encode(serialized);

        Ok((tip_tx_b64, tip_account))
    }

    async fn simulate_bundle_request(
        &self,
        endpoint: &JitoEndpoint,
        transactions: &[String],
    ) -> Result<()> {
        let url = format!("{}{}", endpoint.base_url, self.bundle_path());
        let payload = json!({
            "jsonrpc": "2.0",
            "id": "simulate",
            "method": "simulateBundle",
            "params": [
                transactions,
                {
                    "encoding": "base64"
                }
            ]
        });

        let response = self
            .http
            .post(&url)
            .json(&payload)
            .send()
            .await
            .with_context(|| format!("simulateBundle request failed: {url}"))?;
        let value = response
            .json::<Value>()
            .await
            .context("simulateBundle response could not be parsed")?;

        if let Some(error) = value.get("error") {
            return Err(anyhow!("simulateBundle returned error: {error}"));
        }

        debug!(endpoint = %endpoint.base_url, "simulateBundle completed successfully");
        Ok(())
    }

    async fn wait_for_landing(&self, endpoint: &JitoEndpoint, bundle_id: &str) -> Result<()> {
        for attempt in 1..=self.status_poll_attempts {
            let response = endpoint
                .sdk
                .get_in_flight_bundle_statuses(vec![bundle_id.to_string()])
                .await
                .with_context(|| format!("getInflightBundleStatuses failed: {}", bundle_id))?;

            if let Some(status) = extract_inflight_status(&response) {
                match status.as_str() {
                    "Landed" => {
                        info!(bundle_id, "Jito bundle reached landed status");
                        return Ok(());
                    }
                    "Failed" => {
                        return Err(anyhow!("Bundle marked as failed"));
                    }
                    other => {
                        debug!(bundle_id, status = other, attempt, "Bundle still pending");
                    }
                }
            }

            if attempt < self.status_poll_attempts {
                sleep(self.status_poll_interval).await;
            }
        }

        Err(anyhow!("Bundle status has expired"))
    }

    async fn verify_final_status(&self, endpoint: &JitoEndpoint, bundle_id: &str) -> Result<()> {
        for attempt in 1..=self.status_poll_attempts {
            let response = endpoint
                .sdk
                .get_bundle_statuses(vec![bundle_id.to_string()])
                .await
                .with_context(|| format!("getBundleStatuses failed: {}", bundle_id))?;

            if let Some(status) = extract_bundle_status(&response) {
                if let Some(err) = &status.err {
                    if !err.is_null() {
                        return Err(anyhow!("Bundle operation error: {}", err));
                    }
                }

                match status.confirmation_status.as_deref() {
                    Some("finalized") => {
                        info!(bundle_id, "Bundle confirmed as finalized");
                        return Ok(());
                    }
                    Some("confirmed") => {
                        debug!(
                            bundle_id,
                            attempt, "Bundle confirmed, awaiting finalization"
                        );
                    }
                    Some(other) => {
                        debug!(
                            bundle_id,
                            status = other,
                            attempt,
                            "Bundle status is tracked"
                        );
                    }
                    None => {
                        debug!(
                            bundle_id,
                            attempt, "Bundle status uncertain, will try again"
                        );
                    }
                }
            }

            if attempt < self.status_poll_attempts {
                sleep(self.status_poll_interval).await;
            }
        }

        Err(anyhow!("Bundle final status could not be obtained"))
    }

    fn bundle_path(&self) -> String {
        if let Some(uuid) = &self.uuid {
            format!("/bundles?uuid={uuid}")
        } else {
            "/bundles".to_string()
        }
    }
}

fn extract_blockhash(tx_b64: &str) -> Result<Hash> {
    let tx_bytes = general_purpose::STANDARD
        .decode(tx_b64)
        .context("bundle tx base64 decode failed")?;
    let versioned: VersionedTransaction =
        bincode::deserialize(&tx_bytes).context("bundle transaction deserialize failed")?;
    Ok(*versioned.message.recent_blockhash())
}

fn extract_inflight_status(response: &Value) -> Option<String> {
    response
        .get("result")?
        .get("value")?
        .as_array()?
        .first()?
        .get("status")?
        .as_str()
        .map(|s| s.to_string())
}

fn extract_bundle_status(response: &Value) -> Option<BundleStatus> {
    let bundle = response.get("result")?.get("value")?.as_array()?.first()?;

    let confirmation_status = bundle
        .get("confirmation_status")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string());

    let err = bundle.get("err").cloned();

    Some(BundleStatus {
        confirmation_status,
        err,
    })
}

fn normalize_base_url(url: &str) -> String {
    let trimmed = url.trim_end_matches('/');
    if trimmed.ends_with("/api/v1") {
        trimmed.to_string()
    } else if trimmed.ends_with("/api") {
        format!("{trimmed}/v1")
    } else {
        format!("{trimmed}/api/v1")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use httpmock::prelude::*;
    use serde_json::json;
    use solana_sdk::signature::Signer;
    use tempfile::NamedTempFile;

    fn write_keypair_file(keypair: &Keypair) -> NamedTempFile {
        let file = NamedTempFile::new().expect("temp keypair file");
        let data = serde_json::to_vec(&keypair.to_bytes().to_vec()).expect("serialize keypair");
        std::fs::write(file.path(), data).expect("write keypair");
        file
    }

    fn build_config(keypair_path: &std::path::Path, relay_url: String) -> AppConfig {
        AppConfig {
            network: crate::config::Network::Mainnet,
            keypair_path: keypair_path.to_path_buf(),
            exec_mode: crate::config::ExecutionMode::Shadow,
            admin_token: "test".to_string(),
            rpc_http_urls: vec!["https://api.mainnet-beta.solana.com".to_string()],
            rpc_ws_urls: vec!["wss://api.mainnet-beta.solana.com".to_string()],
            rpc_timeout_ms: 5_000,
            rpc_max_concurrency: 4,
            rpc_rps: 10,
            priority_fee_microlamports: 1_000,
            max_slippage_bps: 500,
            min_pnl_usd: 0.0,
            daily_stop_loss_usd: 1_000,
            max_notional_usd: 50,
            allow_list: vec![],
            deny_list: vec![],
            jup: crate::config::app::JupConfig {
                base_url: "https://public.jupiterapi.com".to_string(),
                quote_endpoints: vec!["/quote".to_string(), "/v6/quote".to_string()],
                swap_url: "https://public.jupiterapi.com/swap".to_string(),
                api_key: None,
                ..Default::default()
            },
            jito: crate::config::app::JitoConfig {
                enabled: true,
                relay_urls: vec![relay_url],
                tip_lamports: 1_000,
                uuid: None,
                simulate_bundle: true,
                status_poll_interval_ms: 50,
                status_poll_attempts: 3,
            },
            raydium: crate::config::app::RaydiumConfig {
                base_url: Some("https://api.raydium.io".to_string()),
                api_key: None,
                ..Default::default()
            },
            orca: crate::config::app::OrcaConfig {
                base_url: Some("https://api.orca.so".to_string()),
                api_key: None,
            },
            flash_loan: Default::default(),
            oracle: Default::default(),
            auto_run: Default::default(),
            arbitrage: Default::default(),
            http_bind: "0.0.0.0:8080".to_string(),
        }
    }

    fn build_stub_transaction(signer: &Keypair) -> String {
        let ix = system_instruction::transfer(&signer.pubkey(), &signer.pubkey(), 0);
        let mut tx = Transaction::new_with_payer(&[ix], Some(&signer.pubkey()));
        let hash = Hash::new_unique();
        tx.sign(&[signer], hash);
        let versioned: VersionedTransaction = tx.into();
        let bytes = bincode::serialize(&versioned).expect("serialize tx");
        general_purpose::STANDARD.encode(bytes)
    }

    #[tokio::test]
    async fn submit_bundle_success_with_mocked_engine() {
        let server = MockServer::start_async().await;
        let tip_pubkey = Pubkey::new_unique().to_string();
        let tip_response = tip_pubkey.clone();

        server
            .mock_async(|when, then| {
                when.method(POST)
                    .path("/api/v1/bundles")
                    .body_contains("\"method\":\"getTipAccounts\"");
                then.status(200)
                    .json_body(json!({"result": [tip_response]}));
            })
            .await;

        server
            .mock_async(|when, then| {
                when.method(POST)
                    .path("/api/v1/bundles")
                    .body_contains("\"method\":\"simulateBundle\"");
                then.status(200).json_body(json!({"result": {"value": []}}));
            })
            .await;

        server
            .mock_async(|when, then| {
                when.method(POST)
                    .path("/api/v1/bundles")
                    .body_contains("\"method\":\"sendBundle\"");
                then.status(200)
                    .json_body(json!({"result": "bundle-test-id"}));
            })
            .await;

        server
            .mock_async(|when, then| {
                when.method(POST).path("/api/v1/getInflightBundleStatuses");
                then.status(200).json_body(json!({
                    "result": {
                        "value": [
                            {"status": "Landed"}
                        ]
                    }
                }));
            })
            .await;

        server
            .mock_async(|when, then| {
                when.method(POST).path("/api/v1/getBundleStatuses");
                then.status(200).json_body(json!({
                    "result": {
                        "value": [
                            {
                                "confirmation_status": "finalized",
                                "err": null,
                                "transactions": []
                            }
                        ]
                    }
                }));
            })
            .await;

        let signer = Keypair::new();
        let temp_keypair = write_keypair_file(&signer);
        let config = Arc::new(build_config(temp_keypair.path(), server.url("/")));
        let metrics = Arc::new(Metrics::new().expect("metrics"));
        let service = BundleService::new(config, metrics);

        let tx_base64 = build_stub_transaction(&signer);
        let result = service
            .submit_bundle(vec![BundleTx { tx_base64 }])
            .await
            .expect("bundle submission");

        let success = result.expect("jito result");
        assert_eq!(success.bundle_id, "bundle-test-id");
        assert_eq!(success.tip_account.as_deref(), Some(tip_pubkey.as_str()));
    }
}
