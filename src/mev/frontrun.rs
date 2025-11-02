#![forbid(unsafe_code)]

use anyhow::Result;
use std::sync::Arc;

use crate::config::AppConfig;
use crate::metrics::Metrics;
use crate::mev::bundle::{BundleService, BundleTx};

pub struct FrBrEngine {
    _cfg: Arc<AppConfig>,
    _metrics: Arc<Metrics>,
    bundle: BundleService,
}

impl FrBrEngine {
    pub fn new(cfg: Arc<AppConfig>, metrics: Arc<Metrics>) -> Self {
        let bundle = BundleService::new(cfg.clone(), metrics.clone());
        Self {
            _cfg: cfg,
            _metrics: metrics,
            bundle,
        }
    }

    pub async fn try_bundle(
        &self,
        _victim_tx_b64: Option<String>,
        my_txs_b64: Vec<String>,
        min_profit_usd: f64,
    ) -> Result<bool> {
        // Optional victim transaction analysis (currently skipped)
        if min_profit_usd <= 0.0 {
            return Ok(false);
        }
        let txs = my_txs_b64
            .into_iter()
            .map(|t| BundleTx { tx_base64: t })
            .collect();
        let _ = self.bundle.submit_bundle(txs).await?;
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::app::{JitoConfig, JupConfig, OrcaConfig, RaydiumConfig};

    #[tokio::test]
    async fn submits_bundle_stub_ok() {
        let cfg = Arc::new(create_test_config());
        let metrics = Arc::new(crate::metrics::Metrics::new().unwrap());
        let eng = FrBrEngine::new(cfg, metrics);
        let ok = eng
            .try_bundle(None, vec!["dGVzdA==".into()], 1.0)
            .await
            .unwrap();
        assert!(ok);
    }

    fn create_test_config() -> AppConfig {
        AppConfig {
            network: crate::config::Network::Mainnet,
            keypair_path: std::path::PathBuf::from("test.json"),
            exec_mode: crate::config::ExecutionMode::Shadow,
            admin_token: "test_token".to_string(),
            rpc_http_urls: vec!["https://api.mainnet-beta.solana.com".to_string()],
            rpc_ws_urls: vec!["wss://api.mainnet-beta.solana.com".to_string()],
            rpc_timeout_ms: 5000,
            rpc_max_concurrency: 10,
            rpc_rps: 100,
            priority_fee_microlamports: 1000,
            max_slippage_bps: 200,
            min_pnl_usd: 0.0,
            daily_stop_loss_usd: 500,
            max_notional_usd: 10000,
            allow_list: vec![],
            deny_list: vec![],
            jup: JupConfig {
                base_url: "https://public.jupiterapi.com".to_string(),
                quote_endpoints: vec!["/quote".to_string(), "/v6/quote".to_string()],
                swap_url: "https://public.jupiterapi.com/swap".to_string(),
                api_key: None,
                ..Default::default()
            },
            jito: JitoConfig::default(),
            raydium: RaydiumConfig {
                base_url: Some("https://api.raydium.io".to_string()),
                api_key: None,
                ..Default::default()
            },
            orca: OrcaConfig {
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
}
