#![forbid(unsafe_code)]

#[cfg(test)]
mod tests {
    use crate::dex::traits::{DexConnector, QuoteRequest, QuoteResponse};
    use crate::dex::types::DexSource;
    use crate::metrics::Metrics;
    use crate::mev::engine::ArbitrageEngine;
    use crate::oracle::PriceOracle;
    use anyhow::Result;
    use async_trait::async_trait;
    use std::sync::Arc;

    const SOL_MINT_STR: &str = "So11111111111111111111111111111111111111112";
    const USDC_MINT_STR: &str = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v";

    struct MockRpcClient;

    #[async_trait]
    impl crate::utils::rpc::RpcClient for MockRpcClient {
        async fn get_latest_blockhash(&self) -> anyhow::Result<String> {
            Ok("11111111111111111111111111111111".to_string())
        }

        async fn simulate_transaction(
            &self,
            _tx_base64: &str,
        ) -> anyhow::Result<crate::utils::rpc::SimulationResult> {
            Ok(crate::utils::rpc::SimulationResult {
                success: true,
                compute_units_consumed: 100_000,
                logs: vec!["Program log: Simulation successful".to_string()],
                error: None,
            })
        }

        async fn send_transaction(&self, _tx_base64: &str) -> anyhow::Result<String> {
            Ok("5VERv8NMvzbJMEkV8xnrLkEaWRtSz9CosKDYjCJjBRnbJLgp8uirBgmQpjKhoR4tjF3ZpRzrFmBV6UjKdiSZkQUW".to_string())
        }

        async fn get_account_info(&self, _pubkey: &str) -> anyhow::Result<serde_json::Value> {
            Ok(serde_json::json!({
                "data": ["", "base64"],
                "executable": false,
                "lamports": 1000000000,
                "owner": "11111111111111111111111111111111",
                "rentEpoch": 0
            }))
        }

        async fn send_transaction_race(&self, _tx_base64: &str) -> anyhow::Result<String> {
            Ok("5VERv8NMvzbJMEkV8xnrLkEaWRtSz9CosKDYjCJjBRnbJLgp8uirBgmQpjKhoR4tjF3ZpRzrFmBV6UjKdiSZkQUW".to_string())
        }

        async fn send_transaction_with_fresh_blockhash(
            &self,
            _tx_base64: &str,
        ) -> anyhow::Result<String> {
            Ok("5VERv8NMvzbJMEkV8xnrLkEaWRtSz9CosKDYjCJjBRnbJLgp8uirBgmQpjKhoR4tjF3ZpRzrFmBV6UjKdiSZkQUW".to_string())
        }
    }

    struct GainDex;
    #[async_trait]
    impl DexConnector for GainDex {
        fn source(&self) -> DexSource {
            DexSource::LocalAmm
        }
        async fn quote(&self, req: QuoteRequest) -> Result<QuoteResponse> {
            Ok(QuoteResponse {
                input_mint: req.input_mint,
                output_mint: req.output_mint,
                amount_in_base_units: req.amount_in_base_units,
                amount_out_base_units: req.amount_in_base_units + 1000,
                price_impact_bps: 10,
                fees_total_bps: 5,
                source: DexSource::LocalAmm,
                route_plan: None,
            })
        }
    }
    struct LossDex;
    #[async_trait]
    impl DexConnector for LossDex {
        fn source(&self) -> DexSource {
            DexSource::Raydium
        }
        async fn quote(&self, req: QuoteRequest) -> Result<QuoteResponse> {
            Ok(QuoteResponse {
                input_mint: req.input_mint,
                output_mint: req.output_mint,
                amount_in_base_units: req.amount_in_base_units,
                amount_out_base_units: req.amount_in_base_units - 500,
                price_impact_bps: 20,
                fees_total_bps: 10,
                source: DexSource::LocalAmm,
                route_plan: None,
            })
        }
    }

    struct MockPriceOracle;

    impl PriceOracle for MockPriceOracle {
        fn get_usd_price(&self, mint: &str) -> Result<f64> {
            if mint.eq_ignore_ascii_case("SOL") || mint == SOL_MINT_STR {
                Ok(100.0)
            } else {
                // USDC or any other token defaults to 1.0
                Ok(1.0)
            }
        }
    }

    #[tokio::test]
    async fn profitable_route_has_positive_pnl() {
        let metrics = Arc::new(Metrics::new().unwrap());
        let mock_rpc = Arc::new(MockRpcClient);
        let token_cache = Arc::new(crate::dex::metadata::TokenMetadataCache::new(mock_rpc));
        let oracle: Arc<dyn PriceOracle> = Arc::new(MockPriceOracle);
        let engine = ArbitrageEngine::new(
            vec![Arc::new(GainDex), Arc::new(LossDex)],
            metrics,
            token_cache,
            oracle,
        );
        engine
            .configure_routes(
                &[
                    format!("{}-{}", USDC_MINT_STR, SOL_MINT_STR),
                    format!("{}-{}", SOL_MINT_STR, USDC_MINT_STR),
                ],
                3,
                150,
            )
            .unwrap();
        let best = engine
            .best_two_hop("USDC", "SOL", 1_000_000u128, 50)
            .await
            .unwrap();
        assert!(best.is_some());
        let (_cand, pnl_usd) = best.unwrap();
        assert!(pnl_usd > 0.0);
    }
}
