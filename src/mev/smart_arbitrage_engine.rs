#![forbid(unsafe_code)]

use anyhow::Result;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio::sync::RwLock;
use tracing::{debug, warn};

use super::ata_manager::AtaManager;
use super::profit_calculator::{ProfitAnalysis, ProfitCalculator};
use super::risk_manager::{PriceValidationContext, RiskAssessment, RiskManager, TradeContext};
use crate::dex::traits::{DexConnector, QuoteRequest, QuoteResponse};
use crate::dex::types::DexSource;
use crate::oracle::multi_source::{MultiSourceOracle, PairPriceReport};
use crate::oracle::token_registry::TokenRegistry;
use crate::oracle::types::AsyncPriceOracle;
use async_trait::async_trait;

#[async_trait]
pub trait PriceOracleFacade: AsyncPriceOracle + Send + Sync {
    fn token_registry(&self) -> &TokenRegistry;
    async fn evaluate_pair_price(
        &self,
        base_mint: &str,
        quote_mint: &str,
        dex_price: f64,
    ) -> Result<PairPriceReport>;
}

#[async_trait]
impl PriceOracleFacade for MultiSourceOracle {
    fn token_registry(&self) -> &TokenRegistry {
        self.token_registry()
    }

    async fn evaluate_pair_price(
        &self,
        base_mint: &str,
        quote_mint: &str,
        dex_price: f64,
    ) -> Result<PairPriceReport> {
        MultiSourceOracle::evaluate_pair_price(self, base_mint, quote_mint, dex_price).await
    }
}

struct OracleForProfit {
    inner: Arc<dyn PriceOracleFacade>,
}

impl OracleForProfit {
    fn new(inner: Arc<dyn PriceOracleFacade>) -> Self {
        Self { inner }
    }
}

#[async_trait]
impl AsyncPriceOracle for OracleForProfit {
    async fn get_usd_price_async(&self, mint: &str) -> Result<f64> {
        self.inner.get_usd_price_async(mint).await
    }

    async fn get_usd_price_with_fallback(&self, mint: &str) -> Result<f64> {
        self.inner.get_usd_price_with_fallback(mint).await
    }

    async fn get_price_confidence(&self, mint: &str) -> Result<f64> {
        self.inner.get_price_confidence(mint).await
    }
}

/// Smart arbitrage engine - profit focused with risk management
pub struct SmartArbitrageEngine {
    /// DEX connectors
    dex_connectors: Vec<Arc<dyn DexConnector>>,
    /// Profit calculator
    profit_calculator: ProfitCalculator,
    /// Risk manager
    risk_manager: Arc<RiskManager>,
    /// Fiyat oracle
    price_oracle: Arc<dyn PriceOracleFacade>,
    /// ATA manager
    #[allow(dead_code)]
    ata_manager: AtaManager,
    /// Arbitrage history
    arbitrage_history: Arc<RwLock<Vec<ArbitrageRecord>>>,
    /// Aktif arbitraj durumu
    is_active: Arc<RwLock<bool>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArbitrageRecord {
    pub timestamp: DateTime<Utc>,
    pub strategy: ArbitrageStrategy,
    pub input_mint: String,
    pub output_mint: String,
    pub amount_usd: f64,
    pub profit_analysis: ProfitAnalysis,
    pub risk_assessment: RiskAssessment,
    pub executed: bool,
    pub transaction_signatures: Vec<String>,
    pub actual_pnl_usd: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ArbitrageStrategy {
    /// Single DEX arbitrage (A → B → A)
    SingleDexRoundTrip { dex: String },
    /// DEX'inter-arbitrage (DEX1'den al, DEX2'ye sat)
    CrossDex { buy_dex: String, sell_dex: String },
    /// Triangular arbitrage (A → B → C → A)
    Triangular { intermediate: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArbitrageOpportunity {
    pub strategy: ArbitrageStrategy,
    pub input_mint: String,
    pub output_mint: String,
    pub amount_usd: f64,
    pub profit_analysis: ProfitAnalysis,
    pub risk_assessment: RiskAssessment,
    pub confidence_score: f64,
}

impl SmartArbitrageEngine {
    pub fn new<P>(
        dex_connectors: Vec<Arc<dyn DexConnector>>,
        min_profit_threshold_usd: f64,
        slippage_tolerance_bps: u32,
        risk_manager: Arc<RiskManager>,
        price_oracle: Arc<P>,
    ) -> Self
    where
        P: PriceOracleFacade + 'static,
    {
        let price_oracle: Arc<dyn PriceOracleFacade> = price_oracle;
        let oracle_for_profit: Arc<dyn AsyncPriceOracle> =
            Arc::new(OracleForProfit::new(price_oracle.clone()));

        let profit_calculator = ProfitCalculator::new(
            min_profit_threshold_usd,
            slippage_tolerance_bps,
            5000,  // estimated gas fee
            10000, // jito priority fee
            oracle_for_profit,
        );

        let ata_manager = AtaManager::new();

        Self {
            dex_connectors,
            profit_calculator,
            risk_manager,
            price_oracle,
            ata_manager,
            arbitrage_history: Arc::new(RwLock::new(Vec::new())),
            is_active: Arc::new(RwLock::new(true)),
        }
    }

    /// Scan for arbitrage opportunities
    pub async fn scan_opportunities(
        &self,
        token_pairs: &[(String, String)],
        max_amount_usd: f64,
    ) -> Result<Vec<ArbitrageOpportunity>> {
        if !*self.is_active.read().await {
            return Ok(Vec::new());
        }

        let mut opportunities = Vec::new();

        for (input_mint, output_mint) in token_pairs {
            // Scan for single DEX arbitrage
            if let Ok(single_dex_opps) = self
                .scan_single_dex_arbitrage(input_mint, output_mint, max_amount_usd)
                .await
            {
                opportunities.extend(single_dex_opps);
            }

            // Scan for cross-DEX arbitrage
            if let Ok(cross_dex_opps) = self
                .scan_cross_dex_arbitrage(input_mint, output_mint, max_amount_usd)
                .await
            {
                opportunities.extend(cross_dex_opps);
            }
        }

        // Sort by confidence score
        opportunities.sort_by(|a, b| b.confidence_score.partial_cmp(&a.confidence_score).unwrap());

        Ok(opportunities)
    }

    /// Scan for single DEX arbitrage (A → B → A)
    async fn scan_single_dex_arbitrage(
        &self,
        input_mint: &str,
        output_mint: &str,
        max_amount_usd: f64,
    ) -> Result<Vec<ArbitrageOpportunity>> {
        let mut opportunities = Vec::new();

        for dex_connector in &self.dex_connectors {
            let dex_name = match dex_connector.source() {
                DexSource::Jupiter => "jupiter",
                DexSource::Raydium => "raydium",
                DexSource::Orca => "orca",
                DexSource::LocalAmm => "local_amm",
            };

            // First leg: A → B
            let forward_quote = self
                .get_quote(dex_connector, input_mint, output_mint, max_amount_usd)
                .await?;

            let mut price_validations = Vec::new();
            if let Some(validation) = self.validate_quote_price(dex_name, &forward_quote).await {
                price_validations.push(validation);
            }

            // Second leg: B → A
            let forward_output_tokens = self.base_units_to_tokens(
                &forward_quote.output_mint,
                forward_quote.amount_out_base_units,
            );
            let reverse_quote = self
                .get_quote(
                    dex_connector,
                    output_mint,
                    input_mint,
                    forward_output_tokens,
                )
                .await?;

            if let Some(validation) = self.validate_quote_price(dex_name, &reverse_quote).await {
                price_validations.push(validation);
            }

            // Kâr analizi
            let forward_input_tokens = self.base_units_to_tokens(
                &forward_quote.input_mint,
                forward_quote.amount_in_base_units,
            );
            let reverse_output_tokens = self.base_units_to_tokens(
                &reverse_quote.output_mint,
                reverse_quote.amount_out_base_units,
            );

            let buy_price = if forward_output_tokens <= f64::EPSILON {
                forward_input_tokens
            } else {
                forward_input_tokens / forward_output_tokens
            };
            let sell_price = if forward_output_tokens <= f64::EPSILON {
                0.0
            } else {
                reverse_output_tokens / forward_output_tokens
            };

            let input_price_usd = self
                .price_oracle
                .get_usd_price_with_fallback(&forward_quote.input_mint)
                .await?;
            let amount_usd = forward_input_tokens * input_price_usd;

            let profit_analysis = self.profit_calculator.analyze_arbitrage_profit(
                buy_price,
                sell_price,
                amount_usd,
                dex_name,
                dex_name,
                forward_quote
                    .price_impact_bps
                    .max(reverse_quote.price_impact_bps),
            )?;

            // Risk evaluation
            let slippage_bps = forward_quote
                .price_impact_bps
                .max(reverse_quote.price_impact_bps);
            let risk_context = TradeContext {
                amount_usd,
                expected_profit_usd: profit_analysis.net_profit_usd,
                estimated_slippage_bps: slippage_bps,
                slippage_tolerance_bps: self.profit_calculator.slippage_tolerance_bps,
                expected_profit_base: 0.0,
                price_impact_bps: slippage_bps,
                token_requirements: Vec::new(),
                price_validations: price_validations.clone(),
            };
            let risk_assessment = self.risk_manager.assess_risk(risk_context).await?;

            // Compute confidence score
            let confidence_score =
                self.calculate_confidence_score(&profit_analysis, &risk_assessment);

            if confidence_score > 0.7 {
                opportunities.push(ArbitrageOpportunity {
                    strategy: ArbitrageStrategy::SingleDexRoundTrip {
                        dex: dex_name.to_string(),
                    },
                    input_mint: input_mint.to_string(),
                    output_mint: output_mint.to_string(),
                    amount_usd,
                    profit_analysis,
                    risk_assessment,
                    confidence_score,
                });
            }
        }

        Ok(opportunities)
    }

    /// Scan for cross-DEX arbitrage (buy on DEX1, sell on DEX2)
    async fn scan_cross_dex_arbitrage(
        &self,
        input_mint: &str,
        output_mint: &str,
        max_amount_usd: f64,
    ) -> Result<Vec<ArbitrageOpportunity>> {
        let mut opportunities = Vec::new();

        // Iterate over all DEX pairs
        for i in 0..self.dex_connectors.len() {
            for j in 0..self.dex_connectors.len() {
                if i == j {
                    continue; // Skip identical DEXs
                }

                let buy_dex = &self.dex_connectors[i];
                let sell_dex = &self.dex_connectors[j];

                let buy_dex_name = match buy_dex.source() {
                    DexSource::Jupiter => "jupiter",
                    DexSource::Raydium => "raydium",
                    DexSource::Orca => "orca",
                    DexSource::LocalAmm => "local_amm",
                };

                let sell_dex_name = match sell_dex.source() {
                    DexSource::Jupiter => "jupiter",
                    DexSource::Raydium => "raydium",
                    DexSource::Orca => "orca",
                    DexSource::LocalAmm => "local_amm",
                };

                // Buy quote
                let buy_quote = self
                    .get_quote(buy_dex, input_mint, output_mint, max_amount_usd)
                    .await?;

                let mut price_validations = Vec::new();
                if let Some(validation) = self.validate_quote_price(buy_dex_name, &buy_quote).await
                {
                    price_validations.push(validation);
                }

                // Sell quote
                let buy_output_tokens = self
                    .base_units_to_tokens(&buy_quote.output_mint, buy_quote.amount_out_base_units);
                let sell_quote = self
                    .get_quote(sell_dex, output_mint, input_mint, buy_output_tokens)
                    .await?;

                if let Some(validation) =
                    self.validate_quote_price(sell_dex_name, &sell_quote).await
                {
                    price_validations.push(validation);
                }

                // REAL PROFIT ANALYSIS - Use actual prices
                let buy_input_tokens = self
                    .base_units_to_tokens(&buy_quote.input_mint, buy_quote.amount_in_base_units);
                let sell_output_tokens = self.base_units_to_tokens(
                    &sell_quote.output_mint,
                    sell_quote.amount_out_base_units,
                );

                let buy_price_per_unit = if buy_output_tokens <= f64::EPSILON {
                    buy_input_tokens
                } else {
                    buy_input_tokens / buy_output_tokens
                };
                let sell_price_per_unit = if buy_output_tokens <= f64::EPSILON {
                    0.0
                } else {
                    sell_output_tokens / buy_output_tokens
                };

                let input_price_usd = self
                    .price_oracle
                    .get_usd_price_with_fallback(&buy_quote.input_mint)
                    .await?;
                let amount_usd = buy_input_tokens * input_price_usd;

                let profit_analysis = self.profit_calculator.analyze_arbitrage_profit(
                    buy_price_per_unit,
                    sell_price_per_unit,
                    amount_usd,
                    buy_dex_name,
                    sell_dex_name,
                    buy_quote.price_impact_bps.max(sell_quote.price_impact_bps),
                )?;

                // Risk evaluation
                let slippage_bps = buy_quote.price_impact_bps.max(sell_quote.price_impact_bps);
                let risk_context = TradeContext {
                    amount_usd,
                    expected_profit_usd: profit_analysis.net_profit_usd,
                    estimated_slippage_bps: slippage_bps,
                    slippage_tolerance_bps: self.profit_calculator.slippage_tolerance_bps,
                    expected_profit_base: 0.0,
                    price_impact_bps: slippage_bps,
                    token_requirements: Vec::new(),
                    price_validations: price_validations.clone(),
                };
                let risk_assessment = self.risk_manager.assess_risk(risk_context).await?;

                // Confidence score
                let confidence_score =
                    self.calculate_confidence_score(&profit_analysis, &risk_assessment);

                if confidence_score > 0.7 {
                    opportunities.push(ArbitrageOpportunity {
                        strategy: ArbitrageStrategy::CrossDex {
                            buy_dex: buy_dex_name.to_string(),
                            sell_dex: sell_dex_name.to_string(),
                        },
                        input_mint: input_mint.to_string(),
                        output_mint: output_mint.to_string(),
                        amount_usd,
                        profit_analysis,
                        risk_assessment,
                        confidence_score,
                    });
                }
            }
        }

        Ok(opportunities)
    }

    /// Quote al
    async fn get_quote(
        &self,
        dex_connector: &Arc<dyn DexConnector>,
        input_mint: &str,
        output_mint: &str,
        amount_in_tokens: f64,
    ) -> Result<QuoteResponse> {
        let amount_base_units = self.tokens_to_base_units(input_mint, amount_in_tokens);

        let request = QuoteRequest {
            input_mint: input_mint.to_string(),
            output_mint: output_mint.to_string(),
            amount_in_base_units: amount_base_units,
            max_slippage_bps: 50,
            max_accounts: Some(10),
            only_direct_routes: Some(true),
        };

        dex_connector.quote(request).await
    }

    fn tokens_to_base_units(&self, mint: &str, amount: f64) -> u128 {
        let decimals = self
            .price_oracle
            .token_registry()
            .decimals(mint)
            .unwrap_or(6);
        let scale = 10f64.powi(decimals as i32);
        let raw = (amount * scale).round().clamp(0.0, u128::MAX as f64);
        raw as u128
    }

    fn base_units_to_tokens(&self, mint: &str, amount: u128) -> f64 {
        let decimals = self
            .price_oracle
            .token_registry()
            .decimals(mint)
            .unwrap_or(6);
        amount as f64 / 10f64.powi(decimals as i32)
    }

    /// Compute confidence score
    fn calculate_confidence_score(
        &self,
        profit_analysis: &ProfitAnalysis,
        risk_assessment: &RiskAssessment,
    ) -> f64 {
        let mut score = 0.0;

        // Profit factor
        if profit_analysis.net_profit_usd > 0.0 {
            score += 0.4;
        }

        // Profit ratio factor
        if profit_analysis.profit_percentage > 0.1 {
            score += 0.3;
        }

        // Risk factor
        if risk_assessment.approved {
            score += 0.3;
        }

        score
    }

    async fn validate_quote_price(
        &self,
        dex_name: &str,
        quote: &QuoteResponse,
    ) -> Option<PriceValidationContext> {
        let registry = self.price_oracle.token_registry();
        let input_decimals = match registry.decimals(&quote.input_mint) {
            Some(value) => value,
            None => {
                debug!(
                    dex = %dex_name,
                    input = %quote.input_mint,
                    "Price verification was skipped because token decimal could not be found"
                );
                return None;
            }
        };
        let output_decimals = match registry.decimals(&quote.output_mint) {
            Some(value) => value,
            None => {
                debug!(
                    dex = %dex_name,
                    output = %quote.output_mint,
                    "Price verification was skipped because token decimal could not be found"
                );
                return None;
            }
        };

        let dex_price =
            match Self::compute_dex_price_from_decimals(quote, input_decimals, output_decimals) {
                Some(price) => price,
                None => return None,
            };

        match self
            .price_oracle
            .evaluate_pair_price(&quote.input_mint, &quote.output_mint, dex_price)
            .await
        {
            Ok(report) => {
                let context = PriceValidationContext {
                    dex: dex_name.to_string(),
                    input_mint: quote.input_mint.clone(),
                    output_mint: quote.output_mint.clone(),
                    dex_price,
                    reference_price: report.reference_price,
                    deviation_bps: report.deviation_bps,
                    threshold_bps: report.threshold_bps,
                    within_threshold: report.within_threshold,
                    source_count: report.base.sources.len() + report.quote.sources.len(),
                };

                if context.within_threshold {
                    debug!(
                        dex = %context.dex,
                        input = %context.input_mint,
                        output = %context.output_mint,
                        deviation_bps = context.deviation_bps,
                        "DEX price is in the reference range"
                    );
                } else {
                    warn!(
                        dex = %context.dex,
                        input = %context.input_mint,
                        output = %context.output_mint,
                        deviation_bps = context.deviation_bps,
                        threshold_bps = context.threshold_bps,
                        "DEX price deviates from reference oracle"
                    );
                }

                Some(context)
            }
            Err(err) => {
                warn!(
                    dex = %dex_name,
                    input = %quote.input_mint,
                output = %quote.output_mint,
                    error = %err,
                    "Could not verify price"
                );
                None
            }
        }
    }

    fn compute_dex_price_from_decimals(
        quote: &QuoteResponse,
        input_decimals: u8,
        output_decimals: u8,
    ) -> Option<f64> {
        let input_scale = 10f64.powi(input_decimals as i32);
        let output_scale = 10f64.powi(output_decimals as i32);
        let input_amount = quote.amount_in_base_units as f64 / input_scale;
        let output_amount = quote.amount_out_base_units as f64 / output_scale;
        if input_amount <= f64::EPSILON {
            return None;
        }
        Some(output_amount / input_amount)
    }

    /// Append arbitrage record
    pub async fn add_arbitrage_record(&self, record: ArbitrageRecord) -> Result<()> {
        let mut history = self.arbitrage_history.write().await;
        history.push(record);

        // Keep the most recent 100 records
        if history.len() > 100 {
            history.remove(0);
        }

        Ok(())
    }

    /// Retrieve arbitrage history
    pub async fn get_arbitrage_history(&self) -> Result<Vec<ArbitrageRecord>> {
        let history = self.arbitrage_history.read().await;
        Ok(history.clone())
    }

    /// Motoru durdur
    pub async fn stop(&self) -> Result<()> {
        *self.is_active.write().await = false;
        tracing::info!("Smart arbitrage engine durduruldu");
        Ok(())
    }

    /// Start the engine
    pub async fn start(&self) -> Result<()> {
        *self.is_active.write().await = true;
        tracing::info!("Smart arbitrage engine launched");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dex::traits::{DexConnector, QuoteRequest, QuoteResponse};
    use crate::dex::types::DexSource;

    struct MockDex;
    #[async_trait::async_trait]
    impl DexConnector for MockDex {
        fn source(&self) -> DexSource {
            DexSource::LocalAmm
        }
        async fn quote(&self, req: QuoteRequest) -> Result<QuoteResponse> {
            let input_mint = req.input_mint;
            let output_mint = req.output_mint;
            let price_impact_bps = if input_mint == "USDC" && output_mint == "SOL" {
                5
            } else {
                500
            };
            Ok(QuoteResponse {
                input_mint,
                output_mint,
                amount_in_base_units: req.amount_in_base_units,
                amount_out_base_units: req.amount_in_base_units + 1000,
                price_impact_bps,
                fees_total_bps: 25,
                source: DexSource::LocalAmm,
                route_plan: None,
            })
        }
    }

    use crate::mev::risk_manager::{RiskManagerConfig, RiskManagerInit};
    use crate::oracle::multi_source::MultiSourceOracle;
    use crate::oracle::token_registry::TokenRegistry;
    use crate::oracle::types::AsyncPriceOracle;
    use async_trait::async_trait;
    use reqwest::Client;
    use solana_client::rpc_client::RpcClient;
    use std::time::Duration;

    struct MockOracle;

    #[async_trait]
    impl AsyncPriceOracle for MockOracle {
        async fn get_usd_price_async(&self, mint: &str) -> Result<f64> {
            self.get_usd_price_with_fallback(mint).await
        }

        async fn get_usd_price_with_fallback(&self, mint: &str) -> Result<f64> {
            match mint {
                "So11111111111111111111111111111111111111112" => Ok(100.0),
                "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v" => Ok(1.0),
                _ => Err(anyhow::anyhow!("unknown mint")),
            }
        }

        async fn get_price_confidence(&self, _mint: &str) -> Result<f64> {
            Ok(0.9)
        }
    }

    async fn build_test_risk_manager() -> Arc<RiskManager> {
        let config = RiskManagerConfig {
            tracked_tokens: Vec::new(),
            ..Default::default()
        };
        let rpc_client = Arc::new(RpcClient::new_mock("succeeds".to_string()));
        let oracle: Arc<dyn AsyncPriceOracle> = Arc::new(MockOracle);
        let state_path = std::env::temp_dir().join(format!(
            "smart_engine_risk_{}.json",
            Utc::now().timestamp_nanos_opt().unwrap_or(0)
        ));

        let init = RiskManagerInit {
            config,
            wallet_pubkey: solana_sdk::pubkey::Pubkey::default(),
            rpc_client,
            price_oracle: oracle,
            state_path,
        };
        Arc::new(RiskManager::new(init).await.unwrap())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_opportunity_scanning() {
        let risk_manager = build_test_risk_manager().await;
        let rpc_client = Arc::new(RpcClient::new_mock("succeeds".to_string()));
        let http_client = Client::builder()
            .timeout(Duration::from_millis(500))
            .build()
            .unwrap();
        let price_oracle = Arc::new(MultiSourceOracle::from_parts(
            rpc_client,
            http_client,
            TokenRegistry::default(),
            vec!["https://public.jupiterapi.com/quote".to_string()],
            None,
        ));

        let engine = SmartArbitrageEngine::new(
            vec![Arc::new(MockDex)],
            1.0, // min profit threshold
            50,  // slippage tolerance
            risk_manager,
            price_oracle,
        );

        let opportunities = engine
            .scan_opportunities(&[("USDC".to_string(), "SOL".to_string())], 100.0)
            .await
            .unwrap();

        assert!(opportunities.is_empty());
    }
}
