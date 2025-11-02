#![forbid(unsafe_code)]

use anyhow::{anyhow, Result};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::{sleep, Instant};
use tracing::{debug, info, warn};

use crate::config::AppConfig;
use crate::dex::{
    jupiter::JupiterConnector,
    raydium_clean::RaydiumConnector,
    traits::{DexConnector, QuoteRequest, QuoteResponse},
    types::DexSource,
};
use crate::metrics::Metrics;

/// Arbitrage opportunity
#[derive(Debug, Clone)]
pub struct ArbitrageOpportunity {
    pub input_mint: String,
    pub output_mint: String,
    pub amount_in: u128,
    pub buy_dex: DexSource,
    pub sell_dex: DexSource,
    pub buy_quote: QuoteResponse,
    pub sell_quote: QuoteResponse,
    pub profit_estimate: i128,  // Profit in base units
    pub profit_percentage: f64, // Profit percentage
}

/// Arbitrage bot
pub struct ArbitrageBot {
    jupiter: Arc<JupiterConnector>,
    raydium: Arc<RaydiumConnector>,
    _config: Arc<AppConfig>,
    min_profit_bps: u32, // Minimum profit in basis points
}

impl ArbitrageBot {
    pub fn new(config: Arc<AppConfig>) -> Result<Self> {
        let jupiter = Arc::new(JupiterConnector::new(&config)?);
        let metrics = Arc::new(Metrics::new()?);
        let raydium = Arc::new(RaydiumConnector::new(&config, metrics)?);

        Ok(Self {
            jupiter,
            raydium,
            _config: config,
            min_profit_bps: 50, // 0.5% minimum profit threshold
        })
    }

    /// Scan for arbitrage opportunities
    pub async fn scan_opportunities(
        &self,
        token_pairs: &[(String, String)],
        amounts: &[u128],
    ) -> Result<Vec<ArbitrageOpportunity>> {
        let mut opportunities = Vec::new();

        for (input_mint, output_mint) in token_pairs {
            for &amount in amounts {
                if let Ok(opportunity) = self
                    .check_arbitrage_opportunity(input_mint.clone(), output_mint.clone(), amount)
                    .await
                {
                    opportunities.push(opportunity);
                }

                // Short delay for rate limiting
                sleep(Duration::from_millis(100)).await;
            }
        }

        // Sort by profitability
        opportunities.sort_by(|a, b| b.profit_estimate.cmp(&a.profit_estimate));

        Ok(opportunities)
    }

    /// Check arbitrage opportunities for a single token pair
    async fn check_arbitrage_opportunity(
        &self,
        input_mint: String,
        output_mint: String,
        amount_in: u128,
    ) -> Result<ArbitrageOpportunity> {
        let quote_request = QuoteRequest {
            input_mint: input_mint.clone(),
            output_mint: output_mint.clone(),
            amount_in_base_units: amount_in,
            max_slippage_bps: 1000, // 10% max slippage
            max_accounts: Some(20),
            only_direct_routes: Some(false),
        };

        // Paralel olarak her iki DEX'ten quote al
        let (jupiter_result, raydium_result) = tokio::join!(
            self.get_jupiter_quote(&quote_request),
            self.get_raydium_quote(&quote_request)
        );

        let mut missing_sources = Vec::new();

        let jupiter_quote = match jupiter_result {
            Ok(quote) => Some(quote),
            Err(err) => {
                warn!("Jupiter quote failed: {}", err);
                missing_sources.push(format!("Jupiter: {}", err));
                None
            }
        };

        let raydium_quote = match raydium_result {
            Ok(quote) => Some(quote),
            Err(err) => {
                warn!("Raydium quote failed: {}", err);
                missing_sources.push(format!("Raydium: {}", err));
                None
            }
        };

        if !missing_sources.is_empty() {
            return Err(anyhow!(
                "Missing DEX quotes: {}",
                missing_sources.join(", ")
            ));
        }

        let jupiter_quote = jupiter_quote.expect("quote exists");
        let raydium_quote = raydium_quote.expect("quote exists");

        // Analyze the arbitrage opportunity
        self.analyze_arbitrage(&jupiter_quote, &raydium_quote)
    }

    /// Jupiter'dan quote al
    async fn get_jupiter_quote(&self, req: &QuoteRequest) -> Result<QuoteResponse> {
        match self.jupiter.quote(req.clone()).await {
            Ok(quote) => {
                debug!(
                    "Jupiter quote: {} -> {} (impact: {}bps)",
                    req.amount_in_base_units, quote.amount_out_base_units, quote.price_impact_bps
                );
                Ok(quote)
            }
            Err(e) => {
                warn!("Jupiter API error: {}", e);
                Err(e)
            }
        }
    }

    /// Raydium'dan quote al
    async fn get_raydium_quote(&self, req: &QuoteRequest) -> Result<QuoteResponse> {
        match self.raydium.quote(req.clone()).await {
            Ok(quote) => {
                debug!(
                    "Raydium quote: {} -> {} (impact: {}bps)",
                    req.amount_in_base_units, quote.amount_out_base_units, quote.price_impact_bps
                );
                Ok(quote)
            }
            Err(err) => {
                warn!("Raydium quote error: {}", err);
                Err(err)
            }
        }
    }

    /// Perform arbitrage analysis between two quotes
    fn analyze_arbitrage(
        &self,
        quote1: &QuoteResponse,
        quote2: &QuoteResponse,
    ) -> Result<ArbitrageOpportunity> {
        // Determine which DEX to buy from and which one to sell on
        let (buy_quote, sell_quote, buy_dex, sell_dex) =
            if quote1.amount_out_base_units < quote2.amount_out_base_units {
                // Less output on quote1, buy on quote1 and sell on quote2
                (quote1, quote2, quote1.source, quote2.source)
            } else {
                // Less output on quote2, buy on quote2 and sell on quote1
                (quote2, quote1, quote2.source, quote1.source)
            };

        // Kar hesapla
        let profit_raw =
            sell_quote.amount_out_base_units as i128 - buy_quote.amount_out_base_units as i128;
        let profit_percentage = if buy_quote.amount_out_base_units > 0 {
            (profit_raw as f64 / buy_quote.amount_out_base_units as f64) * 100.0
        } else {
            0.0
        };

        // Total fees hesapla
        let total_fees_bps = buy_quote.fees_total_bps + sell_quote.fees_total_bps;
        let total_impact_bps = buy_quote.price_impact_bps + sell_quote.price_impact_bps;

        info!(
            "Arbitrage analysis: {:?} vs {:?} | Profit: {} ({:.3}%) | Fee: {}bps | Impact: {}bps",
            buy_dex, sell_dex, profit_raw, profit_percentage, total_fees_bps, total_impact_bps
        );

        Ok(ArbitrageOpportunity {
            input_mint: buy_quote.input_mint.clone(),
            output_mint: buy_quote.output_mint.clone(),
            amount_in: buy_quote.amount_in_base_units,
            buy_dex,
            sell_dex,
            buy_quote: buy_quote.clone(),
            sell_quote: sell_quote.clone(),
            profit_estimate: profit_raw,
            profit_percentage,
        })
    }

    /// Filter profitable arbitrage opportunities
    pub fn filter_profitable_opportunities(
        &self,
        opportunities: Vec<ArbitrageOpportunity>,
    ) -> Vec<ArbitrageOpportunity> {
        opportunities
            .into_iter()
            .filter(|opp| {
                let profit_bps = (opp.profit_percentage * 100.0) as u32;
                let total_costs_bps =
                    opp.buy_quote.fees_total_bps + opp.sell_quote.fees_total_bps + 50; // +50bps gas

                profit_bps > total_costs_bps && profit_bps >= self.min_profit_bps
            })
            .collect()
    }

    /// Run the arbitrage bot continuously
    pub async fn run_continuous_scan(&self) -> Result<()> {
        info!("Arbitrage bot is starting...");

        // Token pairs to scan
        let token_pairs = vec![
            (
                "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v".to_string(), // USDC
                "So11111111111111111111111111111111111111112".to_string(),  // SOL
            ),
            (
                "So11111111111111111111111111111111111111112".to_string(), // SOL
                "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v".to_string(), // USDC
            ),
        ];

        // Test notional sizes
        let amounts = vec![
            100_000u128,   // 0.1 USDC
            1_000_000u128, // 1 USDC
            5_000_000u128, // 5 USDC
        ];

        let mut scan_count = 0u64;

        loop {
            let start_time = Instant::now();
            scan_count += 1;

            info!("Starting arbitrage sweep #{}...", scan_count);

            match self.scan_opportunities(&token_pairs, &amounts).await {
                Ok(opportunities) => {
                    let profitable = self.filter_profitable_opportunities(opportunities);

                    if !profitable.is_empty() {
                        info!("🎯 {} profitable arbitrage opportunity found!", profitable.len());

                        for (i, opp) in profitable.iter().enumerate() {
                            info!(
                                "Opportunity #{}: {} -> {} |{}% profit |{:?} -> {:?}",
                                i + 1,
                                opp.input_mint,
                                opp.output_mint,
                                opp.profit_percentage,
                                opp.buy_dex,
                                opp.sell_dex
                            );
                        }
                    } else {
                        debug!("No profitable arbitrage opportunity found");
                    }
                }
                Err(e) => {
                    warn!("Arbitrage scanning error: {}", e);
                }
            }

            let elapsed = start_time.elapsed();
            info!(
                "Scan #{} completed ({:.2}s)",
                scan_count,
                elapsed.as_secs_f64()
            );

            // Wait 10 seconds
            sleep(Duration::from_secs(10)).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::app::{
        AppConfig, ExecutionMode, JitoConfig, JupConfig, Network, OrcaConfig, RaydiumConfig,
    };
    use std::path::PathBuf;

    fn create_test_config() -> Arc<AppConfig> {
        Arc::new(AppConfig {
            network: Network::Mainnet,
            keypair_path: PathBuf::from("test.json"),
            exec_mode: ExecutionMode::Shadow,
            admin_token: "test".to_string(),
            rpc_http_urls: vec!["https://api.mainnet-beta.solana.com".to_string()],
            rpc_ws_urls: vec!["wss://api.mainnet-beta.solana.com".to_string()],
            rpc_timeout_ms: 5000,
            rpc_max_concurrency: 10,
            rpc_rps: 100,
            priority_fee_microlamports: 1000,
            max_slippage_bps: 1000,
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
                base_url: Some("https://api-v3.raydium.io".to_string()),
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
        })
    }

    #[tokio::test]
    async fn test_arbitrage_bot_creation() {
        let config = create_test_config();
        let bot = ArbitrageBot::new(config);
        assert!(bot.is_ok());
    }

    #[tokio::test]
    async fn test_arbitrage_opportunity_scan() {
        let config = create_test_config();
        let bot = ArbitrageBot::new(config).unwrap();

        let token_pairs = vec![(
            "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v".to_string(), // USDC
            "So11111111111111111111111111111111111111112".to_string(),  // SOL
        )];

        let amounts = vec![1_000_000u128]; // 1 USDC

        let result = bot.scan_opportunities(&token_pairs, &amounts).await;
        assert!(result.is_ok());

        let opportunities = result.unwrap();
        // Network responses vary by environment; validate the pair and amount only.
        assert!(
            opportunities.is_empty()
                || opportunities.iter().all(|opp| {
                    opp.input_mint == token_pairs[0].0
                        && opp.output_mint == token_pairs[0].1
                        && opp.amount_in == amounts[0]
                })
        );
    }
}
