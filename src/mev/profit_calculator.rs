#![forbid(unsafe_code)]

use anyhow::{anyhow, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;

use crate::oracle::types::AsyncPriceOracle;

const SOL_MINT: &str = "So11111111111111111111111111111111111111112";

/// Profit calculation engine - accounts for every cost component
#[derive(Clone)]
pub struct ProfitCalculator {
    /// Minimum profit threshold (USD)
    pub min_profit_threshold_usd: f64,
    /// Slippage tolerance (bps)
    pub slippage_tolerance_bps: u32,
    /// Gas fee tahmini (lamports)
    pub estimated_gas_fee_lamports: u64,
    /// Jito priority fee (lamports)
    pub jito_priority_fee_lamports: u64,
    /// DEX fee rates (bps)
    pub dex_fee_rates: HashMap<String, u32>,
    price_oracle: Arc<dyn AsyncPriceOracle>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProfitAnalysis {
    /// Gross profit (USD)
    pub gross_profit_usd: f64,
    /// Toplam maliyetler (USD)
    pub total_costs_usd: f64,
    /// Net kâr (USD)
    pub net_profit_usd: f64,
    /// Profit ratio (%)
    pub profit_percentage: f64,
    /// Risk skoru (0-1)
    pub risk_score: f64,
    /// Recommended action
    pub recommended_action: RecommendedAction,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RecommendedAction {
    Execute,
    Skip { reason: String },
    Wait { reason: String },
}

impl ProfitCalculator {
    pub fn new(
        min_profit_threshold_usd: f64,
        slippage_tolerance_bps: u32,
        estimated_gas_fee_lamports: u64,
        jito_priority_fee_lamports: u64,
        price_oracle: Arc<dyn AsyncPriceOracle>,
    ) -> Self {
        let mut dex_fee_rates = HashMap::new();
        dex_fee_rates.insert("jupiter".to_string(), 25); // 0.25%
        dex_fee_rates.insert("raydium".to_string(), 25); // 0.25%
        dex_fee_rates.insert("orca".to_string(), 30); // 0.30%

        Self {
            min_profit_threshold_usd,
            slippage_tolerance_bps,
            estimated_gas_fee_lamports,
            jito_priority_fee_lamports,
            dex_fee_rates,
            price_oracle,
        }
    }

    /// Analyze arbitrage profit
    pub fn analyze_arbitrage_profit(
        &self,
        buy_price: f64,
        sell_price: f64,
        amount_usd: f64,
        buy_dex: &str,
        sell_dex: &str,
        price_impact_bps: u32,
    ) -> Result<ProfitAnalysis> {
        // Compute gross profit based on the change in price ratios
        let gross_profit_usd = if buy_price.abs() <= f64::EPSILON {
            0.0
        } else {
            let price_ratio = sell_price / buy_price;
            amount_usd * (price_ratio - 1.0)
        };

        // Maliyetleri hesapla
        let buy_fee_usd = self.calculate_dex_fee(amount_usd, buy_dex);
        let sell_fee_usd = self.calculate_dex_fee(amount_usd, sell_dex);
        let slippage_cost_usd = self.calculate_slippage_cost(amount_usd, price_impact_bps);
        let gas_cost_usd = self.lamports_to_usd(self.estimated_gas_fee_lamports);
        let jito_cost_usd = self.lamports_to_usd(self.jito_priority_fee_lamports);

        let total_costs_usd =
            buy_fee_usd + sell_fee_usd + slippage_cost_usd + gas_cost_usd + jito_cost_usd;

        // Net kâr
        let net_profit_usd = gross_profit_usd - total_costs_usd;
        let profit_percentage = if amount_usd > 0.0 {
            (net_profit_usd / amount_usd) * 100.0
        } else {
            0.0
        };

        // Risk skoru hesapla
        let risk_score = self.calculate_risk_score(price_impact_bps, amount_usd);

        // Recommended action
        let recommended_action = self.determine_recommended_action(
            net_profit_usd,
            profit_percentage,
            risk_score,
            price_impact_bps,
        );

        Ok(ProfitAnalysis {
            gross_profit_usd,
            total_costs_usd,
            net_profit_usd,
            profit_percentage,
            risk_score,
            recommended_action,
        })
    }

    /// Async profit analysis - derives real pricing from quotes
    pub async fn analyze_arbitrage_profit_from_quotes(
        &self,
        buy_quote: &crate::dex::traits::QuoteResponse,
        sell_quote: &crate::dex::traits::QuoteResponse,
        amount_usd: f64,
        _buy_dex: &str,
        _sell_dex: &str,
    ) -> Result<ProfitAnalysis> {
        // Calculate the actual price from quotes
        let buy_price_per_unit =
            buy_quote.amount_out_base_units as f64 / buy_quote.amount_in_base_units as f64;
        let sell_price_per_unit =
            sell_quote.amount_out_base_units as f64 / sell_quote.amount_in_base_units as f64;

        // Compute gross profit from the change in price ratio
        let gross_profit_usd = if buy_price_per_unit.abs() <= f64::EPSILON {
            0.0
        } else {
            let price_ratio = sell_price_per_unit / buy_price_per_unit;
            amount_usd * (price_ratio - 1.0)
        };

        // Dinamik fee'leri kullan (quote'lardan)
        let buy_fee_usd = (buy_quote.fees_total_bps as f64 / 10000.0) * amount_usd;
        let sell_fee_usd = (sell_quote.fees_total_bps as f64 / 10000.0) * amount_usd;

        tracing::debug!(
            "DEX fees: buy={:.6} USD ({} bps), sell={:.6} USD ({} bps)",
            buy_fee_usd,
            buy_quote.fees_total_bps,
            sell_fee_usd,
            sell_quote.fees_total_bps
        );

        // Slippage maliyeti
        let avg_price_impact = (buy_quote.price_impact_bps + sell_quote.price_impact_bps) / 2;
        let slippage_cost_usd = self.calculate_slippage_cost(amount_usd, avg_price_impact);

        // Gas maliyeti (multi-source oracle ile)
        let sol_price = match self.get_real_time_sol_price().await {
            Ok(price) => price,
            Err(e) => {
                tracing::error!("Could not get SOL price, transaction canceled: {}", e);
                return Err(anyhow::anyhow!("LEFT oracle error: {}", e));
            }
        };
        // Gas fee should stay very low (5k lamports = 0.000005 SOL)
        let gas_cost_usd = (self.estimated_gas_fee_lamports as f64 / 1_000_000_000.0) * sol_price;
        let jito_cost_usd = (self.jito_priority_fee_lamports as f64 / 1_000_000_000.0) * sol_price;

        tracing::debug!(
            "Gas costs: gas={:.6} USD, jito={:.6} USD, total_gas={:.6} USD",
            gas_cost_usd,
            jito_cost_usd,
            gas_cost_usd + jito_cost_usd
        );

        let total_costs_usd =
            buy_fee_usd + sell_fee_usd + slippage_cost_usd + gas_cost_usd + jito_cost_usd;

        // Net kâr
        let net_profit_usd = gross_profit_usd - total_costs_usd;
        let profit_percentage = if amount_usd > 0.0 {
            (net_profit_usd / amount_usd) * 100.0
        } else {
            0.0
        };

        // Risk skoru hesapla
        let risk_score = self.calculate_risk_score(avg_price_impact, amount_usd);

        // Recommended action
        let recommended_action = self
            .determine_recommended_action_async(
                net_profit_usd,
                profit_percentage,
                risk_score,
                avg_price_impact,
            )
            .await;

        Ok(ProfitAnalysis {
            gross_profit_usd,
            total_costs_usd,
            net_profit_usd,
            profit_percentage,
            risk_score,
            recommended_action,
        })
    }

    /// Async recommended action belirleme
    async fn determine_recommended_action_async(
        &self,
        net_profit_usd: f64,
        profit_percentage: f64,
        risk_score: f64,
        price_impact_bps: u32,
    ) -> RecommendedAction {
        // Wait if we cannot fetch the SOL price
        if self.get_real_time_sol_price().await.is_err() {
            return RecommendedAction::Wait {
                reason: "Unable to get SOL price - oracle issue".to_string(),
            };
        }

        // Excessive slippage
        if price_impact_bps > self.slippage_tolerance_bps * 2 {
            return RecommendedAction::Skip {
                reason: format!("Very high slippage: {}bps", price_impact_bps),
            };
        }

        // Profitable opportunity
        if net_profit_usd > self.min_profit_threshold_usd && profit_percentage > 0.1 {
            return RecommendedAction::Execute;
        }

        // Small profit but acceptable risk
        if net_profit_usd > -0.01 && risk_score < 0.7 {
            return RecommendedAction::Execute;
        }

        // Very risky
        if risk_score > 0.8 {
            return RecommendedAction::Skip {
                reason: "Very high risk score".to_string(),
            };
        }

        // Default: wait
        RecommendedAction::Wait {
            reason: "Better opportunity awaited".to_string(),
        }
    }

    /// Fetch SOL price asynchronously
    async fn get_real_time_sol_price(&self) -> Result<f64> {
        self.price_oracle
            .get_usd_price_with_fallback(SOL_MINT)
            .await
            .map_err(|e| anyhow!("Could not get SOL price: {}", e))
    }

    /// DEX fee hesapla
    fn calculate_dex_fee(&self, amount_usd: f64, dex: &str) -> f64 {
        let fee_rate_bps = self.dex_fee_rates.get(dex).copied().unwrap_or(25);
        (amount_usd * fee_rate_bps as f64) / 10000.0
    }

    /// Slippage maliyeti hesapla
    fn calculate_slippage_cost(&self, amount_usd: f64, price_impact_bps: u32) -> f64 {
        if price_impact_bps > self.slippage_tolerance_bps {
            // Additional cost when slippage tolerance is exceeded
            let excess_slippage_bps = price_impact_bps - self.slippage_tolerance_bps;
            (amount_usd * excess_slippage_bps as f64) / 10000.0
        } else {
            0.0
        }
    }

    /// Calculate risk score (0-1 where 1 = high risk)
    fn calculate_risk_score(&self, price_impact_bps: u32, amount_usd: f64) -> f64 {
        let mut risk_score: f64 = 0.0;

        // Price impact riski
        if price_impact_bps > 100 {
            risk_score += 0.3;
        } else if price_impact_bps > 50 {
            risk_score += 0.2;
        }

        // Trade size risk
        if amount_usd > 10000.0 {
            risk_score += 0.3;
        } else if amount_usd > 1000.0 {
            risk_score += 0.2;
        }

        // Slippage tolerance risk
        if price_impact_bps > self.slippage_tolerance_bps {
            risk_score += 0.4;
        }

        risk_score.min(1.0_f64)
    }

    /// Determine the recommended action
    fn determine_recommended_action(
        &self,
        net_profit_usd: f64,
        profit_percentage: f64,
        risk_score: f64,
        price_impact_bps: u32,
    ) -> RecommendedAction {
        // Minimum profit threshold check
        if net_profit_usd < self.min_profit_threshold_usd {
            return RecommendedAction::Skip {
                reason: format!(
                    "Profit too low: ${:.4} (Minimum: ${:.4})",
                    net_profit_usd, self.min_profit_threshold_usd
                ),
            };
        }

        // Risk score check
        if risk_score > 0.7 {
            return RecommendedAction::Skip {
                reason: format!("Risk too high: {:.2}", risk_score),
            };
        }

        // Slippage check
        if price_impact_bps > self.slippage_tolerance_bps {
            return RecommendedAction::Skip {
                reason: format!(
                    "Slippage tolerance exceeded: {} bps (Max: {} bps)",
                    price_impact_bps, self.slippage_tolerance_bps
                ),
            };
        }

        // Profit ratio check
        if profit_percentage < 0.1 {
            return RecommendedAction::Wait {
                reason: format!("Profit rate is very low: {:.2}%", profit_percentage),
            };
        }

        RecommendedAction::Execute
    }

    /// Convert lamports to USD using the real-time SOL price
    fn lamports_to_usd(&self, lamports: u64) -> f64 {
        // Legacy sync function - emergency fallback only
        let sol_amount = lamports as f64 / 1_000_000_000.0;
        sol_amount * 150.0 // Emergency fallback - intentionally very low
    }

    /// Async lamports-to-USD conversion (with the real oracle)
    #[allow(dead_code)]
    async fn lamports_to_usd_async(&self, lamports: u64) -> Result<f64> {
        let sol_price_usd = self.get_real_time_sol_price().await?;
        let sol_amount = lamports as f64 / 1_000_000_000.0;
        Ok(sol_amount * sol_price_usd)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use std::sync::Arc;

    struct TestOracle;

    #[async_trait]
    impl AsyncPriceOracle for TestOracle {
        async fn get_usd_price_async(&self, mint: &str) -> Result<f64> {
            self.get_usd_price_with_fallback(mint).await
        }

        async fn get_usd_price_with_fallback(&self, mint: &str) -> Result<f64> {
            match mint {
                SOL_MINT => Ok(100.0),
                _ => Ok(1.0),
            }
        }

        async fn get_price_confidence(&self, _mint: &str) -> Result<f64> {
            Ok(0.9)
        }
    }

    #[test]
    fn test_profit_calculation() {
        let calculator = ProfitCalculator::new(1.0, 50, 5000, 10000, Arc::new(TestOracle));

        let analysis = calculator
            .analyze_arbitrage_profit(
                250.0,  // buy price
                252.0,  // sell price
                1000.0, // amount USD
                "jupiter", "raydium", 25, // price impact bps
            )
            .unwrap();

        assert!(analysis.net_profit_usd > 0.0);
        assert!(analysis.profit_percentage > 0.0);
        assert!(analysis.risk_score < 0.5);
    }

    #[test]
    fn test_high_risk_scenario() {
        let calculator = ProfitCalculator::new(1.0, 50, 5000, 10000, Arc::new(TestOracle));

        let analysis = calculator
            .analyze_arbitrage_profit(
                250.0, 251.0, 1000.0, "jupiter", "raydium", 200, // high price impact
            )
            .unwrap();

        assert!(analysis.risk_score > 0.5);
        match analysis.recommended_action {
            RecommendedAction::Skip { .. } => {}
            _ => panic!("Skip should be recommended in high risk scenario"),
        }
    }
}
