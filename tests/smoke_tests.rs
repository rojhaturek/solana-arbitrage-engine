#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::convert::TryFrom;
use std::str::FromStr;
use std::sync::Arc;

use anyhow::{anyhow, Context, Result};
use serde::Deserialize;
use solana_mevbot_rust::dex::traits::{DexConnector, QuoteRequest, QuoteResponse, SwapRequest};
use solana_mevbot_rust::dex::types::{DexSource, NativeSwapPlan};
use solana_mevbot_rust::mev::engine::{RouteConstraints, RouteType};
use solana_sdk::compute_budget::ComputeBudgetInstruction;
use solana_sdk::instruction::{AccountMeta, Instruction};
use solana_sdk::pubkey::Pubkey;

mod fixtures;
#[path = "support.rs"]
mod support;

#[derive(Debug, Clone, Deserialize)]
struct SmokeFixture {
    connectors: Vec<ConnectorConfig>,
}

#[derive(Debug, Clone, Deserialize)]
struct ConnectorConfig {
    source: DexSource,
    swap_program: String,
    accounts: Vec<String>,
    pairs: Vec<FixturePair>,
}

#[derive(Debug, Clone, Deserialize)]
struct FixturePair {
    input_mint: String,
    output_mint: String,
    input_decimals: u8,
    output_decimals: u8,
    price: f64,
    price_impact_bps: u32,
    fee_bps: u32,
}

impl FixturePair {
    fn amount_out(&self, amount_in_base_units: u128) -> Result<u128> {
        let amount_in = amount_in_base_units as f64 / 10f64.powi(self.input_decimals as i32);
        let raw_out = amount_in * self.price;
        let scaled = raw_out * 10f64.powi(self.output_decimals as i32);
        let amount_out = scaled.floor() as u128;
        if amount_out == 0 {
            return Err(anyhow!(
                "Fixture quote produced zero output: {} -> {} (price {})",
                self.input_mint,
                self.output_mint,
                self.price
            ));
        }
        Ok(amount_out)
    }
}

#[derive(Clone)]
struct FixtureConnector {
    source: DexSource,
    swap_program: Pubkey,
    accounts: Vec<Pubkey>,
    pairs: HashMap<(String, String), FixturePair>,
}

impl TryFrom<ConnectorConfig> for FixtureConnector {
    type Error = anyhow::Error;

    fn try_from(config: ConnectorConfig) -> Result<Self> {
        let swap_program = Pubkey::from_str(&config.swap_program)
            .context("Invalid swap_program pubkey in smoke fixture")?;
        if config.accounts.is_empty() {
            return Err(anyhow!("Smoke fixture must define at least one account"));
        }
        let mut accounts = Vec::with_capacity(config.accounts.len());
        for account in &config.accounts {
            accounts.push(
                Pubkey::from_str(account)
                    .with_context(|| format!("Invalid account pubkey in fixture: {account}"))?,
            );
        }

        let mut pairs = HashMap::new();
        for pair in config.pairs {
            pairs.insert((pair.input_mint.clone(), pair.output_mint.clone()), pair);
        }

        Ok(Self {
            source: config.source,
            swap_program,
            accounts,
            pairs,
        })
    }
}

#[async_trait::async_trait]
impl DexConnector for FixtureConnector {
    fn source(&self) -> DexSource {
        self.source
    }

    async fn quote(&self, req: QuoteRequest) -> Result<QuoteResponse> {
        let key = (req.input_mint.clone(), req.output_mint.clone());
        let pair = self
            .pairs
            .get(&key)
            .ok_or_else(|| anyhow!("Pair not available in fixture: {:?}", key))?;
        let amount_out_base_units = pair.amount_out(req.amount_in_base_units)?;
        Ok(QuoteResponse {
            input_mint: req.input_mint,
            output_mint: req.output_mint,
            amount_in_base_units: req.amount_in_base_units,
            amount_out_base_units,
            price_impact_bps: pair.price_impact_bps,
            fees_total_bps: pair.fee_bps,
            source: self.source,
            route_plan: None,
        })
    }

    async fn swap_plan(&self, req: SwapRequest) -> Result<NativeSwapPlan> {
        let payer = Pubkey::from_str(&req.user_public_key)
            .context("User public key is not valid base58")?;

        let mut instructions = Vec::new();
        instructions.push(ComputeBudgetInstruction::set_compute_unit_limit(140_000));

        let mut metas = Vec::with_capacity(self.accounts.len());
        for (idx, account) in self.accounts.iter().enumerate() {
            if idx == 0 {
                metas.push(AccountMeta::new(*account, true));
            } else {
                metas.push(AccountMeta::new_readonly(*account, false));
            }
        }

        let swap_ix = Instruction::new_with_bytes(self.swap_program, &[], metas);
        instructions.push(swap_ix);

        Ok(NativeSwapPlan {
            payer,
            instructions,
        })
    }
}

fn amount_for_decimals(units: u64, decimals: u8) -> u128 {
    (units as u128) * 10u128.pow(decimals as u32)
}

#[tokio::test]
async fn connectors_return_quotes_and_swap_plans() -> Result<()> {
    let fixture: SmokeFixture = fixtures::load_json_fixture("smoke/connectors.json")?;

    let mut connectors_with_pairs = Vec::new();
    for config in fixture.connectors.clone() {
        let pairs_snapshot = config.pairs.clone();
        let connector: Arc<FixtureConnector> = Arc::new(FixtureConnector::try_from(config)?);
        let trait_object: Arc<dyn DexConnector> = connector.clone();
        connectors_with_pairs.push((trait_object, pairs_snapshot));
    }

    let user = "11111111111111111111111111111111".to_string();

    for (connector, pairs) in &connectors_with_pairs {
        connector.health_check().await?;
        for pair in pairs {
            let amount_in = amount_for_decimals(100, pair.input_decimals);
            let quote = connector
                .quote(QuoteRequest {
                    input_mint: pair.input_mint.clone(),
                    output_mint: pair.output_mint.clone(),
                    amount_in_base_units: amount_in,
                    max_slippage_bps: 150,
                    max_accounts: Some(16),
                    only_direct_routes: Some(true),
                })
                .await?;
            assert!(quote.amount_out_base_units > 0);

            let plan = connector
                .swap_plan(SwapRequest {
                    quote_response: quote.clone(),
                    user_public_key: user.clone(),
                    compute_unit_price: Some(1_000),
                    prioritization_fee_lamports: Some(500_000),
                    slippage_bps: Some(100),
                })
                .await?;
            assert!(plan.instructions.len() >= 2);
        }
    }

    Ok(())
}

#[tokio::test]
async fn engine_finds_profitable_route_with_fixtures() -> Result<()> {
    let fixture: SmokeFixture = fixtures::load_json_fixture("smoke/connectors.json")?;
    let mut connectors: Vec<Arc<dyn DexConnector>> = Vec::new();
    for config in fixture.connectors {
        let connector: Arc<FixtureConnector> = Arc::new(FixtureConnector::try_from(config)?);
        connectors.push(connector);
    }

    let engine = support::build_engine(connectors.clone())?;
    let constraints = RouteConstraints {
        max_slippage_bps: 150,
        max_price_impact_bps: 400,
        min_pnl_usd: 0.1,
        max_accounts: Some(16),
        only_direct_routes: Some(true),
    };

    let amount_in = amount_for_decimals(100, 6);
    let routes = engine
        .find_best_routes(
            support::USDC_MINT,
            support::SOL_MINT,
            amount_in,
            constraints,
        )
        .await?;

    assert!(!routes.is_empty(), "Expected at least one route candidate");
    assert!(routes.iter().any(
        |route| matches!(route.route_type, RouteType::Direct) && route.estimated_pnl_usd > 0.0
    ));

    Ok(())
}
