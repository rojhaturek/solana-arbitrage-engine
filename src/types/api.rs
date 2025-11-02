#![forbid(unsafe_code)]

use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize)]
pub struct HealthResponse {
    pub status: &'static str,
}

#[derive(Debug, Deserialize)]
pub struct JupiterQuoteQuery {
    pub input_mint: String,
    pub output_mint: String,
    pub amount: String,
    pub slippage_bps: Option<u32>,
    pub max_accounts: Option<u32>,
    pub only_direct_routes: Option<bool>,
}

#[derive(Debug, Deserialize)]
pub struct AmmXykQuoteBody {
    pub reserve_in: u128,
    pub reserve_out: u128,
    pub amount_in: u128,
    pub fee_bps: u32,
}

#[derive(Debug, Serialize)]
pub struct AmmXykQuoteResponse {
    pub amount_out: u128,
}

#[derive(Debug, Serialize)]
pub struct RiskStatusResponse {
    pub daily_pnl_usd: f64,
    pub circuit_breaker: bool,
    pub consecutive_errors: u32,
    pub cooldown_active: bool,
    pub total_balance_usd: f64,
    pub risk_score: f64,
}

#[derive(Debug, Deserialize)]
pub struct RoutePreviewQuery {
    pub base: Option<String>,
    pub quote: Option<String>,
    pub amount: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct RoutePreviewResponse {
    pub ok: bool,
}
