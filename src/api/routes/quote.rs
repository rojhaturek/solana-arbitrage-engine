#![forbid(unsafe_code)]

use axum::{
    extract::{rejection::QueryRejection, Query, State},
    http::StatusCode,
    response::IntoResponse,
    routing::get,
    Json, Router,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tracing::{debug, info};

use crate::api::server::AppState;
use crate::dex::traits::QuoteRequest;

/// Quote request parameters
#[derive(Deserialize)]
pub struct QuoteQuery {
    pub input_mint: String,
    pub output_mint: String,
    pub amount: String,
    pub slippage_bps: Option<u32>,
    pub max_accounts: Option<u32>,
    pub only_direct_routes: Option<bool>,
    pub dex_source: Option<String>, // "jupiter", "raydium", "orca", "all"
}

/// Enhanced quote response with multiple DEX sources
#[derive(Serialize)]
pub struct MultiDexQuoteResponse {
    pub quotes: Vec<DexQuote>,
    pub best_quote: Option<DexQuote>,
    pub timestamp: u64,
}

#[derive(Serialize, Clone)]
pub struct DexQuote {
    pub dex_source: String,
    pub amount_out_base_units: String,
    pub price_impact_bps: u32,
    pub fees_total_bps: u32,
    pub route_steps: Option<Vec<RouteStep>>,
    pub estimated_execution_time_ms: Option<u64>,
}

#[derive(Serialize, Clone)]
pub struct RouteStep {
    pub dex: String,
    pub input_mint: String,
    pub output_mint: String,
    pub amount_in: String,
    pub amount_out: String,
    pub pool_address: Option<String>,
}

/// Get quote from multiple DEX sources
pub async fn multi_dex_quote(
    State(state): State<AppState>,
    query: Result<Query<QuoteQuery>, QueryRejection>,
) -> impl IntoResponse {
    let query = match query {
        Ok(q) => q.0,
        Err(err) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({
                    "error": "invalid_request",
                    "code": 400,
                    "message": err.to_string()
                })),
            )
                .into_response();
        }
    };
    debug!(
        "Multi-DEX quote request: {} -> {} ({})",
        query.input_mint, query.output_mint, query.amount
    );

    let amount = query.amount.parse::<u128>().unwrap_or(0);
    let quote_request = QuoteRequest {
        input_mint: query.input_mint.clone(),
        output_mint: query.output_mint.clone(),
        amount_in_base_units: amount,
        max_slippage_bps: query.slippage_bps.unwrap_or(state.config.max_slippage_bps),
        max_accounts: query.max_accounts,
        only_direct_routes: query.only_direct_routes,
    };

    let mut quotes = Vec::new();
    let mut best_quote: Option<DexQuote> = None;
    let mut best_amount_out = 0u128;

    // Get quotes from available DEX sources
    let dex_sources = match query.dex_source.as_deref() {
        Some("jupiter") => vec!["jupiter"],
        Some("raydium") => vec!["raydium"],
        Some("orca") => vec!["orca"],
        Some("all") | None => vec!["jupiter", "raydium", "orca"],
        _ => vec!["jupiter"], // default to jupiter
    };

    for dex_name in dex_sources {
        debug!("Number of DEX connectors: {}", state.dex_connectors.len());
        for (i, connector) in state.dex_connectors.iter().enumerate() {
            debug!("Connector {}: {:?}", i, connector.source());
        }

        match dex_name {
            "jupiter" => {
                debug!("Looking for Jupiter connector...");
                if let Some(jupiter) = state
                    .dex_connectors
                    .iter()
                    .find(|c| matches!(c.source(), crate::dex::types::DexSource::Jupiter))
                {
                    debug!("Jupiter connector found, quote is being taken...");
                    match jupiter.quote(quote_request.clone()).await {
                        Ok(response) => {
                            debug!(
                                "Jupiter quote successful: {} lamports",
                                response.amount_out_base_units
                            );
                            let quote = DexQuote {
                                dex_source: "jupiter".to_string(),
                                amount_out_base_units: response.amount_out_base_units.to_string(),
                                price_impact_bps: response.price_impact_bps,
                                fees_total_bps: response.fees_total_bps,
                                route_steps: None, // TODO: Parse from Jupiter response
                                estimated_execution_time_ms: Some(2000), // Jupiter typical time
                            };

                            let quote_amount =
                                quote.amount_out_base_units.parse::<u128>().unwrap_or(0);
                            if quote_amount > best_amount_out {
                                best_amount_out = quote_amount;
                                best_quote = Some(quote.clone());
                            }

                            quotes.push(quote);
                            state.metrics.route_ok_total.inc();
                        }
                        Err(e) => {
                            debug!("Jupiter quote failed: {}", e);
                            state.metrics.route_err_total.inc();
                        }
                    }
                } else {
                    debug!("Jupiter connector not found!");
                }
            }
            "raydium" => {
                debug!("Looking for Raydium connector...");
                if let Some(raydium) = state
                    .dex_connectors
                    .iter()
                    .find(|c| matches!(c.source(), crate::dex::types::DexSource::Raydium))
                {
                    match raydium.quote(quote_request.clone()).await {
                        Ok(response) => {
                            let quote = DexQuote {
                                dex_source: "raydium".to_string(),
                                amount_out_base_units: response.amount_out_base_units.to_string(),
                                price_impact_bps: response.price_impact_bps,
                                fees_total_bps: response.fees_total_bps,
                                route_steps: None,
                                estimated_execution_time_ms: Some(1500),
                            };

                            let quote_amount =
                                quote.amount_out_base_units.parse::<u128>().unwrap_or(0);
                            if quote_amount > best_amount_out {
                                best_amount_out = quote_amount;
                                best_quote = Some(quote.clone());
                            }

                            quotes.push(quote);
                            state.metrics.route_ok_total.inc();
                        }
                        Err(e) => {
                            debug!("Raydium quote failed: {}", e);
                            state.metrics.route_err_total.inc();
                        }
                    }
                }
            }
            "orca" => {
                debug!("Looking for Orca connector...");
                if let Some(orca) = state
                    .dex_connectors
                    .iter()
                    .find(|c| matches!(c.source(), crate::dex::types::DexSource::Orca))
                {
                    match orca.quote(quote_request.clone()).await {
                        Ok(response) => {
                            debug!(
                                "Orca quote successful: {} lamports",
                                response.amount_out_base_units
                            );
                            let quote = DexQuote {
                                dex_source: "orca".to_string(),
                                amount_out_base_units: response.amount_out_base_units.to_string(),
                                price_impact_bps: response.price_impact_bps,
                                fees_total_bps: response.fees_total_bps,
                                route_steps: None,
                                estimated_execution_time_ms: Some(1000), // Orca is fast in this mock
                            };

                            let quote_amount =
                                quote.amount_out_base_units.parse::<u128>().unwrap_or(0);
                            if quote_amount > best_amount_out {
                                best_amount_out = quote_amount;
                                best_quote = Some(quote.clone());
                            }

                            quotes.push(quote);
                            state.metrics.route_ok_total.inc();
                        }
                        Err(e) => {
                            debug!("Orca quote failed: {}", e);
                            state.metrics.route_err_total.inc();
                        }
                    }
                } else {
                    debug!("Orca connector not found!");
                }
            }
            _ => {}
        }
    }

    let response = MultiDexQuoteResponse {
        quotes,
        best_quote,
        timestamp: std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs(),
    };

    info!(
        "Multi-DEX quote completed: {} sources, best: {} out",
        response.quotes.len(),
        best_amount_out
    );

    (StatusCode::OK, Json(response)).into_response()
}

/// Get quote from specific DEX source
pub async fn single_dex_quote(
    State(state): State<AppState>,
    query: Result<Query<QuoteQuery>, QueryRejection>,
) -> impl IntoResponse {
    let query = match query {
        Ok(q) => q.0,
        Err(err) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({
                    "error": "invalid_request",
                    "code": 400,
                    "message": err.to_string()
                })),
            )
                .into_response();
        }
    };
    let amount = query.amount.parse::<u128>().unwrap_or(0);
    let quote_request = QuoteRequest {
        input_mint: query.input_mint,
        output_mint: query.output_mint,
        amount_in_base_units: amount,
        max_slippage_bps: query.slippage_bps.unwrap_or(state.config.max_slippage_bps),
        max_accounts: query.max_accounts,
        only_direct_routes: query.only_direct_routes,
    };

    // Find Jupiter connector
    if let Some(jupiter) = state
        .dex_connectors
        .iter()
        .find(|c| matches!(c.source(), crate::dex::types::DexSource::Jupiter))
    {
        match jupiter.quote(quote_request).await {
            Ok(response) => {
                state.metrics.route_ok_total.inc();
                (StatusCode::OK, Json(response)).into_response()
            }
            Err(_) => {
                state.metrics.route_err_total.inc();
                StatusCode::BAD_GATEWAY.into_response()
            }
        }
    } else {
        StatusCode::INTERNAL_SERVER_ERROR.into_response()
    }
}

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/quote/multi", get(multi_dex_quote))
        .route("/quote/single", get(single_dex_quote))
}
