#![forbid(unsafe_code)]

use crate::api::server::AppState;
use crate::dex::local_amm::xyk_quote_amount;
use crate::types::api::{AmmXykQuoteBody, AmmXykQuoteResponse};
use axum::http::StatusCode;
use axum::{extract::State, Json};

pub async fn xyk_quote(
    State(_state): State<AppState>,
    Json(body): Json<AmmXykQuoteBody>,
) -> Result<(StatusCode, Json<AmmXykQuoteResponse>), StatusCode> {
    let out = xyk_quote_amount(
        body.reserve_in,
        body.reserve_out,
        body.amount_in,
        body.fee_bps,
    )
    .unwrap_or(0);
    Ok((
        StatusCode::OK,
        Json(AmmXykQuoteResponse { amount_out: out }),
    ))
}
