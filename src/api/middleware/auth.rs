#![forbid(unsafe_code)]

use crate::api::server::AppState;
use axum::body::Body;
use axum::http::Request;
use axum::{extract::State, http::StatusCode, middleware::Next, response::IntoResponse, Json};
use serde_json::json;

pub async fn admin_auth(
    State(state): State<AppState>,
    req: Request<Body>,
    next: Next,
) -> impl IntoResponse {
    const HEADER: &str = "ADMIN_TOKEN";

    let supplied_token = req
        .headers()
        .get(HEADER)
        .and_then(|v| v.to_str().ok())
        .map(|v| v.to_string())
        .or_else(|| {
            req.headers()
                .get(axum::http::header::AUTHORIZATION)
                .and_then(|v| v.to_str().ok())
                .and_then(|value| value.strip_prefix("Bearer ").map(|token| token.to_string()))
        });

    match supplied_token
        .as_deref()
        .filter(|token| *token == state.config.admin_token)
    {
        Some(_) => next.run(req).await,
        None => (
            StatusCode::UNAUTHORIZED,
            Json(json!({
                "error": "unauthorized",
                "code": 401,
                "message": "ADMIN_TOKEN header missing or invalid"
            })),
        )
            .into_response(),
    }
}
