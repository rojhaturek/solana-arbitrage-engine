#![forbid(unsafe_code)]

use axum::body::Body;
use axum::extract::State;
use axum::http::Request;
use axum::{http::StatusCode, middleware::Next, response::IntoResponse};
use governor::clock::DefaultClock;
use governor::state::{InMemoryState, NotKeyed};
use governor::{Quota, RateLimiter};
use std::sync::Arc;

#[derive(Clone)]
pub struct RateLimitLayer {
    limiter: Arc<RateLimiter<NotKeyed, InMemoryState, DefaultClock>>,
}

impl RateLimitLayer {
    pub fn new(rps: u32) -> Self {
        let limiter =
            RateLimiter::direct(Quota::per_second(std::num::NonZeroU32::new(rps).unwrap()));
        Self {
            limiter: Arc::new(limiter),
        }
    }
}

pub async fn rate_limit(
    State(rl): State<RateLimitLayer>,
    req: Request<Body>,
    next: Next,
) -> impl IntoResponse {
    if rl.limiter.check().is_ok() {
        next.run(req).await
    } else {
        StatusCode::TOO_MANY_REQUESTS.into_response()
    }
}
