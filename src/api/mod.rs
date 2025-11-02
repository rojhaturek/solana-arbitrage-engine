pub mod server;
pub use server::build_router;
pub mod health;
pub mod middleware {
    pub mod auth;
    pub mod rate_limit;
}
pub mod routes {
    pub mod admin;
    pub mod amm;
    pub mod execution;
    pub mod quote;
    pub mod route_preview;
}
