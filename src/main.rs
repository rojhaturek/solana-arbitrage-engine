#![forbid(unsafe_code)]
#![deny(warnings)]
use std::net::SocketAddr;
use std::sync::Arc;

use anyhow::Result;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

pub mod api;
pub mod config;
pub mod dex;
pub mod executor;
pub mod metrics;
pub mod mev;
pub mod oracle;
pub mod orchestrator;
pub mod risk;
pub mod types;
pub mod utils;

use api::build_router;
use config::AppConfig;
use dex::jupiter::JupiterConnector;
use dex::orca_clean::OrcaConnector;
use dex::raydium_clean::RaydiumConnector;
use dex::traits::DexConnector;
use metrics::Metrics;

#[tokio::main]
async fn main() -> Result<()> {
    init_tracing();

    // Load environment variables from .env if present
    let _ = dotenv::dotenv();

    let config = Arc::new(AppConfig::load()?);
    let metrics = Arc::new(Metrics::new()?);
    // Instantiate DEX connectors
    let jupiter = Arc::new(JupiterConnector::new(&config)?);
    let mut dex_connectors: Vec<Arc<dyn DexConnector>> = Vec::new();
    dex_connectors.push(jupiter.clone());

    if config.raydium_enabled() {
        match RaydiumConnector::new(&config, metrics.clone()) {
            Ok(connector) => dex_connectors.push(Arc::new(connector)),
            Err(err) => {
                warn!(error = %err, "Raydium connector failed to initialize, is being disabled");
            }
        }
    } else {
        info!("Raydium connector disabled via config");
    }

    let orca = Arc::new(OrcaConnector::new(&config)?);
    dex_connectors.push(orca.clone());

    let (app, runner_handle) =
        build_router(config.clone(), metrics.clone(), dex_connectors).await?;

    let runner_shutdown = runner_handle.as_ref().map(|handle| handle.shutdown_token());

    let addr: SocketAddr = config
        .http_socket_addr()
        .unwrap_or_else(|_| SocketAddr::from(([0, 0, 0, 0], 8080)));
    let listener = TcpListener::bind(addr).await?;
    info!(%addr, "HTTP server starting");

    let serve_result = axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal(runner_shutdown.clone()))
        .await
        .map_err(|e| {
            error!(error = %e, "HTTP server error");
            e
        });

    if let Some(handle) = runner_handle {
        handle.cancel();
        if let Err(err) = handle.wait().await {
            error!(error = %err, "Arbitrage runner join error");
        }
    }

    serve_result?;

    Ok(())
}

fn init_tracing() {
    use tracing_subscriber::{fmt, layer::SubscriberExt, EnvFilter, Registry};
    // Controlled via LOG_LEVEL or RUST_LOG; default is `info`
    let level = std::env::var("LOG_LEVEL").unwrap_or_else(|_| "info".to_string());
    let env_filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(level));
    let fmt_layer = fmt::layer()
        .json()
        .with_current_span(true)
        .with_span_list(true)
        .with_target(false);
    let subscriber = Registry::default().with(env_filter).with(fmt_layer);
    let _ = tracing::subscriber::set_global_default(subscriber);
}

async fn shutdown_signal(runner_shutdown: Option<CancellationToken>) {
    let ctrl_c = async {
        if let Err(e) = tokio::signal::ctrl_c().await {
            error!(error = %e, "Error while awaiting ctrl_c signal");
        }
    };
    #[cfg(unix)]
    let terminate = async {
        use tokio::signal::unix::{signal, SignalKind};
        match signal(SignalKind::terminate()) {
            Ok(mut sig) => {
                let _ = sig.recv().await;
            }
            Err(e) => error!(error = %e, "Failed to subscribe to SIGTERM"),
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
    if let Some(token) = runner_shutdown {
        token.cancel();
    }
    info!("Shutdown signal received");
}
