#![forbid(unsafe_code)]

use anyhow::{Context, Result};
use reqwest::blocking::Client;
use serde_json::json;
use solana_mevbot_rust::config::AppConfig;
use std::time::Duration;

fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let bundle_id = args
        .next()
        .context("usage: jito_status <bundle_id> [uuid] [relay]")?;
    let maybe_uuid = args.next();
    let maybe_relay = args.next();

    let cfg = AppConfig::load()?;
    let uuid = maybe_uuid.unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    let relay = maybe_relay
        .or_else(|| cfg.jito.relay_urls.first().cloned())
        .context("relay url required")?;

    let client = Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .context("http client")?;

    let url = format!("{}/bundles?searcher={}", relay.trim_end_matches('/'), uuid);
    let payload = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "getBundleStatuses",
        "params": [[bundle_id]],
    });

    let resp: serde_json::Value = client
        .post(&url)
        .json(&payload)
        .send()
        .context("send request")?
        .json()
        .context("decode response")?;
    println!("{}", serde_json::to_string_pretty(&resp)?);
    Ok(())
}
