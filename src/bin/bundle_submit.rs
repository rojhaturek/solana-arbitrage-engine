#![forbid(unsafe_code)]

use anyhow::{anyhow, Context, Result};
use base64::engine::general_purpose;
use base64::Engine as _;
use rand::{seq::SliceRandom, thread_rng};
use reqwest::Client;
use serde_json::json;
use solana_client::rpc_client::RpcClient;
use solana_sdk::hash::Hash;
use solana_sdk::pubkey::Pubkey;
use solana_sdk::signature::Signer;
use solana_sdk::system_instruction;
use solana_sdk::transaction::{Transaction, VersionedTransaction};
use std::str::FromStr;
use std::time::Duration;
use tokio::time::sleep;
use uuid::Uuid;

const TIP_ACCOUNTS: &[&str] = &[
    "DfXygSm4jCyNCybVYYK6DwvWqjKee8pbDmJGcLWNDXjh",
    "DttWaMuVvTiduZRnguLF7jNxTgiMBZ1hyAumKUiL2KRL",
    "Cw8CFyM9FkoMi7K7Crf6HNQqf4uEMzpKw6QNghXLvLkY",
    "3AVi9Tg9Uo68tJfuvoKvqKNWKkC5wPdSSdeBnizKZ6jT",
    "96gYZGLnJYVFmbjzopPSU6QiEV5fGqZNyN9nmNhvrZU5",
    "HFqU5x63VTqvQss8hp11i4wVV8bD44PvwucfZ2bU7gRe",
    "ADaUMid9yfUytqMBgopwjb2DTLSokTSzL1zt6iGPaS49",
    "ADuUkR4vqLUMWXxW9gh6D6L8pMSawimctcNZ5pGwDcEt",
];
const TIP_LAMPORTS: u64 = 5_000;
const TRANSFER_LAMPORTS: u64 = 100_000; // 0.0001 SOL
const POLL_INTERVAL: Duration = Duration::from_millis(600);
const POLL_ATTEMPTS: usize = 20;
const SEND_ATTEMPTS: usize = 12;

fn normalize_base(url: &str) -> String {
    url.trim_end_matches('/').to_string()
}

fn with_query(base: &str, query: &str) -> String {
    if base.contains('?') {
        format!("{base}&{query}")
    } else {
        format!("{base}?{query}")
    }
}

fn build_transfer(
    payer: &solana_sdk::signature::Keypair,
    recipient: &Pubkey,
    lamports: u64,
    blockhash: &Hash,
) -> VersionedTransaction {
    let ix = system_instruction::transfer(&payer.pubkey(), recipient, lamports);
    let tx = Transaction::new_signed_with_payer(&[ix], Some(&payer.pubkey()), &[payer], *blockhash);
    VersionedTransaction::from(tx)
}

fn encode_tx(tx: &VersionedTransaction) -> String {
    let bytes = bincode::serialize(tx).expect("serialize tx");
    general_purpose::STANDARD.encode(bytes)
}

fn extract_bundle_id(resp: &serde_json::Value) -> Result<String> {
    if let Some(error) = resp.get("error") {
        return Err(anyhow!("sendBundle error: {error}"));
    }
    resp.get("result")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .context("bundle id missing")
}

fn decode_inflight(resp: &serde_json::Value) -> Option<String> {
    resp.get("result")?
        .get("value")?
        .as_array()?
        .first()?
        .get("status")?
        .as_str()
        .map(|s| s.to_string())
}

fn decode_final(resp: &serde_json::Value) -> Option<String> {
    resp.get("result")?
        .get("value")?
        .as_array()?
        .first()?
        .get("confirmation_status")?
        .as_str()
        .map(|s| s.to_string())
}

async fn post_jito(
    client: &Client,
    endpoint: &str,
    uuid: &Uuid,
    method: &str,
    params: serde_json::Value,
) -> Result<serde_json::Value> {
    let url = with_query(endpoint, &format!("searcher={uuid}"));
    let payload = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": method,
        "params": params,
    });
    let response: serde_json::Value = client
        .post(&url)
        .json(&payload)
        .send()
        .await
        .context("request to Jito failed")?
        .json()
        .await
        .context("failed to decode Jito response")?;
    Ok(response)
}

#[tokio::main]
async fn main() -> Result<()> {
    let config = solana_mevbot_rust::config::AppConfig::load()?;
    if !config.jito.enabled {
        return Err(anyhow!("Jito bundle is disabled in configuration"));
    }

    let relays: Vec<String> = if let Ok(raw) = std::env::var("CUSTOM_RELAYS") {
        if raw.trim_start().starts_with('[') {
            serde_json::from_str::<Vec<String>>(&raw)
                .expect("CUSTOM_RELAYS must be JSON array of URLs")
                .into_iter()
                .map(|r| normalize_base(&r))
                .collect()
        } else {
            raw.split(',')
                .map(|s| normalize_base(s.trim()))
                .filter(|s| !s.is_empty())
                .collect()
        }
    } else {
        config
            .jito
            .relay_urls
            .iter()
            .map(|r| normalize_base(r))
            .collect()
    };
    if relays.is_empty() {
        return Err(anyhow!("relay_urls empty"));
    }

    let rpc_url = config
        .rpc_http_urls
        .first()
        .context("rpc_http_urls empty")?
        .clone();
    let rpc_client = RpcClient::new(rpc_url);

    let payer = solana_sdk::signature::read_keypair_file(&config.keypair_path)
        .map_err(|err| anyhow!("failed to read keypair: {err}"))?;

    let client = Client::new();
    let uuid = Uuid::new_v4();
    let mut rng = thread_rng();
    let mut last_error = None;

    let custom_bundle: Option<Vec<String>> = std::env::var("CUSTOM_BUNDLE_FILE")
        .ok()
        .and_then(|path| std::fs::read_to_string(path).ok())
        .map(|contents| {
            if contents.trim_start().starts_with('[') {
                serde_json::from_str(&contents)
                    .expect("CUSTOM_BUNDLE_FILE must be JSON array of base64 strings")
            } else {
                contents
                    .lines()
                    .map(|line| line.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect()
            }
        });

    let send_attempts = if custom_bundle.is_some() {
        3
    } else {
        SEND_ATTEMPTS
    };

    for attempt in 0..send_attempts {
        let (bundle, tip_account) = if let Some(custom) = &custom_bundle {
            (custom.clone(), None::<&str>)
        } else {
            let blockhash = match rpc_client.get_latest_blockhash() {
                Ok(hash) => hash,
                Err(err) => {
                    last_error = Some(anyhow!("failed to fetch blockhash: {err}"));
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    continue;
                }
            };
            let tip_account = TIP_ACCOUNTS.choose(&mut rng).unwrap();
            let tip_pubkey = Pubkey::from_str(tip_account).expect("tip pubkey");
            let main_tx = build_transfer(&payer, &payer.pubkey(), TRANSFER_LAMPORTS, &blockhash);
            let tip_tx = build_transfer(&payer, &tip_pubkey, TIP_LAMPORTS, &blockhash);
            (
                vec![encode_tx(&main_tx), encode_tx(&tip_tx)],
                Some(*tip_account),
            )
        };

        for relay in &relays {
            let bundles_endpoint = format!("{}/bundles", relay);
            let payload = json!([
                bundle.clone(),
                {"encoding": "base64"}
            ]);

            let response =
                post_jito(&client, &bundles_endpoint, &uuid, "sendBundle", payload).await;
            let response = match response {
                Ok(resp) => resp,
                Err(err) => {
                    last_error = Some(err);
                    continue;
                }
            };

            if let Some(error) = response.get("error") {
                let code = error.get("code").and_then(|c| c.as_i64()).unwrap_or(0);
                let message = error
                    .get("message")
                    .and_then(|m| m.as_str())
                    .unwrap_or("unknown error");
                if code == -32097 || message.contains("rate limited") {
                    last_error = Some(anyhow!("relay {} rate limited", relay));
                    tokio::time::sleep(Duration::from_millis(500 * (attempt as u64 + 1))).await;
                    continue;
                }
                last_error = Some(anyhow!("sendBundle error from {}: {}", relay, error));
                continue;
            }

            let bundle_id = extract_bundle_id(&response)?;
            if let Some(tip) = tip_account {
                println!(
                    "bundle_submitted bundle_id={} relay={} uuid={} tip_account={}",
                    bundle_id, relay, uuid, tip
                );
            } else {
                println!(
                    "bundle_submitted bundle_id={} relay={} uuid={} custom_bundle=true",
                    bundle_id, relay, uuid
                );
            }

            for poll in 0..POLL_ATTEMPTS {
                sleep(POLL_INTERVAL).await;
                let inflight = post_jito(
                    &client,
                    &bundles_endpoint,
                    &uuid,
                    "getInflightBundleStatuses",
                    json!([[bundle_id]]),
                )
                .await?;
                if let Some(status) = decode_inflight(&inflight) {
                    println!("inflight attempt={} status={}", poll + 1, status);
                    if status.eq_ignore_ascii_case("Landed") {
                        break;
                    }
                    if status.eq_ignore_ascii_case("Failed") {
                        return Err(anyhow!("bundle failed inflight"));
                    }
                }
            }

            for poll in 0..POLL_ATTEMPTS {
                sleep(POLL_INTERVAL).await;
                let final_resp = post_jito(
                    &client,
                    &bundles_endpoint,
                    &uuid,
                    "getBundleStatuses",
                    json!([[bundle_id]]),
                )
                .await?;
                if let Some(status) = decode_final(&final_resp) {
                    println!("final attempt={} status={}", poll + 1, status);
                    if status.eq_ignore_ascii_case("finalized")
                        || status.eq_ignore_ascii_case("confirmed")
                    {
                        println!("bundle_finalized bundle_id={bundle_id} status={status}");
                        return Ok(());
                    }
                }
            }

            last_error = Some(anyhow!("bundle status polling timed out"));
        }
    }

    Err(last_error.unwrap_or_else(|| anyhow!("bundle submission failed")))
}
