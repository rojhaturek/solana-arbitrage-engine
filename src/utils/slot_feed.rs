#![forbid(unsafe_code)]

use std::iter::Cycle;
use std::time::{Duration, Instant};

use anyhow::{anyhow, Context, Result};
use futures::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::json;
use solana_sdk::commitment_config::{CommitmentConfig, CommitmentLevel};
use tokio::sync::mpsc;
use tokio::time::sleep;
use tokio_tungstenite::{connect_async, tungstenite::Message as WsMessage};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

#[derive(Debug, Clone)]
pub struct SlotNotification {
    pub slot: u64,
    pub parent: Option<u64>,
    pub root: Option<u64>,
    pub received_at: Instant,
}

const RECONNECT_BASE_MS: u64 = 250;
const RECONNECT_MAX_MS: u64 = 8_000;

pub fn spawn_slot_stream(
    urls: Vec<String>,
    commitment: CommitmentConfig,
    shutdown: CancellationToken,
) -> mpsc::Receiver<SlotNotification> {
    let (tx, rx) = mpsc::channel(64);
    if urls.is_empty() {
        warn!("ws url list for slot stream is empty");
        return rx;
    }

    tokio::spawn(run_slot_stream(urls, commitment, shutdown, tx));
    rx
}

async fn run_slot_stream(
    urls: Vec<String>,
    commitment: CommitmentConfig,
    shutdown: CancellationToken,
    tx: mpsc::Sender<SlotNotification>,
) {
    let mut backoff_ms = RECONNECT_BASE_MS;
    let mut urls_cycle: Cycle<std::vec::IntoIter<String>> = urls.into_iter().cycle();

    while !shutdown.is_cancelled() {
        let url = urls_cycle.next().expect("urls cycle should never be empty");
        match connect_single(&url, &commitment, &shutdown, &tx).await {
            Ok(_) => {
                backoff_ms = RECONNECT_BASE_MS;
            }
            Err(err) => {
                warn!(target = "slot_feed", url, error = %err, "slot feed connection lost");
                sleep(Duration::from_millis(backoff_ms)).await;
                backoff_ms = (backoff_ms * 2).min(RECONNECT_MAX_MS);
            }
        }
    }

    debug!(target = "slot_feed", "Slot feed loop closed");
}

async fn connect_single(
    url: &str,
    commitment: &CommitmentConfig,
    shutdown: &CancellationToken,
    tx: &mpsc::Sender<SlotNotification>,
) -> Result<()> {
    info!(
        target = "slot_feed",
        url, "Slot feed ws connection opens"
    );
    let (ws_stream, _) = connect_async(url)
        .await
        .with_context(|| format!("Slot feed ws connection failed: {}", url))?;
    let (mut write, mut read) = ws_stream.split();

    let commitment_value = commitment_to_str(commitment);
    let subscribe_msg = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "slotSubscribe",
        "params": [{"commitment": commitment_value}],
    })
    .to_string();

    write
        .send(WsMessage::Text(subscribe_msg))
        .await
        .context("slotSubscribe request could not be sent")?;

    while !shutdown.is_cancelled() {
        tokio::select! {
            _ = shutdown.cancelled() => {
                debug!(target="slot_feed", "Slot feed shutdown signal received");
                break;
            }
            maybe_msg = read.next() => {
                match maybe_msg {
                    Some(Ok(WsMessage::Text(text))) => {
                        if let Some(notification) = parse_slot_notification(&text)? {
                            if tx.send(notification).await.is_err() {
                                debug!(target = "slot_feed", "Slot feed listener is disabled");
                                return Ok(());
                            }
                        }
                    }
                    Some(Ok(WsMessage::Ping(payload))) => {
                        write.send(WsMessage::Pong(payload)).await.ok();
                    }
                    Some(Ok(WsMessage::Pong(_))) => {}
                    Some(Ok(WsMessage::Close(_))) => {
                        warn!(target="slot_feed", "Slot feed ws closed the other party");
                        break;
                    }
                    Some(Err(err)) => {
                        return Err(anyhow!("ws read error: {}", err));
                    }
                    None => {
                        warn!(target="slot_feed", "Slot feed ws broadcast has ended");
                        break;
                    }
                    _ => {}
                }
            }
        }
    }

    Ok(())
}

fn parse_slot_notification(text: &str) -> Result<Option<SlotNotification>> {
    #[derive(Deserialize)]
    struct NotificationEnvelope {
        method: Option<String>,
        params: Option<NotificationParams>,
    }

    #[derive(Deserialize)]
    struct NotificationParams {
        result: SlotResult,
    }

    #[derive(Deserialize)]
    struct SlotResult {
        slot: u64,
        parent: Option<u64>,
        root: Option<u64>,
    }

    let envelope: NotificationEnvelope = match serde_json::from_str(text) {
        Ok(parsed) => parsed,
        Err(err) => {
            // silently ignore the initial JSON parse attempt for slotSubscribe responses
            debug!(target="slot_feed", error = %err, "Slot feed metni parse edilemedi");
            return Ok(None);
        }
    };

    if envelope.method.as_deref() != Some("notification") {
        return Ok(None);
    }

    let params = envelope
        .params
        .ok_or_else(|| anyhow!("Slot declaration params field is missing"))?;

    let result = params.result;
    Ok(Some(SlotNotification {
        slot: result.slot,
        parent: result.parent,
        root: result.root,
        received_at: Instant::now(),
    }))
}

fn commitment_to_str(commitment: &CommitmentConfig) -> &'static str {
    match commitment.commitment {
        CommitmentLevel::Processed => "processed",
        CommitmentLevel::Confirmed => "confirmed",
        CommitmentLevel::Finalized => "finalized",
        _ => "finalized",
    }
}
