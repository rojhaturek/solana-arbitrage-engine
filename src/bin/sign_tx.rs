#![forbid(unsafe_code)]

use anyhow::{Context, Result};
use base64::engine::general_purpose;
use base64::Engine as _;
use solana_sdk::signature::Signer;
use solana_sdk::transaction::VersionedTransaction;

fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let tx_b64 = args
        .next()
        .context("usage: sign_tx <tx_base64> <keypair_path>")?;
    let keypair_path = args
        .next()
        .context("usage: sign_tx <tx_base64> <keypair_path>")?;

    let keypair = solana_sdk::signature::read_keypair_file(keypair_path)
        .map_err(|err| anyhow::anyhow!("failed to read keypair: {err}"))?;

    let tx_bytes = general_purpose::STANDARD
        .decode(tx_b64.trim())
        .context("decode base64")?;
    let mut tx: VersionedTransaction = bincode::deserialize(&tx_bytes).context("deserialize tx")?;
    let message_data = tx.message.serialize();
    let signature = keypair.sign_message(&message_data);
    tx.signatures = vec![signature];
    let signed_bytes = bincode::serialize(&tx).context("serialize signed tx")?;
    let signed_b64 = general_purpose::STANDARD.encode(signed_bytes);
    println!("{signed_b64}");
    Ok(())
}
