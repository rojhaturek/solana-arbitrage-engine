#![forbid(unsafe_code)]

use anyhow::{Context, Result};
use solana_sdk::{
    signature::{Keypair, Signer},
    transaction::VersionedTransaction,
};
use std::fs;

#[derive(Debug, Clone)]
pub struct Signature(pub String);

pub fn sign_transaction(message: &[u8], keypair_path: &str) -> Result<Signature> {
    // Read the keypair bytes from disk.
    let keypair_bytes = fs::read(keypair_path)
        .with_context(|| format!("Could not read keypair file: {}", keypair_path))?;

    let keypair =
        Keypair::from_bytes(&keypair_bytes).context("Failed to parse keypair from bytes")?;

    // Deserialize the transaction.
    let mut transaction: VersionedTransaction =
        bincode::deserialize(message).context("Failed to deserialize transaction bytes")?;

    // Sign the transaction message (Solana SDK expectation).
    let message_bytes =
        bincode::serialize(&transaction.message).context("Failed to serialize transaction message")?;

    let signature = keypair.sign_message(&message_bytes);
    transaction.signatures = vec![signature];

    Ok(Signature(signature.to_string()))
}

pub fn sign_transaction_with_keypair(message: &[u8], keypair: &Keypair) -> Result<Signature> {
    // Deserialize the transaction.
    let mut transaction: VersionedTransaction =
        bincode::deserialize(message).context("Failed to deserialize transaction bytes")?;

    // Sign the transaction.
    let message_bytes =
        bincode::serialize(&transaction.message).context("Failed to serialize transaction message")?;

    let signature = keypair.sign_message(&message_bytes);
    transaction.signatures = vec![signature];

    Ok(Signature(signature.to_string()))
}
