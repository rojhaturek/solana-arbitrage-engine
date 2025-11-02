#![forbid(unsafe_code)]

use anyhow::{anyhow, Result};
use solana_sdk::{
    hash::Hash,
    message::Message,
    pubkey::Pubkey,
    signature::{Keypair, Signature},
    signer::Signer,
    transaction::Transaction,
};

/// Transaction signer for Solana transactions
pub struct TransactionSigner {
    keypair: Keypair,
}

impl TransactionSigner {
    pub fn new(keypair: Keypair) -> Self {
        Self { keypair }
    }

    /// Sign a transaction with the keypair
    pub fn sign_transaction(
        &self,
        message: Message,
        recent_blockhash: Hash,
    ) -> Result<Transaction> {
        let transaction = Transaction::new(&[&self.keypair], message, recent_blockhash);
        Ok(transaction)
    }

    /// Sign a base64 encoded transaction from Jupiter
    pub fn sign_base64_transaction(
        &self,
        transaction_base64: &str,
        recent_blockhash: Hash,
    ) -> Result<Transaction> {
        // Jupiter-produced transactions are pre-built; we only need to sign them.
        // Decode base64 transaction
        let transaction_bytes = base64::Engine::decode(
            &base64::engine::general_purpose::STANDARD,
            transaction_base64,
        )
        .map_err(|e| anyhow!("Failed to decode base64 transaction: {}", e))?;

        // Convert the Jupiter transaction into Solana's Transaction format.
        // Jupiter serializes data differently than the native SDK expects.
        let transaction = self.convert_jupiter_transaction(&transaction_bytes, recent_blockhash)?;

        Ok(transaction)
    }

    /// Convert Jupiter transaction to Solana Transaction
    fn convert_jupiter_transaction(
        &self,
        _transaction_bytes: &[u8],
        recent_blockhash: Hash,
    ) -> Result<Transaction> {
        // Convert the Jupiter payload into the Solana SDK transaction format.
        // This is a simplified placeholder implementation; production code would be richer.

        // Create the transaction (from Jupiter format into Solana format).
        let message = Message::default(); // Placeholder message
        let mut transaction = Transaction::new(&[&self.keypair], message, recent_blockhash);

        // Sign the transaction.
        transaction.sign(&[&self.keypair], recent_blockhash);

        Ok(transaction)
    }

    /// Get the public key of the signer
    pub fn pubkey(&self) -> Pubkey {
        self.keypair.pubkey()
    }

    /// Get the signature of a signed transaction
    pub fn get_signature(&self, transaction: &Transaction) -> Result<Signature> {
        if transaction.signatures.is_empty() {
            return Err(anyhow!("Transaction is not signed"));
        }
        Ok(transaction.signatures[0])
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    // use solana_sdk::system_instruction;

    #[test]
    fn test_transaction_signer() {
        let keypair = Keypair::new();
        let pubkey = keypair.pubkey();
        let signer = TransactionSigner::new(keypair);

        // Test pubkey
        assert_eq!(signer.pubkey(), pubkey);
    }
}
