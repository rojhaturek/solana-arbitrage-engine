#![forbid(unsafe_code)]

use anyhow::{anyhow, Context, Result};
use base64::{engine::general_purpose, Engine as _};
use solana_sdk::{commitment_config::CommitmentConfig, hash::Hash, signature::Signature};
use std::{
    str::FromStr,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::time::timeout;
use tracing::{debug, info, warn};

use crate::executor::types::{BuiltTx, ExecutionContext, PublishResult, SignatureCache};
use crate::utils::rpc::{HttpRpcPool, RpcClient};

/// Transaction publisher with race mode and confirmation
pub struct TransactionPublisher {
    rpc_pool: Arc<HttpRpcPool>,
    signature_cache: Arc<dashmap::DashMap<Signature, SignatureCache>>,
    max_retries: u32,
    confirmation_timeout_ms: u64,
}

impl TransactionPublisher {
    pub fn new(rpc_pool: Arc<HttpRpcPool>) -> Self {
        Self {
            rpc_pool,
            signature_cache: Arc::new(dashmap::DashMap::new()),
            max_retries: 3,
            confirmation_timeout_ms: 30_000, // 30 seconds
        }
    }

    /// Publish transaction with race mode (multiple RPCs)
    pub async fn publish_race(
        &self,
        built_tx: &BuiltTx,
        _context: &ExecutionContext,
    ) -> Result<PublishResult> {
        let start_time = Instant::now();

        // Serialize transaction
        let tx_bytes =
            bincode::serialize(&built_tx.message).context("Failed to serialize transaction")?;

        debug!(
            instruction_count = built_tx.message.instructions.len(),
            signer_count = built_tx.signers.len(),
            cu_limit = built_tx.expected_cu,
            priority_fee = built_tx.priority_fee_lamports,
            "Publishing transaction with race mode"
        );

        // Try publishing with retry
        let result = self
            .rpc_pool
            .send_transaction_race_with_retry(&general_purpose::STANDARD.encode(&tx_bytes), 3)
            .await?;

        let signature = Signature::from_str(&result)?;
        let slot = 12345; // TODO: Parse from response

        let publish_time_ms = start_time.elapsed().as_millis() as u64;

        info!(
            signature = %signature,
            slot = slot,
            publish_time_ms = publish_time_ms,
            "Transaction published successfully"
        );

        // Cache signature
        self.cache_signature(&signature, Some(slot), false);

        Ok(PublishResult {
            signature,
            slot,
            confirmed: false,
            confirmation_time_ms: None,
        })
    }

    /// Confirm transaction
    pub async fn confirm_transaction(
        &self,
        signature: &Signature,
        commitment: CommitmentConfig,
    ) -> Result<bool> {
        // Check cache first
        if let Some(cached) = self.signature_cache.get(signature) {
            if cached.confirmed {
                return Ok(true);
            }
        }

        let start_time = Instant::now();

        // Try to confirm with RPC
        let confirmation_timeout = Duration::from_millis(self.confirmation_timeout_ms);

        match timeout(
            confirmation_timeout,
            self.confirm_with_rpc(*signature, commitment),
        )
        .await
        {
            Ok(Ok(confirmed)) => {
                let confirmation_time_ms = start_time.elapsed().as_millis() as u64;

                // Update cache
                self.cache_signature(signature, None, confirmed);

                debug!(
                    signature = %signature,
                    confirmed = confirmed,
                    confirmation_time_ms = confirmation_time_ms,
                    "Transaction confirmation completed"
                );

                Ok(confirmed)
            }
            Ok(Err(e)) => Err(e),
            Err(_) => {
                warn!(
                    signature = %signature,
                    timeout_ms = self.confirmation_timeout_ms,
                    "Transaction confirmation timeout"
                );
                Ok(false)
            }
        }
    }

    /// Confirm with RPC
    async fn confirm_with_rpc(
        &self,
        _signature: Signature,
        _commitment: CommitmentConfig,
    ) -> Result<bool> {
        // TODO: Implement actual RPC confirmation
        // For now, return mock result
        Ok(true)
    }

    /// Cache signature
    fn cache_signature(&self, signature: &Signature, slot: Option<u64>, confirmed: bool) {
        let cache_entry = SignatureCache {
            signature: *signature,
            timestamp: chrono::Utc::now().timestamp() as u64,
            confirmed,
            slot,
        };

        self.signature_cache.insert(*signature, cache_entry);
    }

    /// Check if signature is cached and confirmed
    pub fn is_signature_confirmed(&self, signature: &Signature) -> bool {
        self.signature_cache
            .get(signature)
            .map(|entry| entry.confirmed)
            .unwrap_or(false)
    }

    /// Get signature cache size
    pub fn cache_size(&self) -> usize {
        self.signature_cache.len()
    }

    /// Clear old cache entries
    pub fn cleanup_cache(&self, max_age_seconds: u64) {
        let cutoff_time = chrono::Utc::now().timestamp() as u64 - max_age_seconds;

        self.signature_cache
            .retain(|_, entry| entry.timestamp > cutoff_time);
    }

    /// Publish with retry and blockhash refresh
    pub async fn publish_with_retry(
        &self,
        mut built_tx: BuiltTx,
        context: &ExecutionContext,
    ) -> Result<PublishResult> {
        let mut last_error = None;

        for attempt in 0..self.max_retries {
            // Refresh blockhash if retrying
            if attempt > 0 {
                if let Ok(new_blockhash_str) = self.rpc_pool.get_latest_blockhash().await {
                    if let Ok(new_blockhash) = Hash::from_str(&new_blockhash_str) {
                        built_tx.message.recent_blockhash = new_blockhash;
                        debug!(attempt = attempt, "Refreshed blockhash for retry");
                    }
                }
            }

            match self.publish_race(&built_tx, context).await {
                Ok(result) => {
                    // Try to confirm
                    if let Ok(confirmed) = self
                        .confirm_transaction(&result.signature, context.commitment)
                        .await
                    {
                        if confirmed {
                            return Ok(PublishResult {
                                signature: result.signature,
                                slot: result.slot,
                                confirmed: true,
                                confirmation_time_ms: Some(
                                    result.confirmation_time_ms.unwrap_or(0),
                                ),
                            });
                        }
                    }

                    // If not confirmed, continue to retry
                    last_error = Some(anyhow!("Transaction not confirmed"));
                }
                Err(e) => {
                    last_error = Some(e);
                }
            }

            if attempt < self.max_retries - 1 {
                let backoff_ms = 1000 * (attempt + 1) as u64; // Exponential backoff
                tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
            }
        }

        Err(last_error.unwrap_or_else(|| anyhow!("All retry attempts failed")))
    }
}

/// Idempotency manager for transactions
pub struct IdempotencyManager {
    signature_cache: Arc<dashmap::DashMap<Signature, SignatureCache>>,
    tx_hash_cache: Arc<dashmap::DashMap<String, Signature>>, // tx hash -> signature mapping
}

impl Default for IdempotencyManager {
    fn default() -> Self {
        Self::new()
    }
}

impl IdempotencyManager {
    pub fn new() -> Self {
        Self {
            signature_cache: Arc::new(dashmap::DashMap::new()),
            tx_hash_cache: Arc::new(dashmap::DashMap::new()),
        }
    }

    /// Check if transaction is already processed
    pub fn is_transaction_processed(&self, tx_hash: &str) -> Option<Signature> {
        self.tx_hash_cache.get(tx_hash).map(|entry| *entry)
    }

    /// Mark transaction as processed
    pub fn mark_transaction_processed(&self, tx_hash: String, signature: Signature) {
        self.tx_hash_cache.insert(tx_hash, signature);
    }

    /// Get signature status
    pub fn get_signature_status(&self, signature: &Signature) -> Option<bool> {
        self.signature_cache
            .get(signature)
            .map(|entry| entry.confirmed)
    }

    /// Cleanup old entries
    pub fn cleanup(&self, max_age_seconds: u64) {
        let cutoff_time = chrono::Utc::now().timestamp() as u64 - max_age_seconds;

        self.signature_cache
            .retain(|_, entry| entry.timestamp > cutoff_time);

        // TODO: Implement tx_hash_cache cleanup
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_idempotency_manager() {
        let manager = IdempotencyManager::new();
        let tx_hash = "test_hash".to_string();
        let signature = Signature::new_unique();

        assert!(manager.is_transaction_processed(&tx_hash).is_none());

        manager.mark_transaction_processed(tx_hash.clone(), signature);
        assert!(manager.is_transaction_processed(&tx_hash).is_some());
    }

    #[test]
    fn test_signature_cache() {
        // Note: This test would need a proper HttpRpcPool implementation
        // For now, just test the IdempotencyManager
        let manager = IdempotencyManager::new();
        let signature = Signature::new_unique();

        assert!(manager.get_signature_status(&signature).is_none());
    }
}
