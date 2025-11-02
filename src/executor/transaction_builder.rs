#![forbid(unsafe_code)]

use anyhow::Result;
use solana_client::nonblocking::rpc_client::RpcClient;
use solana_sdk::{
    compute_budget::ComputeBudgetInstruction,
    message::Message,
    pubkey::Pubkey,
    signature::{Keypair, Signature},
    signer::Signer,
    system_instruction,
    transaction::{Transaction, VersionedTransaction},
};
use spl_associated_token_account::{
    get_associated_token_address, instruction::create_associated_token_account,
};
use spl_token::instruction as token_instruction;
use std::str::FromStr;
use tracing::{debug, info};

/// Transaction builder used to construct custom transactions.
pub struct TransactionBuilder {
    rpc_client: RpcClient,
}

impl TransactionBuilder {
    pub fn new(rpc_url: &str) -> Self {
        Self {
            rpc_client: RpcClient::new(rpc_url.to_string()),
        }
    }

    /// Build a simple SOL -> SPL token swap transaction.
    pub async fn create_sol_to_token_swap(
        &self,
        payer: &Keypair,
        token_mint: &Pubkey,
        amount_in_lamports: u64,
        _minimum_amount_out: u64,
        priority_fee_lamports: u64,
    ) -> Result<VersionedTransaction> {
        let payer_pubkey = payer.pubkey();

        // Derive the associated token account address.
        let token_account = get_associated_token_address(&payer_pubkey, token_mint);

        let mut instructions = Vec::new();

        // Compute budget instructions
        instructions.push(ComputeBudgetInstruction::set_compute_unit_limit(200_000));
        instructions.push(ComputeBudgetInstruction::set_compute_unit_price(
            priority_fee_lamports,
        ));

        // Create the token account if it does not exist.
        if self.rpc_client.get_account(&token_account).await.is_err() {
            instructions.push(create_associated_token_account(
                &payer_pubkey,
                &payer_pubkey,
                token_mint,
                &spl_token::id(),
            ));
        }

        // Create the WSOL account and transfer SOL into it.
        let wsol_mint = Pubkey::from_str("So11111111111111111111111111111111111111112")?;
        let wsol_account = get_associated_token_address(&payer_pubkey, &wsol_mint);

        // Create the WSOL account if it does not exist.
        if self.rpc_client.get_account(&wsol_account).await.is_err() {
            instructions.push(create_associated_token_account(
                &payer_pubkey,
                &payer_pubkey,
                &wsol_mint,
                &spl_token::id(),
            ));
        }

        // Move native SOL into the WSOL account.
        instructions.push(system_instruction::transfer(
            &payer_pubkey,
            &wsol_account,
            amount_in_lamports,
        ));

        // Sync the WSOL account so it reflects the wrapped balance.
        instructions.push(token_instruction::sync_native(
            &spl_token::id(),
            &wsol_account,
        )?);

        // A real swap instruction can be injected here.
        // For now we keep the example as a simple transfer.

        // Fetch the recent blockhash.
        let recent_blockhash = self.rpc_client.get_latest_blockhash().await?;

        // Build the message.
        let message = Message::new(&instructions, Some(&payer_pubkey));

        // Create and sign the transaction.
        let mut transaction = Transaction::new_unsigned(message);
        transaction.sign(&[payer], recent_blockhash);

        // Convert into a VersionedTransaction (legacy variant).
        let versioned_tx = VersionedTransaction::from(transaction);

        Ok(versioned_tx)
    }

    /// Build a simple SOL transfer transaction.
    pub async fn create_sol_transfer(
        &self,
        payer: &Keypair,
        recipient: &Pubkey,
        lamports: u64,
        priority_fee: u64,
    ) -> Result<VersionedTransaction> {
        let payer_pubkey = payer.pubkey();

        // Compute budget
        let mut instructions = vec![
            ComputeBudgetInstruction::set_compute_unit_limit(200_000),
            ComputeBudgetInstruction::set_compute_unit_price(priority_fee),
        ];

        // Transfer instruction
        instructions.push(system_instruction::transfer(
            &payer_pubkey,
            recipient,
            lamports,
        ));

        // Recent blockhash
        let recent_blockhash = self.rpc_client.get_latest_blockhash().await?;

        // Construct the message.
        let message = Message::new(&instructions, Some(&payer_pubkey));

        // Create and sign the transaction.
        let mut transaction = Transaction::new_unsigned(message);
        transaction.sign(&[payer], recent_blockhash);

        // Convert into a VersionedTransaction (legacy variant).
        let versioned_tx = VersionedTransaction::from(transaction);

        Ok(versioned_tx)
    }

    /// Simulate a transaction.
    pub async fn simulate_transaction(&self, transaction: &VersionedTransaction) -> Result<()> {
        let simulation = self.rpc_client.simulate_transaction(transaction).await?;

        if let Some(err) = simulation.value.err {
            return Err(anyhow::anyhow!("Simulation failed: {:?}", err));
        }

        debug!(
            "Simulation successful: {:?} CU",
            simulation.value.units_consumed
        );
        Ok(())
    }

    /// Send and confirm a transaction.
    pub async fn send_and_confirm(&self, transaction: &VersionedTransaction) -> Result<Signature> {
        // Simulate first.
        self.simulate_transaction(transaction).await?;

        // Send to the cluster.
        let signature = self
            .rpc_client
            .send_and_confirm_transaction(transaction)
            .await?;

        info!("Transaction confirmed: {}", signature);
        Ok(signature)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::app::{
        AppConfig, ExecutionMode, JitoConfig, JupConfig, Network, OrcaConfig, RaydiumConfig,
    };
    use std::path::PathBuf;

    #[allow(dead_code)]
    fn create_test_config() -> AppConfig {
        AppConfig {
            network: Network::Mainnet,
            keypair_path: PathBuf::from("keypair.json"),
            exec_mode: ExecutionMode::Shadow,
            admin_token: "test".to_string(),
            rpc_http_urls: vec!["https://api.mainnet-beta.solana.com".to_string()],
            rpc_ws_urls: vec!["wss://api.mainnet-beta.solana.com".to_string()],
            rpc_timeout_ms: 5000,
            rpc_max_concurrency: 10,
            rpc_rps: 100,
            priority_fee_microlamports: 1000,
            max_slippage_bps: 200,
            min_pnl_usd: 0.0,
            daily_stop_loss_usd: 500,
            max_notional_usd: 10000,
            allow_list: vec![],
            deny_list: vec![],
            jup: JupConfig {
                base_url: "https://public.jupiterapi.com".to_string(),
                quote_endpoints: vec!["/quote".to_string(), "/v6/quote".to_string()],
                swap_url: "https://public.jupiterapi.com/swap".to_string(),
                api_key: None,
                ..Default::default()
            },
            jito: JitoConfig::default(),
            raydium: RaydiumConfig {
                base_url: Some("https://api-v3.raydium.io".to_string()),
                api_key: None,
                ..Default::default()
            },
            orca: OrcaConfig {
                base_url: Some("https://api.orca.so".to_string()),
                api_key: None,
            },
            flash_loan: Default::default(),
            oracle: Default::default(),
            auto_run: Default::default(),
            arbitrage: Default::default(),
            http_bind: "0.0.0.0:8080".to_string(),
        }
    }

    fn load_keypair() -> Result<Keypair> {
        let keypair_data = std::fs::read("keypair.json")?;
        let keypair_array: Vec<u8> = serde_json::from_slice(&keypair_data)?;
        let keypair = Keypair::from_bytes(&keypair_array)?;
        Ok(keypair)
    }

    #[tokio::test]
    async fn test_transaction_builder() -> Result<()> {
        let builder = TransactionBuilder::new("https://api.mainnet-beta.solana.com");

        // Load the test keypair
        if let Ok(keypair) = load_keypair() {
            let recipient = Pubkey::from_str("11111111111111111111111111111112")?; // System program

            // Build the SOL transfer transaction
            let tx = builder
                .create_sol_transfer(
                    &keypair, &recipient, 1000,  // 1000 lamports
                    50000, // 50k microlamports priority fee
                )
                .await?;

            println!("✅ Transaction created");
            println!("   Signatures: {} adet", tx.signatures.len());

            // Simulate the transaction
            match builder.simulate_transaction(&tx).await {
                Ok(_) => {
                    println!("✅ Simulation is successful");
                }
                Err(e) => {
                    println!("⚠️ Simulation error: {}", e);
                }
            }
        } else {
            println!("⚠️ Failed to load keypair, test skipped");
        }

        Ok(())
    }
}
