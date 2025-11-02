use axum::{
    extract::{Query, State},
    http::StatusCode,
    response::Json,
    routing::get,
    Router,
};
use base64::{engine::general_purpose, Engine as _};
use serde::{Deserialize, Serialize};
use solana_client::{rpc_client::RpcClient, rpc_config::RpcSendTransactionConfig};
use solana_sdk::{
    commitment_config::{CommitmentConfig, CommitmentLevel},
    hash::Hash,
    instruction::Instruction,
    message::VersionedMessage,
    pubkey::Pubkey,
    signature::{Keypair, Signature, Signer},
    transaction::{Transaction, VersionedTransaction},
};
use spl_associated_token_account::{
    get_associated_token_address, instruction::create_associated_token_account,
};

use crate::{
    api::server::AppState,
    config::AppConfig,
    dex::{
        traits::{QuoteRequest, SwapRequest},
        types::DexSource,
    },
};
use anyhow::{anyhow, Result};
// Imports required for VersionedTransaction signing

#[derive(Deserialize)]
pub struct ExecuteSwapQuery {
    pub input_mint: String,
    pub output_mint: String,
    pub amount: String,
    pub slippage_bps: Option<u32>,
    pub max_accounts: Option<u32>,
    pub only_direct_routes: Option<bool>,
    pub dex_source: Option<String>,
}

#[derive(Serialize)]
pub struct ExecuteSwapResponse {
    pub success: bool,
    pub message: String,
    pub transaction_signature: Option<String>,
    pub quote: Option<serde_json::Value>,
    pub error: Option<String>,
}

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/execute/swap", get(execute_swap))
        .route("/execute/raydium", get(execute_raydium_swap))
        .route(
            "/execute/raydium/broadcast",
            get(execute_and_broadcast_raydium),
        )
}

async fn execute_swap(
    State(state): State<AppState>,
    Query(query): Query<ExecuteSwapQuery>,
) -> Result<Json<ExecuteSwapResponse>, StatusCode> {
    let amount = match query.amount.parse::<u128>() {
        Ok(amount) => amount,
        Err(_) => {
            return Ok(Json(ExecuteSwapResponse {
                success: false,
                message: "Invalid amount".to_string(),
                transaction_signature: None,
                quote: None,
                error: Some("Invalid amount format".to_string()),
            }));
        }
    };

    let slippage_bps = query.slippage_bps.unwrap_or(state.config.max_slippage_bps);

    let quote_req = QuoteRequest {
        input_mint: query.input_mint.clone(),
        output_mint: query.output_mint.clone(),
        amount_in_base_units: amount,
        max_slippage_bps: slippage_bps,
        max_accounts: query.max_accounts,
        only_direct_routes: query.only_direct_routes,
    };

    let target_source = match query.dex_source.as_deref() {
        Some(raw) => match parse_dex_source(raw) {
            Ok(source) => source,
            Err(err) => {
                return Ok(Json(ExecuteSwapResponse {
                    success: false,
                    message: format!("Unsupported dex source: {}", raw),
                    transaction_signature: None,
                    quote: None,
                    error: Some(err),
                }));
            }
        },
        None => DexSource::Jupiter,
    };

    tracing::info!(
        "🚀 Execute swap via {:?}: {} -> {} (amount={})",
        target_source,
        query.input_mint,
        query.output_mint,
        amount
    );

    let connector = match state
        .dex_connectors
        .iter()
        .find(|c| c.source() == target_source)
    {
        Some(connector) => connector.clone(),
        None => {
            return Ok(Json(ExecuteSwapResponse {
                success: false,
                message: format!("{} connector not found", dex_source_label(target_source)),
                transaction_signature: None,
                quote: None,
                error: Some("Requested connector is not available".to_string()),
            }));
        }
    };

    let quote_response = match connector.quote(quote_req).await {
        Ok(quote) => quote,
        Err(e) => {
            return Ok(Json(ExecuteSwapResponse {
                success: false,
                message: format!("Failed to get {} quote", dex_source_label(target_source)),
                transaction_signature: None,
                quote: None,
                error: Some(format!("Quote error: {}", e)),
            }));
        }
    };

    let quote_value = serde_json::to_value(&quote_response).unwrap_or_default();

    let keypair = load_keypair_from_config(&state.config).map_err(|e| {
        tracing::error!("Failed to load keypair: {}", e);
        StatusCode::INTERNAL_SERVER_ERROR
    })?;
    let user_pubkey = keypair.pubkey();

    if matches!(target_source, DexSource::Jupiter) {
        let output_mint = match query.output_mint.parse::<Pubkey>() {
            Ok(mint) => mint,
            Err(e) => {
                return Ok(Json(ExecuteSwapResponse {
                    success: false,
                    message: "Invalid output mint".to_string(),
                    transaction_signature: None,
                    quote: Some(quote_value.clone()),
                    error: Some(format!("Invalid output mint: {}", e)),
                }));
            }
        };

        let sol_mint = "So11111111111111111111111111111111111111112"
            .parse::<Pubkey>()
            .unwrap();

        if output_mint != sol_mint {
            match get_or_create_ata_ixs(&user_pubkey, &output_mint, state.rpc_client.as_ref()) {
                Ok(instructions) => {
                    if !instructions.is_empty() {
                        tracing::info!("Creating ATA for output mint {} before swap", output_mint);

                        let recent_blockhash = match state.rpc_client.get_latest_blockhash() {
                            Ok(hash) => hash,
                            Err(e) => {
                                tracing::error!("Failed to get blockhash for ATA creation: {}", e);
                                return Ok(Json(ExecuteSwapResponse {
                                    success: false,
                                    message: "Failed to create ATA".to_string(),
                                    transaction_signature: None,
                                    quote: Some(quote_value.clone()),
                                    error: Some(format!("Blockhash error: {}", e)),
                                }));
                            }
                        };

                        let mut ata_transaction =
                            Transaction::new_with_payer(&instructions, Some(&user_pubkey));
                        ata_transaction.sign(&[&keypair], recent_blockhash);

                        if let Err(e) = state
                            .rpc_client
                            .send_and_confirm_transaction_with_spinner_and_commitment(
                                &ata_transaction,
                                CommitmentConfig::confirmed(),
                            )
                        {
                            tracing::error!("Failed to create ATA: {}", e);
                            return Ok(Json(ExecuteSwapResponse {
                                success: false,
                                message: "ATA creation failed".to_string(),
                                transaction_signature: None,
                                quote: Some(quote_value.clone()),
                                error: Some(format!("ATA error: {}", e)),
                            }));
                        }

                        tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;
                    }
                }
                Err(e) => {
                    tracing::error!("Failed to prepare ATA: {}", e);
                    return Ok(Json(ExecuteSwapResponse {
                        success: false,
                        message: "Failed to prepare ATA".to_string(),
                        transaction_signature: None,
                        quote: Some(quote_value.clone()),
                        error: Some(format!("ATA error: {}", e)),
                    }));
                }
            }
        } else {
            tracing::info!("Output is SOL - no ATA creation needed");
        }
    }

    let priority_fee_lamports = if state.config.priority_fee_microlamports == 0 {
        None
    } else {
        Some((state.config.priority_fee_microlamports + 999_999) / 1_000_000)
    };

    let swap_req = SwapRequest {
        quote_response: quote_response.clone(),
        user_public_key: user_pubkey.to_string(),
        compute_unit_price: None,
        prioritization_fee_lamports: priority_fee_lamports,
        slippage_bps: Some(slippage_bps),
    };

    let swap_response = match connector.swap(swap_req).await {
        Ok(response) => response,
        Err(e) => {
            return Ok(Json(ExecuteSwapResponse {
                success: false,
                message: format!("{} swap execution failed", dex_source_label(target_source)),
                transaction_signature: None,
                quote: Some(quote_value.clone()),
                error: Some(format!("Swap error: {}", e)),
            }));
        }
    };

    let transaction_signature = if !swap_response.transaction_base64.trim().is_empty() {
        match sign_and_broadcast_base64_transaction(
            &swap_response.transaction_base64,
            state.rpc_client.as_ref(),
            &keypair,
        ) {
            Ok(sig) => Some(sig),
            Err(e) => {
                return Ok(Json(ExecuteSwapResponse {
                    success: false,
                    message: "Transaction processing failed".to_string(),
                    transaction_signature: None,
                    quote: Some(quote_value.clone()),
                    error: Some(format!("Broadcast error: {}", e)),
                }));
            }
        }
    } else {
        swap_response.transaction_signature.clone()
    };

    if transaction_signature.is_none() {
        return Ok(Json(ExecuteSwapResponse {
            success: false,
            message: "Connector did not return a broadcastable transaction".to_string(),
            transaction_signature: None,
            quote: Some(quote_value.clone()),
            error: Some("Missing transaction data".to_string()),
        }));
    }

    let signature = transaction_signature.unwrap();
    let message = format!(
        "{} swap executed and broadcasted successfully!",
        dex_source_label(target_source)
    );

    Ok(Json(ExecuteSwapResponse {
        success: true,
        message,
        transaction_signature: Some(signature),
        quote: Some(quote_value),
        error: None,
    }))
}

/// Load keypair from config (account ownership validation is crucial)
fn load_keypair_from_config(config: &AppConfig) -> Result<solana_sdk::signature::Keypair> {
    let keypair_data = std::fs::read_to_string(&config.keypair_path)
        .map_err(|e| anyhow!("Failed to read keypair file: {}", e))?;

    let keypair_array: Vec<u8> = serde_json::from_str(&keypair_data)
        .map_err(|e| anyhow!("Failed to parse keypair JSON: {}", e))?;

    solana_sdk::signature::Keypair::from_bytes(&keypair_array)
        .map_err(|e| anyhow!("Failed to create keypair from bytes: {}", e))
}

/// Get or create ATA instructions for the output token (handles SOL token account mismatch)
fn get_or_create_ata_ixs(
    user_pubkey: &Pubkey,
    mint: &Pubkey,
    rpc_client: &solana_client::rpc_client::RpcClient,
) -> Result<Vec<Instruction>> {
    let ata_address = get_associated_token_address(user_pubkey, mint);

    // Check if ATA exists
    match rpc_client.get_account(&ata_address) {
        Ok(_) => {
            tracing::info!("ATA already exists for mint {}: {}", mint, ata_address);
            Ok(vec![])
        }
        Err(_) => {
            tracing::info!("Creating ATA for mint {}: {}", mint, ata_address);
            let ix = create_associated_token_account(
                user_pubkey,      // payer
                user_pubkey,      // owner
                mint,             // mint
                &spl_token::id(), // token program
            );
            Ok(vec![ix])
        }
    }
}

// Helper to create the SOL token account; Jupiter should handle this automatically

fn parse_dex_source(raw: &str) -> Result<DexSource, String> {
    let normalized = raw.trim().to_ascii_uppercase();
    match normalized.as_str() {
        "JUPITER" => Ok(DexSource::Jupiter),
        "RAYDIUM" => Ok(DexSource::Raydium),
        "ORCA" => Ok(DexSource::Orca),
        "LOCAL_AMM" | "LOCALAMM" => Ok(DexSource::LocalAmm),
        other => Err(format!("Unsupported dex_source '{}'", other)),
    }
}

fn dex_source_label(source: DexSource) -> &'static str {
    match source {
        DexSource::Jupiter => "Jupiter",
        DexSource::Raydium => "Raydium",
        DexSource::Orca => "Orca",
        DexSource::LocalAmm => "LocalAmm",
    }
}

/// Execute Raydium native swap
async fn execute_raydium_swap(
    State(state): State<AppState>,
    Query(query): Query<ExecuteSwapQuery>,
) -> Result<Json<ExecuteSwapResponse>, StatusCode> {
    tracing::info!(
        "🚀 Starting Raydium native swap: {} -> {} ({})",
        query.input_mint,
        query.output_mint,
        query.amount
    );

    let amount = match query.amount.parse::<u128>() {
        Ok(amount) => amount,
        Err(_) => {
            return Ok(Json(ExecuteSwapResponse {
                success: false,
                message: "Invalid amount".to_string(),
                transaction_signature: None,
                quote: None,
                error: Some("Invalid amount format".to_string()),
            }));
        }
    };

    // Locate the Raydium connector
    let raydium_connector = match state
        .dex_connectors
        .iter()
        .find(|c| matches!(c.source(), crate::dex::types::DexSource::Raydium))
    {
        Some(connector) => connector,
        None => {
            return Ok(Json(ExecuteSwapResponse {
                success: false,
                message: "Raydium connector not found".to_string(),
                transaction_signature: None,
                quote: None,
                error: Some("Raydium connector not available".to_string()),
            }));
        }
    };

    // 1. Quote al
    let quote_req = QuoteRequest {
        input_mint: query.input_mint.clone(),
        output_mint: query.output_mint.clone(),
        amount_in_base_units: amount,
        max_slippage_bps: query.slippage_bps.unwrap_or(250), // 2.5% default for Raydium
        max_accounts: query.max_accounts,
        only_direct_routes: query.only_direct_routes,
    };

    let quote_response = match raydium_connector.quote(quote_req).await {
        Ok(quote) => quote,
        Err(e) => {
            return Ok(Json(ExecuteSwapResponse {
                success: false,
                message: "Failed to get Raydium quote".to_string(),
                transaction_signature: None,
                quote: None,
                error: Some(format!("Raydium quote error: {}", e)),
            }));
        }
    };

    tracing::info!(
        "✅ Raydium quote received: {} -> {} lamports",
        quote_response.amount_in_base_units,
        quote_response.amount_out_base_units
    );

    // Step 2: load keypair
    let keypair = match load_keypair_from_config(&state.config) {
        Ok(kp) => kp,
        Err(e) => {
            return Ok(Json(ExecuteSwapResponse {
                success: false,
                message: "Failed to load keypair".to_string(),
                transaction_signature: None,
                quote: Some(serde_json::to_value(&quote_response).unwrap_or_default()),
                error: Some(format!("Keypair error: {}", e)),
            }));
        }
    };

    // 3. Raydium native swap
    let priority_fee_lamports = if state.config.priority_fee_microlamports == 0 {
        None
    } else {
        Some((state.config.priority_fee_microlamports + 999_999) / 1_000_000)
    };

    let swap_req = SwapRequest {
        quote_response: quote_response.clone(),
        user_public_key: keypair.pubkey().to_string(),
        compute_unit_price: None,
        prioritization_fee_lamports: priority_fee_lamports,
        slippage_bps: Some(state.config.max_slippage_bps),
    };

    let swap_response = match raydium_connector.swap(swap_req).await {
        Ok(response) => response,
        Err(e) => {
            return Ok(Json(ExecuteSwapResponse {
                success: false,
                message: "Raydium native swap failed".to_string(),
                transaction_signature: None,
                quote: Some(serde_json::to_value(&quote_response).unwrap_or_default()),
                error: Some(format!("Raydium swap error: {}", e)),
            }));
        }
    };

    tracing::info!(
        "✅ Raydium native transaction ready: {} bytes",
        swap_response.transaction_base64.len()
    );

    let mut quote_json = serde_json::to_value(&quote_response).unwrap_or_default();
    if let Some(obj) = quote_json.as_object_mut() {
        obj.insert(
            "transaction_base64".to_string(),
            serde_json::Value::String(swap_response.transaction_base64.clone()),
        );
    }

    Ok(Json(ExecuteSwapResponse {
        success: true,
        message: "Raydium transaction built; sign and broadcast separately.".to_string(),
        transaction_signature: None,
        quote: Some(quote_json),
        error: None,
    }))
}

/// Execute and broadcast Raydium native swap to Solana mainnet
async fn execute_and_broadcast_raydium(
    State(state): State<AppState>,
    Query(query): Query<ExecuteSwapQuery>,
) -> Result<Json<ExecuteSwapResponse>, StatusCode> {
    tracing::info!(
        "🚀 Starting Raydium BROADCAST: {} -> {} ({})",
        query.input_mint,
        query.output_mint,
        query.amount
    );

    let amount = match query.amount.parse::<u128>() {
        Ok(amount) => amount,
        Err(_) => {
            return Ok(Json(ExecuteSwapResponse {
                success: false,
                message: "Invalid amount".to_string(),
                transaction_signature: None,
                quote: None,
                error: Some("Invalid amount format".to_string()),
            }));
        }
    };

    // Locate the Raydium connector
    let raydium_connector = match state
        .dex_connectors
        .iter()
        .find(|c| matches!(c.source(), crate::dex::types::DexSource::Raydium))
    {
        Some(connector) => connector,
        None => {
            return Ok(Json(ExecuteSwapResponse {
                success: false,
                message: "Raydium connector not found".to_string(),
                transaction_signature: None,
                quote: None,
                error: Some("Raydium connector not available".to_string()),
            }));
        }
    };

    // 1. Quote al
    let quote_req = QuoteRequest {
        input_mint: query.input_mint.clone(),
        output_mint: query.output_mint.clone(),
        amount_in_base_units: amount,
        max_slippage_bps: query.slippage_bps.unwrap_or(250),
        max_accounts: query.max_accounts,
        only_direct_routes: query.only_direct_routes,
    };

    let quote_response = match raydium_connector.quote(quote_req).await {
        Ok(quote) => quote,
        Err(e) => {
            return Ok(Json(ExecuteSwapResponse {
                success: false,
                message: "Failed to get Raydium quote".to_string(),
                transaction_signature: None,
                quote: None,
                error: Some(format!("Raydium quote error: {}", e)),
            }));
        }
    };

    // Step 2: load keypair
    let keypair = match load_keypair_from_config(&state.config) {
        Ok(kp) => kp,
        Err(e) => {
            return Ok(Json(ExecuteSwapResponse {
                success: false,
                message: "Failed to load keypair".to_string(),
                transaction_signature: None,
                quote: Some(serde_json::to_value(&quote_response).unwrap_or_default()),
                error: Some(format!("Keypair error: {}", e)),
            }));
        }
    };

    tracing::info!("✅ Keypair loaded: {}", keypair.pubkey());

    // 3. Raydium native swap transaction build
    let priority_fee_lamports = if state.config.priority_fee_microlamports == 0 {
        None
    } else {
        Some((state.config.priority_fee_microlamports + 999_999) / 1_000_000)
    };

    let swap_req = SwapRequest {
        quote_response: quote_response.clone(),
        user_public_key: keypair.pubkey().to_string(),
        compute_unit_price: None,
        prioritization_fee_lamports: priority_fee_lamports,
        slippage_bps: Some(state.config.max_slippage_bps),
    };

    let swap_response = match raydium_connector.swap(swap_req).await {
        Ok(response) => response,
        Err(e) => {
            return Ok(Json(ExecuteSwapResponse {
                success: false,
                message: "Raydium native swap failed".to_string(),
                transaction_signature: None,
                quote: Some(serde_json::to_value(&quote_response).unwrap_or_default()),
                error: Some(format!("Raydium swap error: {}", e)),
            }));
        }
    };

    // Step 4: sign and broadcast the transaction
    tracing::info!("🔐 Transaction is signed and broadcast...");

    match sign_and_broadcast_raydium_transaction(
        &swap_response.transaction_base64,
        state.rpc_client.as_ref(),
        &keypair,
    ) {
        Ok(signature) => {
            tracing::info!("🎉 Raydium swap was successful!Signature: {}", signature);

            let solscan_url = format!("https://solscan.io/tx/{}", signature);

            Ok(Json(ExecuteSwapResponse {
                success: true,
                message: format!("Radium swap successful!Solscan: {}", solscan_url),
                transaction_signature: Some(signature),
                quote: Some(serde_json::to_value(&quote_response).unwrap_or_default()),
                error: None,
            }))
        }
        Err(e) => {
            tracing::error!("❌ Transaction broadcast error: {}", e);

            Ok(Json(ExecuteSwapResponse {
                success: false,
                message: "Transaction broadcast failed".to_string(),
                transaction_signature: None,
                quote: Some(serde_json::to_value(&quote_response).unwrap_or_default()),
                error: Some(format!("Broadcast error: {}", e)),
            }))
        }
    }
}

enum SignedTransactionWrapper {
    Legacy(Transaction),
    Versioned(VersionedTransaction),
}

impl SignedTransactionWrapper {
    fn recent_blockhash(&self) -> Hash {
        match self {
            SignedTransactionWrapper::Legacy(tx) => tx.message.recent_blockhash,
            SignedTransactionWrapper::Versioned(tx) => *tx.message.recent_blockhash(),
        }
    }

    fn send_with_preflight(&self, rpc_client: &RpcClient) -> Result<Signature> {
        let config = RpcSendTransactionConfig {
            preflight_commitment: Some(CommitmentLevel::Processed),
            max_retries: Some(3),
            ..Default::default()
        };
        let commitment = CommitmentConfig::confirmed();

        let result = match self {
            SignedTransactionWrapper::Legacy(tx) => rpc_client
                .send_and_confirm_transaction_with_spinner_and_config(tx, commitment, config),
            SignedTransactionWrapper::Versioned(tx) => rpc_client
                .send_and_confirm_transaction_with_spinner_and_config(tx, commitment, config),
        };

        result.map_err(|e| anyhow!("Transaction send failed: {}", e))
    }

    fn send_skip_preflight(&self, rpc_client: &RpcClient) -> Result<Signature> {
        let config = RpcSendTransactionConfig {
            skip_preflight: true,
            preflight_commitment: Some(CommitmentLevel::Processed),
            max_retries: Some(3),
            ..Default::default()
        };

        let signature = match self {
            SignedTransactionWrapper::Legacy(tx) => {
                rpc_client.send_transaction_with_config(tx, config)
            }
            SignedTransactionWrapper::Versioned(tx) => {
                rpc_client.send_transaction_with_config(tx, config)
            }
        }
        .map_err(|e| anyhow!("Transaction send (skip preflight) failed: {}", e))?;

        rpc_client
            .confirm_transaction_with_spinner(
                &signature,
                &self.recent_blockhash(),
                CommitmentConfig::confirmed(),
            )
            .map_err(|e| anyhow!("Transaction confirmation failed: {}", e))?;

        Ok(signature)
    }
}

fn decode_and_sign_transaction(
    transaction_base64: &str,
    signer: &Keypair,
    recent_blockhash: Hash,
) -> Result<SignedTransactionWrapper> {
    let transaction_bytes = general_purpose::STANDARD
        .decode(transaction_base64)
        .map_err(|e| anyhow!("Base64 decode error: {}", e))?;

    if let Ok(mut versioned) = bincode::deserialize::<VersionedTransaction>(&transaction_bytes) {
        match &mut versioned.message {
            VersionedMessage::Legacy(message) => message.recent_blockhash = recent_blockhash,
            VersionedMessage::V0(message) => message.recent_blockhash = recent_blockhash,
        }

        let message_bytes = versioned.message.serialize();
        let signature = signer.sign_message(&message_bytes);
        if versioned.signatures.is_empty() {
            versioned.signatures.push(signature);
        } else {
            versioned.signatures[0] = signature;
        }

        return Ok(SignedTransactionWrapper::Versioned(versioned));
    }

    let mut legacy: Transaction = bincode::deserialize(&transaction_bytes)
        .map_err(|e| anyhow!("Transaction deserialize error: {}", e))?;
    legacy.message.recent_blockhash = recent_blockhash;
    legacy.sign(&[signer], recent_blockhash);

    Ok(SignedTransactionWrapper::Legacy(legacy))
}

fn sign_and_broadcast_base64_transaction(
    transaction_base64: &str,
    rpc_client: &RpcClient,
    signer: &Keypair,
) -> Result<String> {
    if transaction_base64.trim().is_empty() {
        return Err(anyhow!("Transaction payload is empty"));
    }

    let recent_blockhash = rpc_client
        .get_latest_blockhash()
        .map_err(|e| anyhow!("Could not retrieve recent blockhash: {}", e))?;

    let signed_transaction =
        decode_and_sign_transaction(transaction_base64, signer, recent_blockhash)?;

    match signed_transaction.send_with_preflight(rpc_client) {
        Ok(signature) => Ok(signature.to_string()),
        Err(preflight_err) => {
            let preflight_msg = preflight_err.to_string();
            tracing::warn!(
                "Transaction preflight failed, skip_preflight ile yeniden denenecek: {}",
                preflight_msg
            );

            let skip_sig =
                signed_transaction
                    .send_skip_preflight(rpc_client)
                    .map_err(|skip_err| {
                        anyhow!(
                            "Transaction skip_preflight failed: {} (first error: {})",
                            skip_err,
                            preflight_msg
                        )
                    })?;

            Ok(skip_sig.to_string())
        }
    }
}

/// Sign and broadcast Raydium transaction to Solana mainnet
fn sign_and_broadcast_raydium_transaction(
    transaction_base64: &str,
    rpc_client: &RpcClient,
    signer: &Keypair,
) -> Result<String, anyhow::Error> {
    sign_and_broadcast_base64_transaction(transaction_base64, rpc_client, signer)
}

#[cfg(test)]
mod tests {
    use super::*;
    use solana_sdk::{
        message::Message, signature::Keypair, signature::Signature, system_instruction,
        transaction::Transaction,
    };
    use std::{
        io::ErrorKind,
        process::{Command, Stdio},
        str::FromStr,
        time::Duration,
    };
    use tempfile::tempdir;
    use tokio::time::sleep;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn sign_and_broadcast_base64_transaction_local_validator() {
        let ledger_dir = tempdir().expect("ledger tempdir");

        let mut command = Command::new("solana-test-validator");
        command
            .arg("--reset")
            .arg("--quiet")
            .arg("--rpc-port")
            .arg("8899")
            .arg("--ledger")
            .arg(ledger_dir.path())
            .env("COPYFILE_DISABLE", "1")
            .stdout(Stdio::null())
            .stderr(Stdio::piped());

        let mut validator = match command.spawn() {
            Ok(child) => child,
            Err(err) if err.kind() == ErrorKind::NotFound => {
                eprintln!("solana-test-validator not available; skipping test");
                return;
            }
            Err(err) => panic!("Failed to start test validator: {err}"),
        };

        let mut stderr_pipe = validator.stderr.take();

        let rpc_client = RpcClient::new("http://127.0.0.1:8899".to_string());

        // Wait for validator to become ready
        let mut ready = false;
        sleep(Duration::from_millis(500)).await;
        for _ in 0..120 {
            if let Ok(Some(status)) = validator.try_wait() {
                let mut err_output = String::new();
                if let Some(ref mut pipe) = stderr_pipe {
                    use std::io::Read;
                    let _ = pipe.read_to_string(&mut err_output);
                }
                panic!(
                    "test validator exited early with status: {:?}, stderr: {}",
                    status, err_output
                );
            }
            if rpc_client.get_latest_blockhash().is_ok() {
                ready = true;
                break;
            }
            sleep(Duration::from_millis(500)).await;
        }
        assert!(ready, "validator not ready in time");

        let payer = Keypair::new();
        let airdrop_sig = rpc_client
            .request_airdrop(&payer.pubkey(), 1_000_000_000)
            .expect("airdrop failed");

        // Wait for airdrop to finalize
        let mut funded = false;
        for _ in 0..60 {
            if rpc_client.get_balance(&payer.pubkey()).unwrap_or_default() >= 1_000_000_000 {
                funded = true;
                break;
            }
            sleep(Duration::from_millis(500)).await;
        }
        assert!(funded, "airdrop did not finalize: {}", airdrop_sig);

        let transfer_ix = system_instruction::transfer(&payer.pubkey(), &payer.pubkey(), 1_000);
        let message = Message::new(&[transfer_ix], Some(&payer.pubkey()));
        let transaction = Transaction::new_unsigned(message);
        let serialized = bincode::serialize(&transaction).expect("serialize tx");
        let tx_base64 = general_purpose::STANDARD.encode(serialized);

        let signature_str = sign_and_broadcast_base64_transaction(&tx_base64, &rpc_client, &payer)
            .expect("broadcast transaction");

        let signature = Signature::from_str(&signature_str).expect("parse signature");

        let mut confirmed = false;
        for _ in 0..60 {
            if let Ok(response) = rpc_client.get_signature_statuses(&[signature]) {
                if let Some(Some(status)) = response.value.into_iter().next() {
                    assert!(status.err.is_none(), "transaction failed: {:?}", status.err);
                    confirmed = true;
                    break;
                }
            }
            sleep(Duration::from_millis(500)).await;
        }

        let _ = validator.kill();
        let _ = validator.wait();

        assert!(confirmed, "transaction was not confirmed");
    }
}
