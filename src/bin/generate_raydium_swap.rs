#![forbid(unsafe_code)]

use anyhow::{anyhow, Context, Result};
use base64::engine::general_purpose;
use base64::Engine as _;
use solana_mevbot_rust::config::AppConfig;
use solana_mevbot_rust::dex::raydium_clean::RaydiumConnector;
use solana_mevbot_rust::dex::traits::{DexConnector, QuoteRequest, SwapRequest};
use solana_mevbot_rust::metrics::Metrics;
use solana_sdk::hash::Hash;
use solana_sdk::signature::read_keypair_file;
use solana_sdk::signature::Signer;
use solana_sdk::transaction::Transaction;
use std::str::FromStr;
use std::sync::Arc;

#[tokio::main]
async fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let amount_in: u128 = args
        .next()
        .ok_or_else(|| anyhow!("usage: generate_raydium_swap <amount_in> <input_mint> <output_mint> <blockhash> [priority_lamports] [slippage_bps]"))?
        .parse()
        .context("amount_in parse")?;
    let input_mint = args.next().ok_or_else(|| anyhow!("missing input_mint"))?;
    let output_mint = args.next().ok_or_else(|| anyhow!("missing output_mint"))?;
    let blockhash_str = args.next().ok_or_else(|| anyhow!("missing blockhash"))?;
    let blockhash = Hash::from_str(&blockhash_str).context("invalid blockhash")?;
    let priority_lamports: Option<u64> =
        args.next()
            .and_then(|s| if s.is_empty() { None } else { s.parse().ok() });
    let slippage_bps: u32 = args.next().and_then(|s| s.parse().ok()).unwrap_or(50);

    let config = Arc::new(AppConfig::load()?);
    let metrics = Arc::new(Metrics::new()?);
    let connector = RaydiumConnector::new(&config, metrics.clone())?;

    let quote_req = QuoteRequest {
        input_mint: input_mint.clone(),
        output_mint: output_mint.clone(),
        amount_in_base_units: amount_in,
        max_slippage_bps: slippage_bps,
        max_accounts: None,
        only_direct_routes: None,
    };
    let quote_resp = connector.quote(quote_req).await?;

    let payer = read_keypair_file(&config.keypair_path)
        .map_err(|err| anyhow!("failed to read keypair: {err}"))?;

    let swap_req = SwapRequest {
        quote_response: quote_resp,
        user_public_key: payer.pubkey().to_string(),
        compute_unit_price: None,
        prioritization_fee_lamports: priority_lamports,
        slippage_bps: Some(slippage_bps),
    };

    let plan = connector.swap_plan(swap_req).await?;

    let mut transaction = Transaction::new_unsigned(solana_sdk::message::Message::new(
        &plan.instructions,
        Some(&plan.payer),
    ));
    transaction.message.recent_blockhash = blockhash;

    let bytes = bincode::serialize(&transaction).context("serialize transaction")?;
    let base64 = general_purpose::STANDARD.encode(bytes);
    println!("{base64}");

    Ok(())
}
