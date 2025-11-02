#![forbid(unsafe_code)]
//! Tests the marginfi flash-loan mechanism
//! Borrows 0.1 SOL and repays within the same transaction

use anyhow::{Context, Result};
use solana_client::rpc_client::RpcClient;
use solana_sdk::{
    commitment_config::CommitmentConfig,
    compute_budget::ComputeBudgetInstruction,
    signature::{Keypair, Signer},
    transaction::Transaction,
};
use spl_associated_token_account::get_associated_token_address;
use std::sync::Arc;
use std::{env, fs};

use solana_mevbot_rust::config::AppConfig;
use solana_mevbot_rust::mev::flash_loan::{FlashAccounts, FlashLoan, MarginfiFlashLoan};

#[tokio::main]
async fn main() -> Result<()> {
    println!("🧪 Marginfi Flash Loan Test");
    println!("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");

    // Load config
    let config = Arc::new(AppConfig::load().context("Could not load config")?);

    if !config.flash_loan.enabled {
        anyhow::bail!("Flash loan not active in config");
    }

    println!("✓ Config loaded");
    println!("  Lender: {}", config.flash_loan.lender);
    println!("  Base Mint: {}", config.flash_loan.base_mint);
    println!("  Max Borrow: {} SOL", config.flash_loan.max_borrow_base);

    // Load keypair
    let keypair_path = &config.keypair_path;
    let keypair_data = fs::read_to_string(keypair_path)
        .with_context(|| format!("Could not read keypair file: {}", keypair_path.display()))?;
    let keypair_bytes: Vec<u8> =
        serde_json::from_str(&keypair_data).context("Keypair JSON parse edilemedi")?;
    let keypair = Keypair::from_bytes(&keypair_bytes).context("Keypair bytes parse edilemedi")?;

    println!("\n✓ Keypair loaded");
    println!("  Pubkey: {}", keypair.pubkey());

    // Create flash loan adapter
    let adapter = MarginfiFlashLoan::try_new(&config)
        .context("Failed to create marginfi flash loan adapter")?;

    println!("\n✓ Flash loan adapter ready");
    println!("  Base mint: {}", adapter.base_mint());

    // RPC client
    let rpc_url = config
        .rpc_http_urls
        .first()
        .cloned()
        .ok_or_else(|| anyhow::anyhow!("RPC URL not found"))?;
    let rpc = RpcClient::new_with_commitment(rpc_url.clone(), CommitmentConfig::confirmed());

    println!("\n✓ RPC connection");
    println!("  URL: {}", rpc_url);

    // Test amount: 0.1 SOL
    let test_amount_sol = 0.1;
    let test_amount_lamports = (test_amount_sol * 1_000_000_000.0) as u64;

    println!("\n📋 Test Parametreleri:");
    println!(
        "Debt amount: {} SOL ({} lampports)",
        test_amount_sol, test_amount_lamports
    );
    println!("Refund: {} LEFT", test_amount_sol);

    // Build flash loan accounts
    let base_mint = adapter.base_mint();
    let borrower_ata = get_associated_token_address(&keypair.pubkey(), &base_mint);
    let extra_accounts = adapter
        .default_remaining_accounts(&base_mint)
        .context("Could not retrieve default remaining accounts")?;

    let flash_accounts = FlashAccounts {
        user_token_account: borrower_ata,
        signer: keypair.pubkey(),
        remaining: extra_accounts.clone(),
    };

    println!("\n✓ Flash loan accounts prepared");
    println!("  ATA: {}", borrower_ata);

    // Build instructions
    let compute_budget_limit = ComputeBudgetInstruction::set_compute_unit_limit(400_000);
    let compute_budget_price = ComputeBudgetInstruction::set_compute_unit_price(50_000);

    // Flash loan transaction structure:
    // 1. Compute budget (2 ix)
    // 2. Start flash loan
    // 3. Borrow (withdraw)
    // 4. Repay (deposit)
    // 5. End flash loan

    let body_ix_count = 4u64; // start, borrow, repay, end
    let total_ix_count = 2 + body_ix_count; // compute budget + body
    let end_index = total_ix_count - 1; // Last instruction index

    let start_ix = adapter.start_flashloan_ix(end_index, keypair.pubkey());
    let borrow_ix = adapter
        .build_borrow_ix(base_mint, test_amount_lamports, &flash_accounts)
        .context("Failed to create Borrow IX")?;
    let repay_ix = adapter
        .build_repay_ix(base_mint, test_amount_lamports, &flash_accounts)
        .context("Failed to create Repay IX")?;
    let end_ix = adapter
        .end_flashloan_ix(keypair.pubkey(), extra_accounts, &base_mint)
        .context("Failed to create End IX")?;

    println!("\n✓ Flash loan instructions created");
    println!("  Total IX: {}", total_ix_count);
    println!("  End index: {}", end_index);
    println!("  Start IX accounts: {}", start_ix.accounts.len());
    println!("  Borrow IX accounts: {}", borrow_ix.accounts.len());
    println!("  Repay IX accounts: {}", repay_ix.accounts.len());
    println!("  End IX accounts: {}", end_ix.accounts.len());

    // Build transaction
    let instructions = vec![
        compute_budget_limit,
        compute_budget_price,
        start_ix,
        borrow_ix,
        repay_ix,
        end_ix,
    ];

    println!(
        "\n✓ Transaction prepared ({} instruction)",
        instructions.len()
    );

    // Dry-run mode check
    let dry_run = env::args().any(|arg| arg == "--dry-run");

    if dry_run {
        println!("\n⚠️ DRY RUN MODE - Transaction will not be sent");
        println!("✓ Flash loan instructions are configured correctly");
        println!("\n💡 For real testing, run it without the --dry-run parameter:");
        println!("   cargo run --release --bin test_flash_loan");
        return Ok(());
    }

    // Get recent blockhash
    let recent_blockhash = rpc
        .get_latest_blockhash()
        .context("Failed to retrieve recent blockhash")?;

    println!("\n✓ Recent blockhash received: {}", recent_blockhash);

    // Create and sign transaction
    let tx = Transaction::new_signed_with_payer(
        &instructions,
        Some(&keypair.pubkey()),
        &[&keypair],
        recent_blockhash,
    );

    println!("\n✓ Transaction signed");
    println!("  Signature: {}", tx.signatures[0]);

    // Simulate first
    println!("\n🔍 Transaction simulation...");
    match rpc.simulate_transaction(&tx) {
        Ok(result) => {
            if let Some(err) = result.value.err {
                println!("❌ Simulation failed: {:?}", err);
                anyhow::bail!("Simulation error: {:?}", err);
            }

            println!("✓ Simulation successful!");
            if let Some(logs) = result.value.logs {
                println!("\n📝 Program Logs:");
                for (i, log) in logs.iter().take(10).enumerate() {
                    println!("  [{}] {}", i, log);
                }
                if logs.len() > 10 {
                    println!("  ... ({} daha fazla log)", logs.len() - 10);
                }
            }
            if let Some(units) = result.value.units_consumed {
                println!("\n⚡ Compute Units: {}", units);
            }
        }
        Err(err) => {
            println!("⚠️ Simulation request failed: {}", err);
            println!("Devam ediliyor...");
        }
    }

    // Confirm sending
    println!("\n⚠️ REAL TRANSACTION WILL BE SENT!");
    println!("• 0.1 SOL will be borrowed");
    println!("• Will be refunded within the same TX");
    println!("• If it fails, all TX is reversed (no risk)");
    println!("\n❓ ENTER to continue, Ctrl+C to cancel...");

    let mut input = String::new();
    std::io::stdin().read_line(&mut input)?;

    // Send transaction
    println!("\n📤 Transaction is being sent...");
    match rpc.send_and_confirm_transaction(&tx) {
        Ok(signature) => {
            println!("\n🎉 SUCCESSFUL!");
            println!("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");
            println!("✓ Flash loan test completed successfully!");
            println!("✓ Signature: {}", signature);
            println!("✓ Explorer: https://solscan.io/tx/{}", signature);
            println!("\n✨ Flash loan mechanism is working!");
            println!("✨ Arbitrage can be started with a limit of 100 SOL!");
        }
        Err(err) => {
            println!("\n❌ HATA!");
            println!("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");
            println!("Transaction failed: {}", err);
            println!("\nPossible reasons:");
            println!("• Marginfi account is not configured correctly");
            println!("• Bank account is incorrect");
            println!("  • Liquidity vault authorization sorunu");
            println!("• Instruction sequence is incorrect");
            anyhow::bail!("Flash loan test failed: {}", err);
        }
    }

    Ok(())
}
