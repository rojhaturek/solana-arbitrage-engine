#![forbid(unsafe_code)]

use std::env;
use std::fs;
use std::path::PathBuf;
use std::str::FromStr;

use anchor_lang_v0_29::{InstructionData, ToAccountMetas};
use anyhow::{anyhow, Context, Result};
use marginfiv2cpi::{
    accounts as marginfi_accounts, instruction as marginfi_ix, ID as MARGINFI_PROGRAM_ID,
};
use solana_client::rpc_client::RpcClient;
use solana_sdk::commitment_config::CommitmentConfig;
use solana_sdk::instruction::Instruction;
use solana_sdk::signature::{read_keypair_file, Keypair, Signer};
use solana_sdk::transaction::Transaction;
use solana_sdk::{pubkey::Pubkey, system_program};

const ACCOUNT_SIZE: usize = 2_312; // discriminator (8) + MarginfiAccount struct (2_304)
const DEFAULT_RPC_URL: &str = "https://api.mainnet-beta.solana.com";
const DEFAULT_GROUP: &str = "4qp6Fx6tnZkY5Wropq9wUYgtFxXKwE6viZxFHg3rdAG8";

fn main() -> Result<()> {
    let mut keypair_path = PathBuf::from("./keypair.json");
    let mut output_path = PathBuf::from("./data/marginfi_account.json");
    let mut rpc_url = DEFAULT_RPC_URL.to_string();
    let mut group_pubkey = Pubkey::from_str(DEFAULT_GROUP)?;

    let mut args = env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--keypair" => {
                let value = args
                    .next()
                    .ok_or_else(|| anyhow!("Missing value for '--keypair' flag"))?;
                keypair_path = PathBuf::from(value);
            }
            "--out" => {
                let value = args
                    .next()
                    .ok_or_else(|| anyhow!("Missing value for '--out' flag"))?;
                output_path = PathBuf::from(value);
            }
            "--rpc" => {
                let value = args
                    .next()
                    .ok_or_else(|| anyhow!("Missing value for flag '--rpc'"))?;
                rpc_url = value;
            }
            "--group" => {
                let value = args
                    .next()
                    .ok_or_else(|| anyhow!("Missing value for flag '--group'"))?;
                group_pubkey = Pubkey::from_str(&value)
                    .with_context(|| format!("Failed to parse marginfi group pubkey: {value}"))?;
            }
            "--help" | "-h" => {
                println!(
                    "Usage: cargo run --bin create_marginfi_account [options]\n\
                     \n\
                     Options:\n\
                     \t--keypair <PATH>   : Transaction signer keypair (default ./keypair.json)\n\
                     \t--out <PATH>       : Output file for the new marginfi account (default ./data/marginfi_account.json)\n\
                     \t--rpc <URL>        : RPC endpoint (default https://api.mainnet-beta.solana.com)\n\
                     \t--group <PUBKEY>   : marginfi group address (defaults to the production group)\n"
                );
                return Ok(());
            }
            other => {
                return Err(anyhow!("Unknown argument: {other}"));
            }
        }
    }

    if output_path.exists() {
        return Err(anyhow!(
            "The output file {} already exists;please specify a different '--out' value",
            output_path.display()
        ));
    }

    let payer = read_keypair_file(&keypair_path).map_err(|err| {
        anyhow!(
            "Could not read keypair file ({}): {err}",
            keypair_path.display()
        )
    })?;

    let client = RpcClient::new_with_commitment(rpc_url.clone(), CommitmentConfig::confirmed());

    let rent_lamports = client
        .get_minimum_balance_for_rent_exemption(ACCOUNT_SIZE)
        .with_context(|| {
            format!("Rent exemption lampport value could not be obtained (size={ACCOUNT_SIZE})")
        })?;

    let marginfi_account = Keypair::new();

    let init_accounts = marginfi_accounts::MarginfiAccountInitialize {
        marginfi_group: group_pubkey,
        marginfi_account: marginfi_account.pubkey(),
        authority: payer.pubkey(),
        fee_payer: payer.pubkey(),
        system_program: system_program::id(),
    };

    let init_ix = Instruction {
        program_id: MARGINFI_PROGRAM_ID,
        accounts: init_accounts.to_account_metas(Some(true)),
        data: marginfi_ix::MarginfiAccountInitialize {}.data(),
    };

    let latest_blockhash = client
        .get_latest_blockhash()
        .context("Failed to get blockhash")?;

    let tx = Transaction::new_signed_with_payer(
        &[init_ix],
        Some(&payer.pubkey()),
        &[&payer, &marginfi_account],
        latest_blockhash,
    );

    let signature = match client.send_and_confirm_transaction(&tx) {
        Ok(sig) => sig,
        Err(err) => {
            if let Ok(sim) = client.simulate_transaction(&tx) {
                if let Some(logs) = sim.value.logs {
                    eprintln!("Simulation logs:");
                    for line in logs {
                        eprintln!("  {line}");
                    }
                }
            }
            return Err(err).context("marginfi account initialization failed");
        }
    };

    fs::create_dir_all(
        output_path
            .parent()
            .ok_or_else(|| anyhow!("Could not determine output directory"))?,
    )
    .context("Could not create output directory")?;

    let serialized =
        serde_json::to_string(&Vec::from(marginfi_account.to_bytes())).expect("keypair serialize");
    fs::write(&output_path, serialized).with_context(|| {
        format!(
            "Failed to write margin account keypair file: {}",
            output_path.display()
        )
    })?;

    println!("Marginfi account created:");
    println!("  RPC Endpoint  : {rpc_url}");
    println!("  Group         : {group_pubkey}");
    println!("  Authority     : {}", payer.pubkey());
    println!("  Account Pubkey: {}", marginfi_account.pubkey());
    println!("  Signature     : {signature}");
    println!("Keypair File: {}", output_path.display());
    println!("  Rent (lamports): {rent_lamports}");
    Ok(())
}
