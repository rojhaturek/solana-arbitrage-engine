#![forbid(unsafe_code)]

use anyhow::Result;
use solana_sdk::{instruction::Instruction, pubkey::Pubkey};
use spl_associated_token_account::get_associated_token_address;
use spl_token::instruction as token_instruction;
use std::str::FromStr;

/// ATA (Associated Token Account) management utilities.
/// Following the Solana Pay standard, SOL itself does not require an ATA.
#[derive(Debug, Clone)]
pub struct AtaManager {
    /// SOL mint adresi
    sol_mint: Pubkey,
}

impl AtaManager {
    pub fn new() -> Self {
        Self {
            sol_mint: Pubkey::from_str("So11111111111111111111111111111111111111112").unwrap(),
        }
    }

    /// Check whether an ATA is required for the given mint.
    pub fn is_ata_required(&self, mint: &Pubkey) -> bool {
        // SOL does not require an ATA (Solana Pay standard).
        mint != &self.sol_mint
    }

    /// Compute the ATA address for the given wallet and mint.
    pub fn get_ata_address(&self, wallet: &Pubkey, mint: &Pubkey) -> Result<Pubkey> {
        if !self.is_ata_required(mint) {
            return Err(anyhow::anyhow!("No ATA required for SOL"));
        }

        Ok(get_associated_token_address(wallet, mint))
    }

    /// Build an instruction that creates the ATA.
    pub fn create_ata_instruction(&self, wallet: &Pubkey, mint: &Pubkey) -> Result<Instruction> {
        if !self.is_ata_required(mint) {
            return Err(anyhow::anyhow!("Cannot create ATA for SOL"));
        }

        let _ata_address = self.get_ata_address(wallet, mint)?;

        Ok(
            spl_associated_token_account::instruction::create_associated_token_account(
                wallet,           // payer
                wallet,           // owner
                mint,             // mint
                &spl_token::id(), // token program
            ),
        )
    }

    /// Build a token transfer instruction (SOL or SPL).
    pub fn create_transfer_instruction(
        &self,
        from: &Pubkey,
        to: &Pubkey,
        mint: &Pubkey,
        amount: u64,
    ) -> Result<Instruction> {
        if !self.is_ata_required(mint) {
            // Use the system program for native SOL transfers.
            return Ok(solana_sdk::system_instruction::transfer(from, to, amount));
        }

        // Use the SPL token program for SPL transfers.
        let from_ata = self.get_ata_address(from, mint)?;
        let to_ata = self.get_ata_address(to, mint)?;

        Ok(token_instruction::transfer(
            &spl_token::id(),
            &from_ata,
            &to_ata,
            from,
            &[],
            amount,
        )?)
    }

    /// Build an instruction that checks a token balance.
    pub fn create_balance_check_instruction(
        &self,
        wallet: &Pubkey,
        mint: &Pubkey,
    ) -> Result<Instruction> {
        if !self.is_ata_required(mint) {
            // For SOL balances use a dummy system transfer.
            return Ok(solana_sdk::system_instruction::transfer(
                wallet, wallet, // dummy transfer
                0,
            ));
        }

        // For SPL balances use the token program.
        let ata_address = self.get_ata_address(wallet, mint)?;

        Ok(solana_sdk::instruction::Instruction {
            program_id: spl_token::id(),
            accounts: vec![
                solana_sdk::instruction::AccountMeta::new_readonly(ata_address, false),
                solana_sdk::instruction::AccountMeta::new_readonly(spl_token::id(), false),
            ],
            data: vec![],
        })
    }

    /// Check whether the token account already exists.
    pub async fn check_token_account_exists(
        &self,
        rpc_client: &solana_client::rpc_client::RpcClient,
        wallet: &Pubkey,
        mint: &Pubkey,
    ) -> Result<bool> {
        if !self.is_ata_required(mint) {
            // For SOL look up the wallet account itself.
            match rpc_client.get_account(wallet) {
                Ok(_) => Ok(true),
                Err(_) => Ok(false),
            }
        } else {
            // For SPL tokens look up the derived ATA.
            let ata_address = self.get_ata_address(wallet, mint)?;
            match rpc_client.get_account(&ata_address) {
                Ok(_) => Ok(true),
                Err(_) => Ok(false),
            }
        }
    }

    /// Ensure all required ATAs exist, returning creation instructions.
    pub async fn ensure_required_atas(
        &self,
        rpc_client: &solana_client::rpc_client::RpcClient,
        wallet: &Pubkey,
        mints: &[Pubkey],
    ) -> Result<Vec<Instruction>> {
        let mut instructions = Vec::new();

        for mint in mints {
            if self.is_ata_required(mint) {
                let ata_exists = self
                    .check_token_account_exists(rpc_client, wallet, mint)
                    .await?;

                if !ata_exists {
                    let create_ata_ix = self.create_ata_instruction(wallet, mint)?;
                    instructions.push(create_ata_ix);
                }
            }
        }

        Ok(instructions)
    }
}

impl Default for AtaManager {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use solana_sdk::pubkey::Pubkey;

    #[test]
    fn test_sol_ata_not_required() {
        let ata_manager = AtaManager::new();
        let sol_mint = Pubkey::from_str("So11111111111111111111111111111111111111112").unwrap();
        let usdc_mint = Pubkey::from_str("EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v").unwrap();

        assert!(!ata_manager.is_ata_required(&sol_mint));
        assert!(ata_manager.is_ata_required(&usdc_mint));
    }

    #[test]
    fn test_ata_address_calculation() {
        let ata_manager = AtaManager::new();
        let wallet = Pubkey::new_unique();
        let usdc_mint = Pubkey::from_str("EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v").unwrap();

        let ata_address = ata_manager.get_ata_address(&wallet, &usdc_mint).unwrap();
        assert_ne!(ata_address, Pubkey::default());
    }

    #[test]
    fn test_sol_transfer_instruction() {
        let ata_manager = AtaManager::new();
        let from = Pubkey::new_unique();
        let to = Pubkey::from_str("11111111111111111111111111111111").unwrap();
        let sol_mint = Pubkey::from_str("So11111111111111111111111111111111111111112").unwrap();

        let instruction = ata_manager
            .create_transfer_instruction(&from, &to, &sol_mint, 1000000)
            .unwrap();
        assert_eq!(instruction.program_id, solana_sdk::system_program::id());
    }
}
