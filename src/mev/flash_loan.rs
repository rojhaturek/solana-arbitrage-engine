#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::str::FromStr;
use std::sync::Arc;

use anchor_lang_v0_29::{InstructionData, ToAccountMetas};
use anyhow::{anyhow, Context, Result};
use marginfiv2cpi::{accounts as marginfi_accounts, instruction as marginfi_ix};
use solana_sdk::{
    instruction::{AccountMeta, Instruction},
    pubkey::Pubkey,
    sysvar,
};

use crate::config::{
    AppConfig, FlashLoanConfig, FlashLoanLender, MarginfiFlashLoanAccounts,
    MarginfiFlashLoanTokenAccounts,
};

const MARGINFI_LIQUIDITY_VAULT_SEED: &[u8] = b"liquidity_vault";
const MARGINFI_LIQUIDITY_VAULT_AUTH_SEED: &[u8] = b"liquidity_vault_auth";

#[derive(Debug, Clone)]
pub struct FlashAccounts {
    pub user_token_account: Pubkey,
    pub signer: Pubkey,
    pub remaining: Vec<AccountMeta>,
}

pub trait FlashLoan: Send + Sync {
    fn config(&self) -> &FlashLoanConfig;
    fn base_mint(&self) -> Pubkey;
    fn supports_mint(&self, mint: &Pubkey) -> bool;
    fn borrow_limit_tokens(&self, mint: &Pubkey) -> Option<f64>;
    fn default_remaining_accounts(&self, mint: &Pubkey) -> Result<Vec<AccountMeta>>;
    fn start_flashloan_ix(&self, end_index: u64, signer: Pubkey) -> Instruction;
    fn build_borrow_ix(
        &self,
        mint: Pubkey,
        amount: u64,
        accounts: &FlashAccounts,
    ) -> Result<Instruction>;
    fn build_repay_ix(
        &self,
        mint: Pubkey,
        amount: u64,
        accounts: &FlashAccounts,
    ) -> Result<Instruction>;
    fn end_flashloan_ix(
        &self,
        signer: Pubkey,
        remaining: Vec<AccountMeta>,
        mint: &Pubkey,
    ) -> Result<Instruction>;
    fn priority_fee_levels(&self) -> &[u64];
    fn compute_unit_limit(&self) -> u32;
    fn max_price_impact_bps(&self) -> u32;
}

#[derive(Debug, Clone)]
struct MarginfiResolvedAccounts {
    bank: Pubkey,
    liquidity_vault: Pubkey,
    liquidity_vault_authority: Pubkey,
    oracle_price_account: Option<Pubkey>,
    observation_accounts: Vec<Pubkey>,
}

#[derive(Debug, Clone)]
pub struct MarginfiFlashLoan {
    cfg: Arc<FlashLoanConfig>,
    program_id: Pubkey,
    group: Pubkey,
    marginfi_account: Pubkey,
    token_program: Pubkey,
    tokens: HashMap<Pubkey, Arc<MarginfiResolvedAccounts>>,
    base_mint: Pubkey,
}

impl MarginfiFlashLoan {
    pub fn try_new(app_cfg: &Arc<AppConfig>) -> Result<Self> {
        let flash_cfg = Arc::new(app_cfg.flash_loan.clone());

        if !flash_cfg.enabled {
            return Err(anyhow!("Flash loan module is not active via config"));
        }
        if flash_cfg.lender != FlashLoanLender::Marginfi {
            return Err(anyhow!(
                "Unsupported flash loan provider: {:?}",
                flash_cfg.lender
            ));
        }

        let accounts_cfg: &MarginfiFlashLoanAccounts = flash_cfg
            .marginfi
            .as_ref()
            .ok_or_else(|| anyhow!("marginfi accounts not found in config"))?;

        let program_id = parse_pubkey("program_id", &accounts_cfg.program_id)?;
        let group = parse_pubkey("marginfi_group", &accounts_cfg.marginfi_group)?;
        let marginfi_account = parse_pubkey("marginfi_account", &accounts_cfg.marginfi_account)?;
        let token_program = match accounts_cfg.token_program.as_ref() {
            Some(value) => parse_pubkey("token_program", value)?,
            None => spl_token::id(),
        };

        let base_mint = Pubkey::from_str(&flash_cfg.base_mint)
            .context("flash_loan.base_mint parse edilemedi")?;

        let global_observation_accounts = accounts_cfg
            .observation_accounts
            .iter()
            .map(|value| parse_pubkey("observation_accounts", value))
            .collect::<Result<Vec<_>>>()?;

        let tokens_cfg = if accounts_cfg.tokens.is_empty() {
            let bank = accounts_cfg
                .bank
                .as_ref()
                .ok_or_else(|| anyhow!("marginfi.bank or marginfi.tokens field required"))?;
            vec![MarginfiFlashLoanTokenAccounts {
                mint: flash_cfg.base_mint.clone(),
                bank: bank.clone(),
                liquidity_vault: accounts_cfg.liquidity_vault.clone(),
                liquidity_vault_authority: accounts_cfg.liquidity_vault_authority.clone(),
                oracle_price_account: accounts_cfg.oracle_price_account.clone(),
                observation_accounts: accounts_cfg.observation_accounts.clone(),
            }]
        } else {
            accounts_cfg.tokens.clone()
        };

        let mut tokens: HashMap<Pubkey, Arc<MarginfiResolvedAccounts>> = HashMap::new();
        for token_cfg in tokens_cfg {
            let mint = parse_pubkey("tokens.mint", &token_cfg.mint)?;
            let bank = parse_pubkey("tokens.bank", &token_cfg.bank)?;

            let liquidity_vault = match token_cfg.liquidity_vault.as_ref() {
                Some(value) => parse_pubkey("tokens.liquidity_vault", value)?,
                None => {
                    let (addr, _) = Pubkey::find_program_address(
                        &[MARGINFI_LIQUIDITY_VAULT_SEED, bank.as_ref()],
                        &program_id,
                    );
                    addr
                }
            };
            let liquidity_vault_authority = match token_cfg.liquidity_vault_authority.as_ref() {
                Some(value) => parse_pubkey("tokens.liquidity_vault_authority", value)?,
                None => {
                    let (addr, _) = Pubkey::find_program_address(
                        &[MARGINFI_LIQUIDITY_VAULT_AUTH_SEED, bank.as_ref()],
                        &program_id,
                    );
                    addr
                }
            };
            let oracle_price_account = match token_cfg.oracle_price_account.as_ref() {
                Some(value) => Some(parse_pubkey("tokens.oracle_price_account", value)?),
                None => accounts_cfg
                    .oracle_price_account
                    .as_ref()
                    .map(|value| parse_pubkey("oracle_price_account", value))
                    .transpose()?,
            };
            let observation_accounts = if token_cfg.observation_accounts.is_empty() {
                global_observation_accounts.clone()
            } else {
                token_cfg
                    .observation_accounts
                    .iter()
                    .map(|value| parse_pubkey("tokens.observation_accounts", value))
                    .collect::<Result<Vec<_>>>()?
            };

            let resolved = MarginfiResolvedAccounts {
                bank,
                liquidity_vault,
                liquidity_vault_authority,
                oracle_price_account,
                observation_accounts,
            };
            tokens.insert(mint, Arc::new(resolved));
        }

        if !tokens.contains_key(&base_mint) {
            return Err(anyhow!(
                "Marginfi flash loan configuration does not contain bank definition for base_mint ({})",
                flash_cfg.base_mint
            ));
        }

        Ok(Self {
            cfg: flash_cfg,
            program_id,
            group,
            marginfi_account,
            token_program,
            tokens,
            base_mint,
        })
    }

    fn resolve_token(&self, mint: &Pubkey) -> Option<Arc<MarginfiResolvedAccounts>> {
        self.tokens.get(mint).cloned()
    }

    fn observation_metas(resolved: &MarginfiResolvedAccounts) -> Vec<AccountMeta> {
        resolved
            .observation_accounts
            .iter()
            .map(|account| AccountMeta::new_readonly(*account, false))
            .collect()
    }

    pub fn whitelist_contains(&self, mint: &str) -> bool {
        if self.cfg.whitelist_mints.is_empty() {
            return true;
        }
        self.cfg
            .whitelist_mints
            .iter()
            .any(|allowed| allowed.eq_ignore_ascii_case(mint))
    }
}

impl FlashLoan for MarginfiFlashLoan {
    fn config(&self) -> &FlashLoanConfig {
        &self.cfg
    }

    fn base_mint(&self) -> Pubkey {
        self.base_mint
    }

    fn supports_mint(&self, mint: &Pubkey) -> bool {
        self.tokens.contains_key(mint)
    }

    fn borrow_limit_tokens(&self, mint: &Pubkey) -> Option<f64> {
        let mint_str = mint.to_string();
        self.cfg.borrow_amount_for(&mint_str)
    }

    fn default_remaining_accounts(&self, mint: &Pubkey) -> Result<Vec<AccountMeta>> {
        let resolved = self
            .resolve_token(mint)
            .ok_or_else(|| anyhow!("Flash loan mint desteklenmiyor: {}", mint))?;
        Ok(vec![AccountMeta::new_readonly(resolved.bank, false)])
    }

    fn start_flashloan_ix(&self, end_index: u64, signer: Pubkey) -> Instruction {
        let accounts = marginfi_accounts::LendingAccountStartFlashloan {
            marginfi_account: self.marginfi_account,
            signer,
            ixs_sysvar: sysvar::instructions::id(),
        };
        Instruction {
            program_id: self.program_id,
            accounts: accounts.to_account_metas(Some(true)),
            data: marginfi_ix::LendingAccountStartFlashloan {
                _end_index: end_index,
            }
            .data(),
        }
    }

    fn build_borrow_ix(
        &self,
        mint: Pubkey,
        amount: u64,
        accounts: &FlashAccounts,
    ) -> Result<Instruction> {
        let resolved = self
            .resolve_token(&mint)
            .ok_or_else(|| anyhow!("Flash loan mint desteklenmiyor: {}", mint))?;

        let mut metas = marginfi_accounts::LendingAccountWithdraw {
            marginfi_group: self.group,
            marginfi_account: self.marginfi_account,
            signer: accounts.signer,
            bank: resolved.bank,
            destination_token_account: accounts.user_token_account,
            bank_liquidity_vault_authority: resolved.liquidity_vault_authority,
            bank_liquidity_vault: resolved.liquidity_vault,
            token_program: self.token_program,
        }
        .to_account_metas(Some(true));

        metas.extend(Self::observation_metas(&resolved));
        metas.extend_from_slice(&accounts.remaining);

        Ok(Instruction {
            program_id: self.program_id,
            accounts: metas,
            data: marginfi_ix::LendingAccountWithdraw {
                _amount: amount,
                _withdraw_all: Some(false),
            }
            .data(),
        })
    }

    fn build_repay_ix(
        &self,
        mint: Pubkey,
        amount: u64,
        accounts: &FlashAccounts,
    ) -> Result<Instruction> {
        let resolved = self
            .resolve_token(&mint)
            .ok_or_else(|| anyhow!("Flash loan mint desteklenmiyor: {}", mint))?;

        let mut metas = marginfi_accounts::LendingAccountDeposit {
            marginfi_group: self.group,
            marginfi_account: self.marginfi_account,
            signer: accounts.signer,
            bank: resolved.bank,
            signer_token_account: accounts.user_token_account,
            bank_liquidity_vault: resolved.liquidity_vault,
            token_program: self.token_program,
        }
        .to_account_metas(Some(true));

        metas.extend(Self::observation_metas(&resolved));
        metas.extend_from_slice(&accounts.remaining);

        Ok(Instruction {
            program_id: self.program_id,
            accounts: metas,
            data: marginfi_ix::LendingAccountDeposit { _amount: amount }.data(),
        })
    }

    fn end_flashloan_ix(
        &self,
        signer: Pubkey,
        mut remaining: Vec<AccountMeta>,
        mint: &Pubkey,
    ) -> Result<Instruction> {
        let resolved = self
            .resolve_token(mint)
            .ok_or_else(|| anyhow!("Flash loan mint desteklenmiyor: {}", mint))?;

        let mut accounts = marginfi_accounts::LendingAccountEndFlashloan {
            marginfi_account: self.marginfi_account,
            signer,
        }
        .to_account_metas(Some(true));

        if let Some(price_account) = resolved.oracle_price_account {
            accounts.push(AccountMeta::new_readonly(price_account, false));
        }
        accounts.extend(Self::observation_metas(&resolved));
        accounts.append(&mut remaining);

        Ok(Instruction {
            program_id: self.program_id,
            accounts,
            data: marginfi_ix::LendingAccountEndFlashloan {}.data(),
        })
    }

    fn priority_fee_levels(&self) -> &[u64] {
        &self.cfg.priority_fee_micro_lamports
    }

    fn compute_unit_limit(&self) -> u32 {
        self.cfg.compute_units
    }

    fn max_price_impact_bps(&self) -> u32 {
        self.cfg.max_price_impact_bps
    }
}

fn parse_pubkey(label: &str, value: &str) -> Result<Pubkey> {
    Pubkey::from_str(value).with_context(|| {
        format!(
            "flash loan konfig {} pubkey parse edilemedi: {}",
            label, value
        )
    })
}
