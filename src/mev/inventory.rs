#![forbid(unsafe_code)]

use std::collections::{HashMap, HashSet};
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use async_trait::async_trait;
use solana_client::nonblocking::rpc_client::RpcClient;
use solana_sdk::{
    instruction::Instruction, pubkey::Pubkey, signature::Keypair, signer::Signer,
    transaction::Transaction,
};
use spl_associated_token_account::{
    get_associated_token_address, instruction::create_associated_token_account,
};
use tokio::sync::RwLock;
use tracing::{debug, info, warn};

use crate::config::AppConfig;
use crate::mev::engine::RouteCandidate;

const SOL_MINT: &str = "So11111111111111111111111111111111111111112";

#[derive(Debug, Clone, Default)]
pub struct InventorySnapshot {
    pub balances: HashMap<Pubkey, u128>,
}

#[async_trait]
pub trait InventoryView: Send + Sync {
    async fn available_balance(&self, mint: &Pubkey) -> Result<u128>;
    async fn prepare_route(&self, route: &RouteCandidate) -> Result<()>;
    async fn snapshot(&self) -> InventorySnapshot;
    fn owner(&self) -> Pubkey;
}

pub struct InventoryManager {
    rpc: Arc<RpcClient>,
    owner: Pubkey,
    signer: Arc<Keypair>,
    balances: RwLock<HashMap<Pubkey, u128>>,
    sol_mint: Pubkey,
}

impl InventoryManager {
    pub fn new(config: Arc<AppConfig>, signer: Arc<Keypair>) -> Result<Self> {
        let rpc_url = config
            .rpc_http_urls
            .first()
            .cloned()
            .context("rpc_http_urls list is empty")?;
        let timeout = Duration::from_millis(config.rpc_timeout_ms.max(1));
        let rpc = Arc::new(RpcClient::new_with_timeout(rpc_url, timeout));
        let owner = signer.pubkey();
        let sol_mint = Pubkey::from_str(SOL_MINT).expect("static SOL mint parse cannot fail");

        Ok(Self {
            rpc,
            owner,
            signer,
            balances: RwLock::new(HashMap::new()),
            sol_mint,
        })
    }

    pub fn owner(&self) -> Pubkey {
        self.owner
    }

    pub async fn snapshot(&self) -> InventorySnapshot {
        let balances = self.balances.read().await.clone();
        InventorySnapshot { balances }
    }

    pub async fn available_balance(&self, mint: &Pubkey) -> Result<u128> {
        let amount = if mint == &self.sol_mint {
            self.fetch_sol_balance().await?
        } else {
            self.fetch_spl_balance(mint).await?
        };

        {
            let mut map = self.balances.write().await;
            map.insert(*mint, amount);
        }

        Ok(amount)
    }

    pub async fn prepare_route(&self, route: &RouteCandidate) -> Result<()> {
        let mut unique = HashSet::new();
        for mint_str in &route.path {
            let mint = Pubkey::from_str(mint_str)
                .with_context(|| format!("Route mint parse edilemedi: {mint_str}"))?;
            unique.insert(mint);
        }

        let mut instructions = Vec::new();
        for mint in unique {
            let ata = get_associated_token_address(&self.owner, &mint);
            if self.rpc.get_account(&ata).await.is_ok() {
                debug!(mint = %mint, ata = %ata, "ATA zaten mevcut");
                continue;
            }
            debug!(mint = %mint, ata = %ata, "ATA will be prepared");
            instructions.push(create_associated_token_account(
                &self.owner,
                &self.owner,
                &mint,
                &spl_token::id(),
            ));
        }

        if instructions.is_empty() {
            return Ok(());
        }

        self.submit_setup(instructions).await
    }

    async fn fetch_sol_balance(&self) -> Result<u128> {
        let lamports = self.rpc.get_balance(&self.owner).await? as u128;
        let wsol_ata = get_associated_token_address(&self.owner, &self.sol_mint);
        let wrapped = match self.rpc.get_token_account_balance(&wsol_ata).await {
            Ok(amount) => amount.amount.parse::<u128>().unwrap_or_else(|_| {
                warn!(account = %wsol_ata, "WSOL amount parse edilemedi");
                0
            }),
            Err(err) => {
                debug!(account = %wsol_ata, error = %err, "WSOL account could not be read");
                0
            }
        };
        Ok(lamports + wrapped)
    }

    async fn fetch_spl_balance(&self, mint: &Pubkey) -> Result<u128> {
        let ata = get_associated_token_address(&self.owner, mint);
        match self.rpc.get_token_account_balance(&ata).await {
            Ok(amount) => Ok(amount.amount.parse::<u128>().unwrap_or_else(|_| {
                warn!(account = %ata, "Token amount parse edilemedi");
                0
            })),
            Err(err) => {
                debug!(account = %ata, error = %err, "Token account could not be read");
                Ok(0)
            }
        }
    }

    async fn submit_setup(&self, instructions: Vec<Instruction>) -> Result<()> {
        if instructions.is_empty() {
            return Ok(());
        }

        let blockhash = self.rpc.get_latest_blockhash().await?;
        let mut tx = Transaction::new_with_payer(&instructions, Some(&self.owner));
        tx.sign(&[self.signer.as_ref()], blockhash);
        let signature = self
            .rpc
            .send_and_confirm_transaction(&tx)
            .await
            .context("ATA setup transaction could not be sent")?;
        info!(%signature, "Missing ATA accounts created");
        Ok(())
    }
}

#[async_trait]
impl InventoryView for InventoryManager {
    async fn available_balance(&self, mint: &Pubkey) -> Result<u128> {
        InventoryManager::available_balance(self, mint).await
    }

    async fn prepare_route(&self, route: &RouteCandidate) -> Result<()> {
        InventoryManager::prepare_route(self, route).await
    }

    async fn snapshot(&self) -> InventorySnapshot {
        InventoryManager::snapshot(self).await
    }

    fn owner(&self) -> Pubkey {
        InventoryManager::owner(self)
    }
}
