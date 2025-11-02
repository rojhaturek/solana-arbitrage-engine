#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use moka::sync::Cache;
use serde::{Deserialize, Serialize};
use solana_sdk::program_pack::Pack;
use spl_token::state::Mint;

use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine as _;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TokenMetadata {
    pub mint: String,
    pub symbol: String,
    pub name: String,
    pub decimals: u8,
    pub logo_uri: Option<String>,
}

#[derive(Debug, Clone)]
pub struct TokenAmount {
    pub amount: u128,
    pub decimals: u8,
}

impl TokenAmount {
    pub fn new(amount: u128, decimals: u8) -> Self {
        Self { amount, decimals }
    }

    /// Normalize amount by token decimals
    pub fn normalize(&self) -> f64 {
        self.amount as f64 / 10_f64.powi(self.decimals as i32)
    }

    /// Convert normalized amount back to token units
    pub fn from_normalized(normalized: f64, decimals: u8) -> Self {
        let amount = (normalized * 10_f64.powi(decimals as i32)) as u128;
        Self { amount, decimals }
    }

    /// Multiply by USD price (normalized amount * price)
    pub fn to_usd(&self, price_usd: f64) -> f64 {
        self.normalize() * price_usd
    }
}

pub struct TokenMetadataCache {
    cache: Cache<String, TokenMetadata>,
    rpc_client: Arc<dyn crate::utils::rpc::RpcClient>,
}

impl TokenMetadataCache {
    pub fn new(rpc_client: Arc<dyn crate::utils::rpc::RpcClient>) -> Self {
        let cache = Cache::builder()
            .time_to_live(Duration::from_secs(3600)) // 1 saat
            .max_capacity(10_000)
            .build();

        Self { cache, rpc_client }
    }

    /// Fetch token metadata from cache or RPC
    pub async fn get_metadata(&self, mint: &str) -> Result<TokenMetadata> {
        if let Some(metadata) = self.cache.get(mint) {
            return Ok(metadata);
        }

        // RPC'den token account bilgisini al
        let account_info = self.rpc_client.get_account_info(mint).await?;

        // Read decimals from the token account
        let decimals = self.extract_decimals_from_account(mint, &account_info)?;

        // Use CoinGecko API as fallback for symbol/name
        let (symbol, name) = self.get_symbol_and_name(mint).await.unwrap_or_else(|| {
            let mint_short = &mint[..8.min(mint.len())];
            (mint_short.to_string(), format!("Token {}", mint_short))
        });

        let metadata = TokenMetadata {
            mint: mint.to_string(),
            symbol,
            name,
            decimals,
            logo_uri: None,
        };

        self.cache.insert(mint.to_string(), metadata.clone());
        Ok(metadata)
    }

    /// Normalize token amount
    pub async fn normalize_amount(&self, mint: &str, amount: u128) -> Result<f64> {
        let metadata = self.get_metadata(mint).await?;
        let token_amount = TokenAmount::new(amount, metadata.decimals);
        Ok(token_amount.normalize())
    }

    /// Convert normalized amount back to raw token units
    pub async fn from_normalized(&self, mint: &str, normalized: f64) -> Result<u128> {
        let metadata = self.get_metadata(mint).await?;
        let token_amount = TokenAmount::from_normalized(normalized, metadata.decimals);
        Ok(token_amount.amount)
    }

    /// Extract decimals from the token account
    fn extract_decimals_from_account(
        &self,
        mint: &str,
        account_info: &serde_json::Value,
    ) -> Result<u8> {
        if account_info.is_null() {
            return Ok(Self::known_decimals(mint).unwrap_or(6));
        }

        let parsed_info = account_info
            .get("data")
            .and_then(|data| data.get("parsed"))
            .and_then(|parsed| parsed.get("info"));

        if let Some(info) = parsed_info {
            if let Some(decimals) = info.get("decimals").and_then(|d| d.as_u64()) {
                return Ok(decimals as u8);
            }

            if let Some(decimals) = info
                .get("tokenAmount")
                .and_then(|amount| amount.get("decimals"))
                .and_then(|d| d.as_u64())
            {
                return Ok(decimals as u8);
            }
        }

        if let Some(encoded) = account_info
            .get("data")
            .and_then(|data| if data.is_array() { data.get(0) } else { None })
            .and_then(|value| value.as_str())
        {
            if let Ok(bytes) = BASE64.decode(encoded.as_bytes()) {
                if let Ok(mint_state) = Mint::unpack(&bytes) {
                    return Ok(mint_state.decimals);
                }
            }
        }

        Ok(Self::known_decimals(mint).unwrap_or(6))
    }

    fn known_decimals(mint: &str) -> Option<u8> {
        match mint {
            "So11111111111111111111111111111111111111112" => Some(9),
            "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v" => Some(6),
            "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB" => Some(6),
            "mSoLzYCxHdYgdzU16g5QSh3i5K3z3KZK7ytfqcJm7So" => Some(9),
            "JUPyiwrYJFskUPiHa7hkeR8VUtAeFoSYbKedZNsDvCN" => Some(6),
            "DezXAZ8z7PnrnRJjz3wXBoRgixCa6xjnB7YaB1pPB263" => Some(5),
            "orcaEKTdN1Wf6RLj4ZVkdWDuRA35J5tshNnMyzizFds" => Some(6),
            "7vfCXTUXx5WJV5JADk17DUJ4ksgau7utNKj4b963voxs" => Some(8),
            "9n4nbM75f5Ui33ZbPYXn59EwSgE8CGsHtAeTH5YFeJ9E" => Some(6),
            _ => None,
        }
    }

    /// CoinGecko API'den symbol ve name al
    async fn get_symbol_and_name(&self, mint: &str) -> Option<(String, String)> {
        // Hardcoded mapping for well-known tokens
        let known_tokens: HashMap<&str, (&str, &str)> = [
            (
                "So11111111111111111111111111111111111111112",
                ("SOL", "Solana"),
            ),
            (
                "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",
                ("USDC", "USD Coin"),
            ),
            (
                "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB",
                ("USDT", "Tether USD"),
            ),
            (
                "mSoLzYCxHdYgdzU16g5QSh3i5K3z3KZK7ytfqcJm7So",
                ("mSOL", "Marinade Staked SOL"),
            ),
        ]
        .iter()
        .cloned()
        .collect();

        if let Some((symbol, name)) = known_tokens.get(mint) {
            return Some((symbol.to_string(), name.to_string()));
        }

        // Optional CoinGecko API lookup
        // Return None for now
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn token_amount_normalize() {
        let amount = TokenAmount::new(1_000_000, 6);
        assert_eq!(amount.normalize(), 1.0);

        let amount = TokenAmount::new(1_500_000, 6);
        assert_eq!(amount.normalize(), 1.5);
    }

    #[test]
    fn token_amount_from_normalized() {
        let amount = TokenAmount::from_normalized(1.0, 6);
        assert_eq!(amount.amount, 1_000_000);

        let amount = TokenAmount::from_normalized(1.5, 6);
        assert_eq!(amount.amount, 1_500_000);
    }

    #[test]
    fn token_amount_usd_conversion() {
        let amount = TokenAmount::new(1_000_000, 6); // 1 USDC
        let usd_value = amount.to_usd(1.0);
        assert_eq!(usd_value, 1.0);

        let amount = TokenAmount::new(1_000_000, 6); // 1 SOL
        let usd_value = amount.to_usd(100.0);
        assert_eq!(usd_value, 100.0);
    }
}
