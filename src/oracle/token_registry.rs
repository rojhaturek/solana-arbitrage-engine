#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::str::FromStr;

use anyhow::{anyhow, Result};
use once_cell::sync::Lazy;
use solana_sdk::pubkey::Pubkey;
use tracing::warn;

use crate::config::{AppConfig, OracleTokenConfig};

const STABLECOIN_MINTS: [&str; 2] = [
    "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v", // USDC
    "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB", // USDT
];

static DEFAULT_TOKENS: Lazy<Vec<TokenMetadata>> = Lazy::new(|| {
    vec![
        TokenMetadata::from_defaults(
            "SOL",
            "So11111111111111111111111111111111111111112",
            9,
            false,
            Some("7UVimffxr9ow1uXYxsr4LHAcV58mLzhmwaeKvJ1pjLiE"),
            None,
            Some("ef0d8b6fda2ceba41da15d4095d1da392a0d2f8ed0c6c7bc0f4cfac8c280b56d"),
        ),
        TokenMetadata::from_defaults(
            "USDC",
            "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",
            6,
            true,
            None,
            None,
            None,
        ),
        TokenMetadata::from_defaults(
            "USDT",
            "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB",
            6,
            true,
            None,
            None,
            None,
        ),
    ]
});

#[derive(Clone, Debug)]
pub struct TokenMetadata {
    pub symbol: String,
    pub mint: String,
    pub decimals: u8,
    pub stable: bool,
    pub pyth_price_account: Option<Pubkey>,
    pub pyth_price_feed_id: Option<String>,
    pub chainlink_feed_account: Option<Pubkey>,
}

impl TokenMetadata {
    fn from_defaults(
        symbol: &str,
        mint: &str,
        decimals: u8,
        stable: bool,
        pyth_price_account: Option<&str>,
        chainlink_feed_account: Option<&str>,
        pyth_price_feed_id: Option<&str>,
    ) -> Self {
        Self {
            symbol: symbol.to_string(),
            mint: mint.to_string(),
            decimals,
            stable,
            pyth_price_account: pyth_price_account.and_then(|value| Pubkey::from_str(value).ok()),
            pyth_price_feed_id: pyth_price_feed_id.map(|value| value.to_string()),
            chainlink_feed_account: chainlink_feed_account
                .and_then(|value| Pubkey::from_str(value).ok()),
        }
    }

    pub fn try_from_config(cfg: &OracleTokenConfig) -> Result<Self> {
        if cfg.mint.is_empty() {
            return Err(anyhow!("Oracle token mint cannot be empty"));
        }

        let decimals = cfg.decimals.unwrap_or(6);
        let stable = cfg.stable.unwrap_or_else(|| {
            STABLECOIN_MINTS
                .iter()
                .any(|default_stable| default_stable == &cfg.mint)
        });

        let pyth_price_account = match &cfg.pyth_price_account {
            Some(value) if !value.is_empty() => Some(Pubkey::from_str(value)?),
            _ => None,
        };

        let pyth_price_feed_id = cfg.pyth_price_feed_id.as_ref().and_then(|value| {
            if value.is_empty() {
                None
            } else {
                Some(value.clone())
            }
        });

        let chainlink_feed_account = match &cfg.chainlink_feed_account {
            Some(value) if !value.is_empty() => Some(Pubkey::from_str(value)?),
            _ => None,
        };

        Ok(Self {
            symbol: cfg.symbol.clone(),
            mint: cfg.mint.clone(),
            decimals,
            stable,
            pyth_price_account,
            pyth_price_feed_id,
            chainlink_feed_account,
        })
    }

    pub fn is_stable(&self) -> bool {
        self.stable
    }

    pub fn decimals(&self) -> u8 {
        self.decimals
    }
}

#[derive(Clone, Debug)]
pub struct TokenRegistry {
    tokens_by_mint: HashMap<String, TokenMetadata>,
    pub max_price_deviation_bps: u32,
}

impl TokenRegistry {
    fn base_tokens() -> HashMap<String, TokenMetadata> {
        DEFAULT_TOKENS
            .iter()
            .cloned()
            .map(|meta| (meta.mint.clone(), meta))
            .collect()
    }

    pub fn new(max_price_deviation_bps: u32) -> Self {
        Self {
            tokens_by_mint: Self::base_tokens(),
            max_price_deviation_bps,
        }
    }

    pub fn from_config(config: &AppConfig) -> Self {
        let mut registry = Self::new(config.oracle_max_price_deviation_bps());

        for cfg in config.oracle_tokens() {
            match TokenMetadata::try_from_config(cfg) {
                Ok(meta) => {
                    registry.tokens_by_mint.insert(meta.mint.clone(), meta);
                }
                Err(err) => {
                    warn!(
                        mint = cfg.mint,
                        symbol = cfg.symbol,
                        error = %err,
                        "Failed to load Oracle token configuration"
                    );
                }
            }
        }

        registry
    }

    pub fn get(&self, mint_or_symbol: &str) -> Option<&TokenMetadata> {
        if let Some(meta) = self.tokens_by_mint.get(mint_or_symbol) {
            return Some(meta);
        }
        self.tokens_by_mint
            .values()
            .find(|meta| meta.symbol.eq_ignore_ascii_case(mint_or_symbol))
    }

    pub fn iter(&self) -> impl Iterator<Item = &TokenMetadata> {
        self.tokens_by_mint.values()
    }

    pub fn contains(&self, mint: &str) -> bool {
        self.tokens_by_mint.contains_key(mint)
    }

    pub fn decimals(&self, mint: &str) -> Option<u8> {
        self.get(mint).map(TokenMetadata::decimals)
    }
}

impl Default for TokenRegistry {
    fn default() -> Self {
        Self::new(default_max_price_deviation_bps())
    }
}

fn default_max_price_deviation_bps() -> u32 {
    500
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_registry_has_sol_entry() {
        let registry = TokenRegistry::default();
        let sol_metadata = registry
            .get("So11111111111111111111111111111111111111112")
            .expect("SOL metadata should be present");
        assert_eq!(
            sol_metadata
                .pyth_price_account
                .as_ref()
                .map(|k| k.to_string())
                .as_deref(),
            Some("7UVimffxr9ow1uXYxsr4LHAcV58mLzhmwaeKvJ1pjLiE")
        );
        assert_eq!(
            sol_metadata.pyth_price_feed_id.as_deref(),
            Some("ef0d8b6fda2ceba41da15d4095d1da392a0d2f8ed0c6c7bc0f4cfac8c280b56d")
        );
    }
}
