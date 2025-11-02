#![forbid(unsafe_code)]

use anyhow::Result;
use thiserror::Error;

#[derive(Error, Debug)]
pub enum PriceError {
    #[error("price not found for mint {0}")]
    NotFound(String),
    #[error(transparent)]
    Other(#[from] anyhow::Error),
}

// Object-safe, sync trait (compatible with Arc<dyn PriceOracle>)
pub trait PriceOracle: Send + Sync {
    /// Return the USD price for the given mint (Pubkey string)
    fn get_usd_price(&self, mint: &str) -> Result<f64>;
}

// Async price oracle trait
#[async_trait::async_trait]
pub trait AsyncPriceOracle: Send + Sync {
    /// Retrieve USD price asynchronously from multiple sources
    async fn get_usd_price_async(&self, mint: &str) -> Result<f64>;

    /// Multiple sources'dan fiyat al ve ortalama hesapla
    async fn get_usd_price_with_fallback(&self, mint: &str) -> Result<f64>;

    /// Price confidence score (0-1)
    async fn get_price_confidence(&self, mint: &str) -> Result<f64>;
}
