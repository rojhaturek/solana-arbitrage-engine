#![forbid(unsafe_code)]

use anyhow::{anyhow, Result};
use dashmap::DashMap;

#[derive(Debug, Clone)]
pub struct PoolInfo {
    pub mint_a: String,
    pub mint_b: String,
    pub vault_a: String,
    pub vault_b: String,
    pub fee_bps: u32,
    pub reserve_a: u128,
    pub reserve_b: u128,
}

#[derive(Default)]
pub struct LocalAmm {
    // key: "mintA-mintB" sorted lexicographically
    pools: DashMap<String, PoolInfo>,
}

impl LocalAmm {
    pub fn new() -> Self {
        Self {
            pools: DashMap::new(),
        }
    }

    pub fn upsert_pool(&self, info: PoolInfo) {
        let key = Self::key(&info.mint_a, &info.mint_b);
        self.pools.insert(key, info);
    }

    pub fn discover(&self, mint_a: &str, mint_b: &str) -> Option<PoolInfo> {
        let key = Self::key(mint_a, mint_b);
        self.pools.get(&key).map(|v| v.clone())
    }

    fn key(a: &str, b: &str) -> String {
        if a <= b {
            format!("{}-{}", a, b)
        } else {
            format!("{}-{}", b, a)
        }
    }
}

pub fn xyk_quote_amount(
    reserve_in: u128,
    reserve_out: u128,
    amount_in: u128,
    fee_bps: u32,
) -> Result<u128> {
    if reserve_in == 0 || reserve_out == 0 {
        return Err(anyhow!("rezervler sifir olamaz"));
    }
    if fee_bps > 10_000 {
        return Err(anyhow!("fee_bps 0..=10000"));
    }

    let fee_factor = 10_000u128 - (fee_bps as u128);
    // effective input after fee
    let effective_in = amount_in.saturating_mul(fee_factor) / 10_000u128;

    if effective_in == 0 {
        return Ok(0);
    }

    // out = (eff_in * R_out) / (R_in + eff_in)
    let numerator = effective_in.saturating_mul(reserve_out);
    let denominator = reserve_in.saturating_add(effective_in);
    if denominator == 0 {
        return Err(anyhow!("bolen sifir"));
    }
    Ok(numerator / denominator)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn xyk_basic() {
        let r_in = 1_000_000u128;
        let r_out = 2_000_000u128;
        let amount_in = 100_000u128;
        let fee_bps = 30u32; // 0.3%
        let out = xyk_quote_amount(r_in, r_out, amount_in, fee_bps).unwrap();
        // Simple expectation: eff_in = 100000*9970/10000 = 9970
        let eff_in = 100_000u128 * 9_970u128 / 10_000u128;
        let expected = eff_in * r_out / (r_in + eff_in);
        assert_eq!(out, expected);
        assert!(out > 0);
    }

    #[test]
    fn xyk_reverse_direction() {
        let r_x = 1_000_000u128;
        let r_y = 2_000_000u128;
        let fee_bps = 30u32;
        let a_in = 50_000u128;
        let out_xy = xyk_quote_amount(r_x, r_y, a_in, fee_bps).unwrap();
        // havuzu guncellenmis kabul ederek geri cevir
        let eff_in_xy = a_in * (10_000 - fee_bps as u128) / 10_000;
        let r_x2 = r_x + eff_in_xy;
        let r_y2 = r_y - out_xy;
        let back = xyk_quote_amount(r_y2, r_x2, out_xy, fee_bps).unwrap();
        // ucret ve kayma nedeniyle geri donus girdi'den kucuk olmalidir
        assert!(back < a_in);
    }
}
