#![forbid(unsafe_code)]

use anyhow::{anyhow, Context, Result};
use borsh::BorshDeserialize;
use bytemuck::{try_cast_slice, Pod, Zeroable};
use solana_client::rpc_client::RpcClient;
use solana_sdk::pubkey::Pubkey;

const HEADER_SIZE: usize = 192;

#[derive(Debug, Clone, Copy)]
pub struct ChainlinkRound {
    pub answer: i128,
    pub decimals: u8,
    pub slot: u64,
    pub timestamp: u32,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Pod, Zeroable)]
struct Transmission {
    slot: u64,
    timestamp: u32,
    _padding0: u32,
    answer: i128,
    _padding1: u64,
    _padding2: u64,
}

#[derive(BorshDeserialize)]
struct TransmissionsHeader {
    _discriminator: [u8; 8],
    _version: u8,
    _state: u8,
    _owner: Pubkey,
    _proposed_owner: Pubkey,
    _writer: Pubkey,
    _description: [u8; 32],
    decimals: u8,
    _flagging_threshold: u32,
    latest_round_id: u32,
    _granularity: u8,
    live_length: u32,
    live_cursor: u32,
    _historical_cursor: u32,
}

pub fn load_latest_round(
    rpc_client: &RpcClient,
    feed_address: &Pubkey,
) -> Result<Option<ChainlinkRound>> {
    let account = rpc_client
        .get_account(feed_address)
        .with_context(|| format!("Could not retrieve Chainlink account: {feed_address}"))?;
    parse_latest_round(&account.data)
        .with_context(|| format!("Could not parse Chainlink account: {feed_address}"))
}

fn parse_latest_round(data: &[u8]) -> Result<Option<ChainlinkRound>> {
    if data.len() < 8 + HEADER_SIZE {
        return Err(anyhow!("Chainlink feed data is smaller than expected size"));
    }

    let mut cursor = data;
    let header = TransmissionsHeader::deserialize(&mut cursor)?;

    if header.latest_round_id == 0 || header.live_length == 0 {
        return Ok(None);
    }

    let live_len = header.live_length as usize;
    let live_bytes_start = 8 + HEADER_SIZE;
    let live_bytes_end = live_bytes_start
        .checked_add(live_len * std::mem::size_of::<Transmission>())
        .ok_or_else(|| anyhow!("Chainlink feed data size is too large"))?;

    if data.len() < live_bytes_end {
        return Err(anyhow!("Chainlink feed live data field missing"));
    }

    let live_slice = &data[live_bytes_start..live_bytes_end];
    let transmissions: &[Transmission] = try_cast_slice(live_slice)
        .map_err(|_| anyhow!("Chainlink iletim verisi parse edilemedi"))?;

    if transmissions.is_empty() {
        return Ok(None);
    }

    let live_cursor = (header.live_cursor % header.live_length) as usize;
    let index = if live_cursor == 0 {
        transmissions.len() - 1
    } else {
        live_cursor.saturating_sub(1)
    };

    let latest = transmissions[index];

    Ok(Some(ChainlinkRound {
        answer: latest.answer,
        decimals: header.decimals,
        slot: latest.slot,
        timestamp: latest.timestamp,
    }))
}
