#![forbid(unsafe_code)]

use base64::engine::general_purpose;
use base64::Engine as _;
use solana_sdk::message::VersionedMessage;
use solana_sdk::signature::Signature;
use solana_sdk::transaction::VersionedTransaction;
use std::env;
use std::str::FromStr;

fn main() {
    let args: Vec<String> = env::args().collect();
    if args.len() != 3 {
        eprintln!("usage: bundle_helper <base64_message> <signature_base58>");
        std::process::exit(1);
    }
    let msg_b64 = &args[1];
    let sig_str = &args[2];

    let msg_bytes = general_purpose::STANDARD
        .decode(msg_b64)
        .expect("decode message");
    let message: VersionedMessage =
        bincode::deserialize(&msg_bytes).expect("deserialize versioned message");
    let signature = Signature::from_str(sig_str).expect("parse signature");
    let tx = VersionedTransaction {
        signatures: vec![signature],
        message,
    };
    let tx_bytes = bincode::serialize(&tx).expect("serialize transaction");
    let tx_b64 = general_purpose::STANDARD.encode(tx_bytes);
    println!("{tx_b64}");
}
