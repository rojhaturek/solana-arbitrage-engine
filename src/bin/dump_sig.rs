#![forbid(unsafe_code)]

use base64::engine::general_purpose;
use base64::Engine as _;
use solana_sdk::transaction::VersionedTransaction;

fn main() {
    let tx_b64 = std::env::args()
        .nth(1)
        .expect("usage: dump_sig <tx_base64>");
    let bytes = general_purpose::STANDARD.decode(tx_b64).expect("decode");
    let tx: VersionedTransaction = bincode::deserialize(&bytes).expect("deserialize");
    for sig in tx.signatures {
        println!("{}", sig);
    }
}
