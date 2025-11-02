#![forbid(unsafe_code)]
fn main() {
    let cfg = solana_mevbot_rust::config::AppConfig::load().expect("config load");
    for url in cfg.jito.relay_urls {
        println!("{}", url);
    }
}
