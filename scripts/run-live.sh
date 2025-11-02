#!/usr/bin/env bash
set -euo pipefail

export RUST_LOG=${RUST_LOG:-info}
export APP_NETWORK=${APP_NETWORK:-mainnet}
export APP_EXEC_MODE=live
export APP_HTTP_BIND=${APP_HTTP_BIND:-0.0.0.0:8080}
export APP_ORACLE__PRIMARY_SOURCE=${APP_ORACLE__PRIMARY_SOURCE:-jupiter}

RUST_LOG=${RUST_LOG:-info} \
APP_NETWORK=${APP_NETWORK:-mainnet} \
APP_EXEC_MODE=live \
APP_HTTP_BIND=${APP_HTTP_BIND:-0.0.0.0:8080} \
APP_ORACLE__PRIMARY_SOURCE=${APP_ORACLE__PRIMARY_SOURCE:-jupiter} \
cargo run --release --bin solana-arbitrage-engine
