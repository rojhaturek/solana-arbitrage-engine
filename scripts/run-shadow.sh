#!/usr/bin/env bash
set -euo pipefail

export RUST_LOG=${RUST_LOG:-info}
export APP_NETWORK=mainnet
export APP_EXEC_MODE=shadow
export APP_HTTP_BIND=0.0.0.0:8080

cargo run --release

