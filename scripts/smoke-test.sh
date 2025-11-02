#!/usr/bin/env bash
set -euo pipefail

if [[ "${1:-}" == "--help" ]]; then
  echo "Usage: scripts/smoke-test.sh [extra cargo args]"
  echo "Runs the offline smoke tests that validate fixture-backed connectors and engine wiring."
  exit 0
fi

cargo test --test smoke_tests "$@"
