#!/usr/bin/env bash
set -euo pipefail

if [[ "${1:-}" == "--help" ]]; then
  cat <<'USAGE'
Usage: scripts/load-simulation.sh [--iterations N] [--interval-ms MS]

Runs the offline load simulation harness that stresses the arbitrage engine with
fixture-backed connectors. Pass optional flags to control the iteration count
and interval between scans (defaults: 50 iterations, 200ms interval).
USAGE
  exit 0
fi

EXTRA_ARGS=()
while [[ $# -gt 0 ]]; do
  case "$1" in
    --iterations)
      export LOAD_SIMULATION_ITERATIONS="$2"
      shift 2
      ;;
    --interval-ms)
      export LOAD_SIMULATION_INTERVAL_MS="$2"
      shift 2
      ;;
    *)
      EXTRA_ARGS+=("$1")
      shift
      ;;
  esac
done

cargo test --test load_simulation -- --ignored "${EXTRA_ARGS[@]:-}"
