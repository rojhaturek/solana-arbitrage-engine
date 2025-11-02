#!/usr/bin/env bash
set -euo pipefail

LOG_FILE="${1:-logs/live_run_debug_tmp.log}"

if [[ ! -f "${LOG_FILE}" ]]; then
  echo "[monitor_pnl] Log file not found: ${LOG_FILE}" >&2
  echo "Usage: $0 [path/to/log.jsonl]" >&2
  exit 1
fi

echo "[monitor_pnl] Streaming PnL entries from ${LOG_FILE}"
echo "[monitor_pnl] Press Ctrl+C to stop"

tail -Fn0 "${LOG_FILE}" | jq -r '
  try (
    select(
      (.fields.estimated_pnl? != null)
      or (.fields.net_profit_usd? != null)
      or (.fields.profit_analysis?.net_profit_usd? != null)
    )
    | [
        .timestamp,
        (.level // ""),
        (.fields.message // ""),
        (
          .fields.estimated_pnl
          // .fields.net_profit_usd
          // .fields.profit_analysis.net_profit_usd
        )
      ]
    | @tsv
  )
' | awk -F'\t' '
  BEGIN {
    printf "%-27s %-7s %-55s %12s\n", "timestamp", "level", "message", "PnL_USD";
    printf "%-27s %-7s %-55s %12s\n", "---------------------------", "------", "-------------------------------------------------------", "------------";
  }
  {
    printf "%-27s %-7s %-55s %12s\n", $1, $2, $3, $4;
    fflush();
  }
'
