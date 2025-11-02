#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ENV_FILE="${ROOT_DIR}/.env"

if [[ ! -f "${ENV_FILE}" ]]; then
  echo "[start_live] Missing .env file at ${ENV_FILE}"
  echo "Create one from .env.example and fill in production credentials."
  exit 1
fi

echo "[start_live] Loading environment variables from ${ENV_FILE}"
set -a
source "${ENV_FILE}"
set +a

export RUST_LOG="${RUST_LOG:-info}"
export APP__NETWORK="${APP__NETWORK:-mainnet}"
export APP__EXEC_MODE=live

echo "[start_live] Using signer: ${APP__KEYPAIR_PATH:-undefined}"
echo "[start_live] HTTP bind: ${APP__HTTP_BIND:-0.0.0.0:8080}"
echo "[start_live] Jito enabled: ${APP__JITO__ENABLED:-false}"

# Gracefully stop any previously running instance using the same port
stop_existing_instance() {
  local port="$1"
  local -a pids=()

  if command -v lsof >/dev/null 2>&1; then
    while IFS= read -r pid; do
      [[ -n "${pid}" ]] && pids+=("${pid}")
    done < <(lsof -tiTCP:"${port}" -sTCP:LISTEN 2>/dev/null || true)
  fi

  # Deduplicate PIDs
  if [[ ${#pids[@]} -gt 0 ]]; then
    mapfile -t pids < <(printf '%s\n' "${pids[@]}" | sort -u)
  fi

  if [[ ${#pids[@]} -eq 0 ]]; then
    return
  fi

  for pid in "${pids[@]}"; do
    if ! kill -0 "${pid}" 2>/dev/null; then
      continue
    fi
    echo "[start_live] Existing process ${pid} detected on port ${port}, sending SIGINT"
    kill -INT "${pid}" 2>/dev/null || true
    for _ in {1..15}; do
      if ! kill -0 "${pid}" 2>/dev/null; then
        break
      fi
      sleep 1
    done
    if kill -0 "${pid}" 2>/dev/null; then
      echo "[start_live] Process ${pid} still alive, sending SIGTERM"
      kill -TERM "${pid}" 2>/dev/null || true
      sleep 2
    fi
    if kill -0 "${pid}" 2>/dev/null; then
      echo "[start_live] Process ${pid} unresponsive, sending SIGKILL"
      kill -KILL "${pid}" 2>/dev/null || true
      sleep 1
    fi
    if ! kill -0 "${pid}" 2>/dev/null; then
      echo "[start_live] Process ${pid} stopped"
    else
      echo "[start_live] Warning: unable to stop process ${pid}"
    fi
  done
}

HTTP_BIND="${APP__HTTP_BIND:-0.0.0.0:8080}"
HTTP_PORT="${HTTP_BIND##*:}"
if [[ ! "${HTTP_PORT}" =~ ^[0-9]+$ ]]; then
  echo "[start_live] Unable to parse port from HTTP bind '${HTTP_BIND}', defaulting to 8080"
  HTTP_PORT="8080"
fi

stop_existing_instance "${HTTP_PORT}"

cd "${ROOT_DIR}"
exec cargo run --release --bin solana-arbitrage-engine "$@"
