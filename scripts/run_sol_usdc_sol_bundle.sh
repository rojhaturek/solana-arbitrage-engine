#!/bin/bash
set -euo pipefail

WALLET_ADDRESS="${WALLET_ADDRESS:-YOUR_WALLET_ADDRESS}"
HOST_IP="104.18.43.59"
SOL_AMOUNT=10000000  # 0.01 SOL
KEYPAIR_PATH="${KEYPAIR_PATH:-keypair.json}"
RELAYS='["https://london.mainnet.block-engine.jito.wtf/api/v1"]'
RPCS='["https://api.mainnet-beta.solana.com"]'
TIP_LAMPORTS=100000
PRIORITY_LAMPORTS=2000000

APP_ENV=(
  APP_RPC_HTTP_URLS="$RPCS"
  APP_JITO__SIMULATE_BUNDLE="false"
  CUSTOM_RELAYS="$RELAYS"
)

function info() { echo "[$(date +%H:%M:%S)] $*"; }

while true; do
  WORK=$(mktemp -d)
  trap 'rm -rf "$WORK"' EXIT

  info "Fetching quotes"
  if ! curl -s --resolve public.jupiterapi.com:443:$HOST_IP "https://public.jupiterapi.com/quote?inputMint=So11111111111111111111111111111111111111112&outputMint=EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v&amount=$SOL_AMOUNT&slippageBps=50" \
    -o "$WORK/quote1.json"; then
    info "Quote1 failed"; sleep 2; continue
  fi

  OUT_AMOUNT=$(python3 -c 'import json,sys;print(json.load(open(sys.argv[1]))["outAmount"])' "$WORK/quote1.json")
  python3 - "$WORK/quote1.json" "$WORK" <<'PY'
import json, os, sys
wallet = os.environ.get("WALLET_ADDRESS", "YOUR_WALLET_ADDRESS")
quote1 = json.load(open(sys.argv[1]))
priority = 2_000_000
req = {
    "quoteResponse": quote1,
    "userPublicKey": wallet,
    "wrapAndUnwrapSol": True,
    "useSharedAccounts": True,
    "feeAccount": None,
    "dynamicComputeUnitLimit": True,
    "asLegacyTransaction": False,
    "prioritizationFeeLamports": {
        "priorityLevelWithMaxLamports": {
            "maxLamports": priority,
            "priorityLevel": "high"
        }
    }
}
json.dump(req, open(f"{sys.argv[2]}/swap_req1.json", "w"))
PY

  if ! curl -s --resolve public.jupiterapi.com:443:$HOST_IP -H 'Content-Type: application/json' --data-binary @"$WORK/swap_req1.json" https://public.jupiterapi.com/swap -o "$WORK/swap1.json"; then
    info "Swap1 request failed"; sleep 2; continue
  fi

  TX1=$(python3 -c 'import json,sys;print(json.load(open(sys.argv[1]))["swapTransaction"])' "$WORK/swap1.json")

  info "Signing swap transactions"
  SIGNED1=$(target/release/sign_tx "$TX1" "$KEYPAIR_PATH") || { info "sign tx1 failed"; sleep 2; continue; }

  BLOCKHASH=$(target/release/dump_blockhash "$TX1") || { info "dump blockhash failed"; sleep 2; continue; }

  info "Generating Raydium swap for amount $OUT_AMOUNT"
  TX2=$(target/release/generate_raydium_swap "$OUT_AMOUNT" EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v So11111111111111111111111111111111111111112 "$BLOCKHASH" "$PRIORITY_LAMPORTS" 50) || { info "raydium generator failed"; sleep 2; continue; }

  SIGNED2=$(target/release/sign_tx "$TX2" "$KEYPAIR_PATH") || { info "sign tx2 failed"; sleep 2; continue; }

  SIG1=$(target/release/dump_sig "$SIGNED1")
  SIG2=$(target/release/dump_sig "$SIGNED2")
  info "Swap signatures: jupiter=$SIG1 raydium=$SIG2"

  echo "$SIGNED1" > "$WORK/signed1.txt"
  echo "$SIGNED2" > "$WORK/signed2.txt"


  info "Creating tip transaction with blockhash $BLOCKHASH"
  TIP_RAW=$(solana transfer ADaUMid9yfUytqMBgopwjb2DTLSokTSzL1zt6iGPaS49 $(python3 -c "print($TIP_LAMPORTS/1_000_000_000)") \
    --from "$KEYPAIR_PATH" --fee-payer "$KEYPAIR_PATH" --blockhash "$BLOCKHASH" --sign-only --dump-transaction-message)
  TIP_MESSAGE=$(echo "$TIP_RAW" | awk '/Transaction Message:/{print $3}')
  TIP_SIG=$(echo "$TIP_RAW" | awk -F': *' '/Signature/{print $2}')
  TIP_B64=$(target/release/bundle_helper "$TIP_MESSAGE" "$TIP_SIG")

  python3 - <<'PY' "$SIGNED1" "$SIGNED2" "$TIP_B64" "$WORK"
import json, sys
signed1, signed2, tip = sys.argv[1:4]
path = sys.argv[4]
json.dump([signed1, signed2, tip], open(f"{path}/bundle.json", "w"))
PY

  info "Submitting bundle"
  if CUSTOM_BUNDLE_FILE="$WORK/bundle.json" \
     CUSTOM_RELAYS="$RELAYS" \
     APP_RPC_HTTP_URLS="$RPCS" \
     APP_JITO__SIMULATE_BUNDLE="false" \
     target/release/bundle_submit
  then
    cp "$WORK/signed1.txt" /tmp/last_signed_jupiter.txt
    cp "$WORK/signed2.txt" /tmp/last_signed_raydium.txt
    cp "$WORK/bundle.json" /tmp/last_bundle.json
    info "Bundle finalized"
    exit 0
  fi

  last_status=$?
  info "Bundle attempt failed (code $last_status). Retrying shortly..."
  sleep 5
  rm -rf "$WORK"
  trap - EXIT
  sleep 5
 done
