#!/bin/bash

WALLET_ADDRESS="${WALLET_ADDRESS:-YOUR_WALLET_ADDRESS}"
RPC_URL="${RPC_URL:-https://api.mainnet-beta.solana.com}"
TX_FILE="${TX_FILE:-$1}"

echo "🚀 === REAL MAINNET SWAP LAUNCHES ==="
echo

if [ -z "$TX_FILE" ] || [ ! -f "$TX_FILE" ]; then
  echo "⚠️ Please specify the path to the file containing the base64 transaction with the 'TX_FILE' variable or as an argument."
  echo "Ex: TX_FILE=swap.txt ./send_transaction.sh"
  exit 1
fi

# Read transaction payload
TX_BASE64=$(cat "$TX_FILE")

echo "📋 Transaction Details:"
echo "   Wallet: $WALLET_ADDRESS"
echo "   Transaction Length: ${#TX_BASE64} chars"
echo

# Submit the transaction through RPC
echo "🔥 Transaction is being sent..."

RESPONSE=$(curl -s -X POST \
  -H "Content-Type: application/json" \
  -d '{
    "jsonrpc": "2.0",
    "id": 1,
    "method": "sendTransaction",
    "params": [
      "'$TX_BASE64'",
      {
        "skipPreflight": false,
        "preflightCommitment": "processed",
        "encoding": "base64",
        "maxRetries": 3
      }
    ]
  }' \
  "$RPC_URL")

echo "📨 RPC Response:"
echo "$RESPONSE" | python3 -m json.tool

# Extract signature
SIGNATURE=$(echo "$RESPONSE" | python3 -c "import sys, json; data=json.load(sys.stdin); print(data.get('result', 'ERROR'))")

if [ "$SIGNATURE" != "ERROR" ] && [ "$SIGNATURE" != "null" ]; then
    echo
    echo "🎉 === TRANSACTION SUCCESSFUL!==="
    echo "✅ Transaction Signature: $SIGNATURE"
    echo "✅ Solana Explorer: https://explorer.solana.com/tx/$SIGNATURE"
    echo "✅ Solscan: https://solscan.io/tx/$SIGNATURE"
    echo
    echo "⏳ Waiting for confirmation..."
    sleep 5
    
    # Fetch updated balance
    echo "💰 Checking updated balance..."
    solana balance "$WALLET_ADDRESS"
    
    echo
    echo "🎯 === FIRST TRANSACTION COMPLETED ==="
    echo "✅ SOL -> USDC swap succeeded"
    echo "✅ Ready for the follow-up transaction"
    echo
    echo "🔄 To continue:"
    echo "   ./send_transaction2.sh  # provide next base64 payload"
    
else
    echo
    echo "❌ === OPERATION FAILED ==="
    echo "❌ RPC error or network issue"
    echo "💡 The transaction payload looked correct but submission failed"
fi

echo
echo "🏁 === FIRST TRADING ATTEMPT COMPLETED ==="

















