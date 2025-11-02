#!/bin/bash

ADMIN_TOKEN="${ADMIN_TOKEN:-change-me}"
RPC_URL="${RPC_URL:-https://mainnet.helius-rpc.com/?api-key=YOUR_HELIUS_API_KEY}"
WALLET_ADDRESS="${WALLET_ADDRESS:-YOUR_WALLET_ADDRESS}"

echo "🎯 REAL ARBITRAGE BOT"
echo "======================"
echo "Start Time: $(date)"
echo ""

# Arbitrage routine
perform_arbitrage() {
    local iteration=$1
    echo "📊 Arbitrage Loop #$iteration ($(date))"
    echo "=========================================="
    
    # Check service health
    BOT_STATUS=$(curl -s "http://localhost:8080/health" | jq -r '.status')
    echo "🔍 Bot Status: $BOT_STATUS"
    
    # Fetch wallet balances
    SOL_BALANCE=$(solana balance "$WALLET_ADDRESS" 2>/dev/null | grep -o '[0-9.]*')
    USDC_BALANCE=$(curl -s -X POST "$RPC_URL" \
      -H "Content-Type: application/json" \
      -d '{
        "jsonrpc": "2.0",
        "id": 1,
        "method": "getTokenAccountsByOwner",
        "params": [
          "'"$WALLET_ADDRESS"'",
          {
            "mint": "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
          },
          {
            "encoding": "jsonParsed"
          }
        ]
      }' | jq -r '.result.value[0].account.data.parsed.info.tokenAmount.uiAmountString' 2>/dev/null)
    
    echo "💰 Balances: SOL $SOL_BALANCE | USDC $USDC_BALANCE"
    
    # Round-trip arbitrage: USDC → SOL → USDC
    if [ "$(echo "$USDC_BALANCE > 1" | bc)" -eq 1 ]; then
        echo "🎯 Strategy: USDC → SOL → USDC"
        echo "========================================="
        
        # Step 1: USDC → SOL
        echo "📈 Step 1: USDC → SOL"
        USDC_TO_SOL_QUOTE=$(curl -s -H "ADMIN_TOKEN: ${ADMIN_TOKEN}" \
          "http://localhost:8080/quote/multi?input_mint=EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v&output_mint=So11111111111111111111111111111111111111112&amount=1000000")
        
        USDC_TO_SOL_OUTPUT=$(echo "$USDC_TO_SOL_QUOTE" | jq -r '.best_quote.amount_out_base_units' 2>/dev/null)
        USDC_TO_SOL_IMPACT=$(echo "$USDC_TO_SOL_QUOTE" | jq -r '.best_quote.price_impact_bps' 2>/dev/null)
        
        if [ "$USDC_TO_SOL_OUTPUT" != "null" ] && [ ! -z "$USDC_TO_SOL_OUTPUT" ]; then
            SOL_OUTPUT=$(echo "scale=9; $USDC_TO_SOL_OUTPUT / 1000000000" | bc)
            echo "   USDC → SOL: 1 USDC → $SOL_OUTPUT SOL (Impact: $USDC_TO_SOL_IMPACT bps)"
            
            # Execute USDC → SOL swap
            echo "🚀 Executing USDC → SOL swap..."
            USDC_TO_SOL_RESULT=$(curl -s -H "ADMIN_TOKEN: ${ADMIN_TOKEN}" \
              "http://localhost:8080/execute/swap?input_mint=EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v&output_mint=So11111111111111111111111111111111111111112&amount=1000000&only_direct_routes=true")
            
            USDC_TO_SOL_SUCCESS=$(echo "$USDC_TO_SOL_RESULT" | jq -r '.success' 2>/dev/null)
            if [ "$USDC_TO_SOL_SUCCESS" = "true" ]; then
                USDC_TO_SOL_SIG=$(echo "$USDC_TO_SOL_RESULT" | jq -r '.transaction_signature' 2>/dev/null)
                echo "✅ USDC → SOL successful! Signature: $USDC_TO_SOL_SIG"
                
                # Allow the transaction to settle
                echo "⏳ Waiting for confirmation..."
                sleep 2
                
                # Step 2: SOL → USDC
                echo "📉 Step 2: SOL → USDC"
                SOL_TO_USDC_QUOTE=$(curl -s -H "ADMIN_TOKEN: ${ADMIN_TOKEN}" \
                  "http://localhost:8080/quote/multi?input_mint=So11111111111111111111111111111111111111112&output_mint=EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v&amount=$USDC_TO_SOL_OUTPUT")
                
                SOL_TO_USDC_OUTPUT=$(echo "$SOL_TO_USDC_QUOTE" | jq -r '.best_quote.amount_out_base_units' 2>/dev/null)
                SOL_TO_USDC_IMPACT=$(echo "$SOL_TO_USDC_QUOTE" | jq -r '.best_quote.price_impact_bps' 2>/dev/null)
                
                if [ "$SOL_TO_USDC_OUTPUT" != "null" ] && [ ! -z "$SOL_TO_USDC_OUTPUT" ]; then
                    USDC_OUTPUT=$(echo "scale=6; $SOL_TO_USDC_OUTPUT / 1000000" | bc)
                    echo "   SOL → USDC: $SOL_OUTPUT SOL → $USDC_OUTPUT USDC (Impact: $SOL_TO_USDC_IMPACT bps)"
                    
                    # Calculate expected profit
                    ARBITRAGE_PROFIT=$(echo "scale=6; $USDC_OUTPUT - 1.0" | bc)
                    echo "💰 Arbitrage Profit: $ARBITRAGE_PROFIT USDC"
                    
                    if [ "$(echo "$ARBITRAGE_PROFIT > 0" | bc)" -eq 1 ]; then
                        echo "🚀 Executing SOL → USDC swap..."
                        SOL_TO_USDC_RESULT=$(curl -s -H "ADMIN_TOKEN: ${ADMIN_TOKEN}" \
                          "http://localhost:8080/execute/swap?input_mint=So11111111111111111111111111111111111111112&output_mint=EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v&amount=$USDC_TO_SOL_OUTPUT&only_direct_routes=true")
                        
                        SOL_TO_USDC_SUCCESS=$(echo "$SOL_TO_USDC_RESULT" | jq -r '.success' 2>/dev/null)
                        if [ "$SOL_TO_USDC_SUCCESS" = "true" ]; then
                            SOL_TO_USDC_SIG=$(echo "$SOL_TO_USDC_RESULT" | jq -r '.transaction_signature' 2>/dev/null)
                            echo "✅ SOL → USDC successful! Signature: $SOL_TO_USDC_SIG"
                            echo "🎉 ARBITRAGE COMPLETE! Profit: $ARBITRAGE_PROFIT USDC"
                        else
                            SOL_TO_USDC_ERROR=$(echo "$SOL_TO_USDC_RESULT" | jq -r '.error' 2>/dev/null)
                            echo "❌ SOL → USDC failed: $SOL_TO_USDC_ERROR"
                        fi
                    else
                        echo "⚠️ Arbitrage Unprofitable: $ARBITRAGE_PROFIT USDC (Negative profit)"
                    fi
                else
                    echo "❌ SOL → USDC quote unavailable"
                fi
            else
                USDC_TO_SOL_ERROR=$(echo "$USDC_TO_SOL_RESULT" | jq -r '.error' 2>/dev/null)
                echo "❌ USDC → SOL Failed: $USDC_TO_SOL_ERROR"
            fi
        else
            echo "❌ USDC → SOL Quote could not be received"
        fi
    else
        echo "⚠️  Insufficient USDC balance: $USDC_BALANCE (needs at least 1 USDC)"
    fi
    
    # Risk metrics
    DAILY_PNL=$(curl -s -H "ADMIN_TOKEN: ${ADMIN_TOKEN}" "http://localhost:8080/admin/risk/status" | jq -r '.daily_pnl_usd' 2>/dev/null)
    echo "💎 Daily PnL: $DAILY_PNL USD"
    
    echo ""
}

# Main loop
iteration=1
while true; do
    perform_arbitrage $iteration
    
    echo "⏳ Waiting 60 seconds..."
    sleep 60
    
    iteration=$((iteration + 1))
    
    # Extended analysis every 5 loops
    if [ $((iteration % 5)) -eq 0 ]; then
        echo "🔍 Detailed Analysis (Every 5 Cycles)"
        echo "======================================"
        curl -s -H "ADMIN_TOKEN: ${ADMIN_TOKEN}" "http://localhost:8080/admin/execution/stats" | jq .
        echo ""
    fi
done
