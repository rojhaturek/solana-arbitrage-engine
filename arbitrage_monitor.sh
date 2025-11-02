#!/bin/bash
ADMIN_TOKEN="${ADMIN_TOKEN:-change-me}"
RPC_URL="${RPC_URL:-https://mainnet.helius-rpc.com/?api-key=YOUR_HELIUS_API_KEY}"
WALLET_ADDRESS="${WALLET_ADDRESS:-YOUR_WALLET_ADDRESS}"

echo "🤖 Automatic Arbitrage Mode - Continuous Monitoring"
echo "========================================="
echo "Start Time: $(date)"
echo ""

# Monitoring loop
monitor_arbitrage() {
    local iteration=$1
    echo "📊 Tracking Loop #$iteration ($(date))"
    echo "----------------------------------------"
    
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
    
    # Check arbitrage opportunities
    echo "🔍 Looking for Arbitrage Opportunities..."
    QUOTE_RESPONSE=$(curl -s -H "ADMIN_TOKEN: ${ADMIN_TOKEN}" \
      "http://localhost:8080/quote/multi?input_mint=EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v&output_mint=So11111111111111111111111111111111111111112&amount=1000000")
    
    BEST_QUOTE=$(echo "$QUOTE_RESPONSE" | jq -r '.best_quote.amount_out_base_units' 2>/dev/null)
    PRICE_IMPACT=$(echo "$QUOTE_RESPONSE" | jq -r '.best_quote.price_impact_bps' 2>/dev/null)
    
    if [ "$BEST_QUOTE" != "null" ] && [ ! -z "$BEST_QUOTE" ]; then
        SOL_OUTPUT=$(echo "scale=9; $BEST_QUOTE / 1000000000" | bc)
        echo "📈 Arbitrage Opportunity: 1 USDC → $SOL_OUTPUT SOL (Price Impact: $PRICE_IMPACT bps)"
        
        # Execute when price impact is low and the trade is profitable
        if [ "$PRICE_IMPACT" -lt "50" ] && [ "$BEST_QUOTE" -gt "4000000" ]; then
            echo "🚀 Arbitrage opportunity detected! Executing swap..."
            SWAP_RESULT=$(curl -s -H "ADMIN_TOKEN: ${ADMIN_TOKEN}" \
              "http://localhost:8080/execute/swap?input_mint=EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v&output_mint=So11111111111111111111111111111111111111112&amount=1000000&only_direct_routes=true")
            
            SUCCESS=$(echo "$SWAP_RESULT" | jq -r '.success' 2>/dev/null)
            if [ "$SUCCESS" = "true" ]; then
                SIGNATURE=$(echo "$SWAP_RESULT" | jq -r '.transaction_signature' 2>/dev/null)
                echo "✅ Arbitrage successful! Signature: $SIGNATURE"
                
                # Update metrics
                ROUTE_OK=$(curl -s "http://localhost:8080/metrics" | grep 'route_ok_total' | grep -v HELP | grep -v TYPE | awk '{print $2}')
                echo "📊 Total Successful Route: $ROUTE_OK"
            else
                ERROR=$(echo "$SWAP_RESULT" | jq -r '.error' 2>/dev/null)
                echo "❌ Arbitrage Failed: $ERROR"
            fi
        else
            echo "⚠️ Arbitrage Opportunity Ineligible (Price Impact: $PRICE_IMPACT bps)"
        fi
    else
        echo "❌ No Arbitrage Opportunity Found"
    fi
    
    # Risk metrics
    DAILY_PNL=$(curl -s -H "ADMIN_TOKEN: ${ADMIN_TOKEN}" "http://localhost:8080/admin/risk/status" | jq -r '.daily_pnl_usd' 2>/dev/null)
    echo "💎 Daily PnL: $DAILY_PNL USD"
    
    echo ""
}

# Main loop
iteration=1
while true; do
    monitor_arbitrage $iteration
    
    echo "⏳ Waiting 30 seconds..."
    sleep 30
    
    iteration=$((iteration + 1))
    
    # Extended analysis every 10 cycles
    if [ $((iteration % 10)) -eq 0 ]; then
        echo "🔍 Detailed Analysis (Every 10 Cycles)"
        echo "======================================"
        curl -s -H "ADMIN_TOKEN: ${ADMIN_TOKEN}" "http://localhost:8080/admin/execution/stats" | jq .
        echo ""
    fi
done
