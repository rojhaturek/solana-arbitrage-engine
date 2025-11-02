#!/bin/bash
ADMIN_TOKEN="${ADMIN_TOKEN:-change-me}"
RPC_URL="${RPC_URL:-https://mainnet.helius-rpc.com/?api-key=YOUR_HELIUS_API_KEY}"
WALLET_ADDRESS="${WALLET_ADDRESS:-YOUR_WALLET_ADDRESS}"

echo "🎯 ADVANCED ARBITRAGE BOT"
echo "========================"
echo "Start Time: $(date)"
echo ""

# Arbitrage worker loop
perform_real_arbitrage() {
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
    
    # Real arbitrage strategy: compare DEX prices
    echo "🔍 Looking for Real Arbitrage Opportunities..."
    echo "=========================================="
    
    # 1. Fetch USDC → SOL quote from Jupiter
    echo "📈 Jupiter USDC → SOL Quote:"
    JUPITER_USDC_TO_SOL=$(curl -s -H "ADMIN_TOKEN: ${ADMIN_TOKEN}" \
      "http://localhost:8080/quote/multi?input_mint=EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v&output_mint=So11111111111111111111111111111111111111112&amount=1000000&dex_source=jupiter")
    
    JUPITER_USDC_TO_SOL_OUTPUT=$(echo "$JUPITER_USDC_TO_SOL" | jq -r '.best_quote.amount_out_base_units' 2>/dev/null)
    JUPITER_USDC_TO_SOL_IMPACT=$(echo "$JUPITER_USDC_TO_SOL" | jq -r '.best_quote.price_impact_bps' 2>/dev/null)
    
    if [ "$JUPITER_USDC_TO_SOL_OUTPUT" != "null" ] && [ ! -z "$JUPITER_USDC_TO_SOL_OUTPUT" ]; then
        JUPITER_SOL_OUTPUT=$(echo "scale=9; $JUPITER_USDC_TO_SOL_OUTPUT / 1000000000" | bc)
        echo "   Jupiter: 1 USDC → $JUPITER_SOL_OUTPUT SOL (Impact: $JUPITER_USDC_TO_SOL_IMPACT bps)"
    else
        echo "❌ Could not get Jupiter quote"
        return
    fi
    
    # 2. Fetch USDC → SOL quote from Raydium
    echo "📈 Raydium USDC → SOL Quote:"
    RAYDIUM_USDC_TO_SOL=$(curl -s -H "ADMIN_TOKEN: ${ADMIN_TOKEN}" \
      "http://localhost:8080/quote/multi?input_mint=EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v&output_mint=So11111111111111111111111111111111111111112&amount=1000000&dex_source=raydium")
    
    RAYDIUM_USDC_TO_SOL_OUTPUT=$(echo "$RAYDIUM_USDC_TO_SOL" | jq -r '.best_quote.amount_out_base_units' 2>/dev/null)
    RAYDIUM_USDC_TO_SOL_IMPACT=$(echo "$RAYDIUM_USDC_TO_SOL" | jq -r '.best_quote.price_impact_bps' 2>/dev/null)
    
    if [ "$RAYDIUM_USDC_TO_SOL_OUTPUT" != "null" ] && [ ! -z "$RAYDIUM_USDC_TO_SOL_OUTPUT" ]; then
        RAYDIUM_SOL_OUTPUT=$(echo "scale=9; $RAYDIUM_USDC_TO_SOL_OUTPUT / 1000000000" | bc)
        echo "   Raydium: 1 USDC → $RAYDIUM_SOL_OUTPUT SOL (Impact: $RAYDIUM_USDC_TO_SOL_IMPACT bps)"
    else
        echo "❌ Could not get Raydium quote"
        return
    fi
    
    # 3. Evaluate the arbitrage spread
    echo "💰 Arbitrage Opportunity Analysis:"
    echo "============================"
    
    # Compute price delta
    PRICE_DIFF=$(echo "scale=9; $JUPITER_SOL_OUTPUT - $RAYDIUM_SOL_OUTPUT" | bc)
    PRICE_DIFF_ABS=$(echo "scale=9; if ($PRICE_DIFF < 0) -$PRICE_DIFF else $PRICE_DIFF" | bc)
    
    echo "   Jupiter: $JUPITER_SOL_OUTPUT SOL"
    echo "   Raydium: $RAYDIUM_SOL_OUTPUT SOL"
    echo "   Price Difference: $PRICE_DIFF SOL"
    echo "   Absolute Difference: $PRICE_DIFF_ABS SOL"
    
    # Arbitrage threshold (0.0001 SOL ≈ 0.01%)
    ARBITRAGE_THRESHOLD="0.0001"
    
    if [ "$(echo "$PRICE_DIFF_ABS > $ARBITRAGE_THRESHOLD" | bc)" -eq 1 ]; then
        echo "🎯 Arbitrage Opportunity Detected!"
        
        # Decide buy/sell venues
        if [ "$(echo "$JUPITER_SOL_OUTPUT > $RAYDIUM_SOL_OUTPUT" | bc)" -eq 1 ]; then
            echo "   📈 Strategy: buy on Jupiter, sell on Raydium"
            BUY_DEX="jupiter"
            SELL_DEX="raydium"
            BUY_OUTPUT="$JUPITER_SOL_OUTPUT"
            SELL_OUTPUT="$RAYDIUM_SOL_OUTPUT"
        else
            echo "   📉 Strategy: buy on Raydium, sell on Jupiter"
            BUY_DEX="raydium"
            SELL_DEX="jupiter"
            BUY_OUTPUT="$RAYDIUM_SOL_OUTPUT"
            SELL_OUTPUT="$JUPITER_SOL_OUTPUT"
        fi
        
        echo "   💰 Expected Profit: $PRICE_DIFF_ABS SOL"
        
        # Ensure we have enough USDC
        if [ "$(echo "$USDC_BALANCE > 1" | bc)" -eq 1 ]; then
            echo "🚀 Arbitrage is being carried out..."
            
            # Step 1: USDC → SOL (buy on the cheaper venue)
            echo "📈 Step 1: USDC → SOL ($BUY_DEX)"
            BUY_RESULT=$(curl -s -H "ADMIN_TOKEN: ${ADMIN_TOKEN}" \
              "http://localhost:8080/execute/swap?input_mint=EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v&output_mint=So11111111111111111111111111111111111111112&amount=1000000&dex_source=$BUY_DEX")
            
            BUY_SUCCESS=$(echo "$BUY_RESULT" | jq -r '.success' 2>/dev/null)
            if [ "$BUY_SUCCESS" = "true" ]; then
                BUY_SIG=$(echo "$BUY_RESULT" | jq -r '.transaction_signature' 2>/dev/null)
                echo "✅ USDC → SOL successful! Signature: $BUY_SIG"
                
                # Allow time for confirmation
                echo "   ⏳ Waiting for confirmation..."
                sleep 2
                
                # Step 2: Sell SOL back into USDC
                echo "📉 Step 2: SOL → USDC ($SELL_DEX)"
                SELL_RESULT=$(curl -s -H "ADMIN_TOKEN: ${ADMIN_TOKEN}" \
                  "http://localhost:8080/execute/swap?input_mint=So11111111111111111111111111111111111111112&output_mint=EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v&amount=$JUPITER_USDC_TO_SOL_OUTPUT&dex_source=$SELL_DEX")
                
                SELL_SUCCESS=$(echo "$SELL_RESULT" | jq -r '.success' 2>/dev/null)
                if [ "$SELL_SUCCESS" = "true" ]; then
                    SELL_SIG=$(echo "$SELL_RESULT" | jq -r '.transaction_signature' 2>/dev/null)
                    echo "✅ SOL → USDC successful! Signature: $SELL_SIG"
                    echo "🎉 ARBITRAGE COMPLETED! Expected Profit: $PRICE_DIFF_ABS SOL"
                else
                    SELL_ERROR=$(echo "$SELL_RESULT" | jq -r '.error' 2>/dev/null)
                    echo "❌ SOL → USDC failed: $SELL_ERROR"
                fi
            else
                BUY_ERROR=$(echo "$BUY_RESULT" | jq -r '.error' 2>/dev/null)
                echo "❌ USDC → SOL Failed: $BUY_ERROR"
            fi
        else
            echo "   ⚠️  Insufficient USDC balance: $USDC_BALANCE (needs at least 1 USDC)"
        fi
    else
        echo "⚠️ No Arbitrage Opportunity (Difference is very small: $PRICE_DIFF_ABS SOL)"
    fi
    
    # Risk metrics
    DAILY_PNL=$(curl -s -H "ADMIN_TOKEN: ${ADMIN_TOKEN}" "http://localhost:8080/admin/risk/status" | jq -r '.daily_pnl_usd' 2>/dev/null)
    echo "💎 Daily PnL: $DAILY_PNL USD"
    
    echo ""
}

# Main loop
iteration=1
while true; do
    perform_real_arbitrage $iteration
    
    echo "⏳ Waiting 120 seconds..."
    sleep 120
    
    iteration=$((iteration + 1))
    
    # Extended stats every third loop
    if [ $((iteration % 3)) -eq 0 ]; then
        echo "🔍 Detailed Analysis (Every 3 Cycles)"
        echo "======================================"
        curl -s -H "ADMIN_TOKEN: ${ADMIN_TOKEN}" "http://localhost:8080/admin/execution/stats" | jq .
        echo ""
    fi
done
