#!/bin/bash
ADMIN_TOKEN="${ADMIN_TOKEN:-change-me}"

echo "🔍 COMPREHENSIVE API AND FUNCTION TESTING"
echo "=================================="

# Variables to track test results
TOTAL_TESTS=0
PASSED_TESTS=0
FAILED_TESTS=0

# Test fonksiyonu
test_function() {
    local test_name="$1"
    local test_command="$2"
    local expected_pattern="$3"
    
    TOTAL_TESTS=$((TOTAL_TESTS + 1))
    echo -e "\n🧪 Test $TOTAL_TESTS: $test_name"
    echo "Command: $test_command"
    
    local result=$(eval "$test_command" 2>&1)
    local exit_code=$?
    
    if [ $exit_code -eq 0 ] && echo "$result" | grep -q "$expected_pattern"; then
        echo "✅ PASSED: $test_name"
        PASSED_TESTS=$((PASSED_TESTS + 1))
    else
        echo "❌ FAILED: $test_name"
        echo "Exit code: $exit_code"
        echo "Result: $result"
        FAILED_TESTS=$((FAILED_TESTS + 1))
    fi
}

# 1. Health Check Test
test_function "Health Check" \
    "curl -s 'http://localhost:8080/health'" \
    "ok"

# 2. Metrics Test
test_function "Metrics Endpoint" \
    "curl -s 'http://localhost:8080/metrics' | head -1" \
    "HELP"

# 3. Quote API - Single Quote
test_function "Quote API - Single Quote" \
    "curl -s -H 'ADMIN_TOKEN: ${ADMIN_TOKEN}' 'http://localhost:8080/quote/multi?input_mint=EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v&output_mint=So11111111111111111111111111111111111111112&amount=5000000'" \
    "amount_out_base_units"

# 4. Quote API - Different Amount
test_function "Quote API - Different Amount" \
    "curl -s -H 'ADMIN_TOKEN: ${ADMIN_TOKEN}' 'http://localhost:8080/quote/multi?input_mint=EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v&output_mint=So11111111111111111111111111111111111111112&amount=1000000'" \
    "amount_out_base_units"

# 5. Quote API - Reverse Direction
test_function "Quote API - Reverse Direction" \
    "curl -s -H 'ADMIN_TOKEN: ${ADMIN_TOKEN}' 'http://localhost:8080/quote/multi?input_mint=So11111111111111111111111111111111111111112&output_mint=EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v&amount=1000000'" \
    "amount_out_base_units"

# 6. Route Preview Test
test_function "Route Preview API" \
    "curl -s -H 'ADMIN_TOKEN: ${ADMIN_TOKEN}' 'http://localhost:8080/route/preview?input_mint=EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v&output_mint=So11111111111111111111111111111111111111112&amount=5000000'" \
    "route"

# 7. Jupiter API Direct Test
test_function "Jupiter Quote API Direct" \
    "curl -s 'https://public.jupiterapi.com/quote?inputMint=EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v&outputMint=So11111111111111111111111111111111111111112&amount=5000000&slippageBps=50'" \
    "outAmount"

# 8. Jupiter Swap API Test
test_function "Jupiter Swap API Direct" \
    "curl -s -X POST 'https://public.jupiterapi.com/swap' -H 'Content-Type: application/json' -d '{\"quoteResponse\": {\"inputMint\": \"EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v\", \"inAmount\": \"5000000\", \"outputMint\": \"So11111111111111111111111111111111111111112\", \"outAmount\": \"22000000\", \"otherAmountThreshold\": \"21900000\", \"swapMode\": \"ExactIn\", \"slippageBps\": 50, \"platformFee\": null, \"priceImpactPct\": \"0.0\", \"routePlan\": [{\"swapInfo\": {\"ammKey\": \"test\", \"label\": \"test\", \"inputMint\": \"EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v\", \"outputMint\": \"So11111111111111111111111111111111111111112\", \"inAmount\": \"5000000\", \"outAmount\": \"22000000\", \"feeAmount\": \"0\", \"feeMint\": \"EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v\"}, \"percent\": 100, \"bps\": 10000}], \"contextSlot\": 0, \"timeTaken\": 0.0, \"swapUsdValue\": \"5.0\", \"simplerRouteUsed\": false, \"mostReliableAmmsQuoteReport\": {\"info\": {}}, \"useIncurredSlippageForQuoting\": null, \"otherRoutePlans\": null, \"aggregatorVersion\": null, \"loadedLongtailToken\": false}}, \"userPublicKey\": \"11111111111111111111111111111111\", \"wrapAndUnwrapSol\": true, \"useSharedAccounts\": true, \"computeUnitPrice\": 1000, \"prioritizationFeeLamports\": 1000}'" \
    "swapTransaction"

# 9. Execute Swap Test (Simulation)
test_function "Execute Swap API (Simulation)" \
    "curl -s -H 'ADMIN_TOKEN: ${ADMIN_TOKEN}' 'http://localhost:8080/execute/swap?input_mint=EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v&output_mint=So11111111111111111111111111111111111111112&amount=5000000'" \
    "success"

# 10. Error Handling Test - Invalid Token
test_function "Error Handling - Invalid Token" \
    "curl -s -H 'ADMIN_TOKEN: invalid_token' 'http://localhost:8080/quote/multi?input_mint=EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v&output_mint=So11111111111111111111111111111111111111112&amount=5000000'" \
    "401"

# 11. Error Handling Test - Missing Parameters
test_function "Error Handling - Missing Parameters" \
    "curl -s -H 'ADMIN_TOKEN: ${ADMIN_TOKEN}' 'http://localhost:8080/quote/multi'" \
    "400"

# 12. Performance Test - Multiple Requests
test_function "Performance Test - Multiple Requests" \
    "for i in {1..3}; do curl -s -H 'ADMIN_TOKEN: ${ADMIN_TOKEN}' 'http://localhost:8080/health' > /dev/null; done && echo 'Performance test completed'" \
    "completed"

echo -e "\n📊 TEST RESULTS"
echo "=================="
echo "Toplam Test: $TOTAL_TESTS"
echo "Success: $PASSED_TESTS"
echo "Failed: $FAILED_TESTS"
echo "Success Rate: $(( (PASSED_TESTS * 100) / TOTAL_TESTS ))%"

if [ $FAILED_TESTS -eq 0 ]; then
    echo -e "\n🎉 ALL TESTS ARE SUCCESSFUL!"
else
    echo -e "\n⚠️ THERE ARE FAILED TESTS!"
    echo "Examine the logs for detailed analysis."
fi