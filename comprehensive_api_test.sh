#!/bin/bash
ADMIN_TOKEN="${ADMIN_TOKEN:-change-me}"

echo "🔍 Comprehensive API Testing and Real Swap Analysis"
echo "=========================================="

# 1. Health Check
echo -e "\n1️⃣ Health Check Test:"
curl -s "http://localhost:8080/health" | jq .

# 2. Metrics Check
echo -e "\n2️⃣ Metrics Check Test:"
curl -s "http://localhost:8080/metrics" | head -10

# 3. Quote API Test
echo -e "\n3️⃣ Quote API Test:"
QUOTE_RESPONSE=$(curl -s -H "ADMIN_TOKEN: ${ADMIN_TOKEN}" \
  "http://localhost:8080/quote/multi?input_mint=EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v&output_mint=So11111111111111111111111111111111111111112&amount=5000000")
echo "Quote Response:"
echo "$QUOTE_RESPONSE" | jq .

# 4. Route Preview Test
echo -e "\n4️⃣ Route Preview Test:"
ROUTE_RESPONSE=$(curl -s -H "ADMIN_TOKEN: ${ADMIN_TOKEN}" \
  "http://localhost:8080/route/preview?input_mint=EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v&output_mint=So11111111111111111111111111111111111111112&amount=5000000")
echo "Route Response:"
echo "$ROUTE_RESPONSE" | jq .

# 5. Execute Swap Test
echo -e "\n5️⃣ Execute Swap Test:"
EXECUTE_RESPONSE=$(curl -s -H "ADMIN_TOKEN: ${ADMIN_TOKEN}" \
  "http://localhost:8080/execute/swap?input_mint=EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v&output_mint=So11111111111111111111111111111111111111112&amount=5000000")
echo "Execute Response:"
echo "$EXECUTE_RESPONSE" | jq .

# 6. Jupiter API Direct Test
echo -e "\n6️⃣ Jupiter API Direct Test:"
JUPITER_QUOTE=$(curl -s "https://public.jupiterapi.com/quote?inputMint=EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v&outputMint=So11111111111111111111111111111111111111112&amount=5000000&slippageBps=50")
echo "Jupiter Quote:"
echo "$JUPITER_QUOTE" | jq .

# 7. Jupiter Swap API Test
echo -e "\n7️⃣ Jupiter Swap API Test:"
SWAP_REQUEST=$(cat << EOF
{
  "quoteResponse": $JUPITER_QUOTE,
  "userPublicKey": "11111111111111111111111111111111",
  "wrapAndUnwrapSol": true,
  "useSharedAccounts": true,
  "computeUnitPrice": 1000,
  "prioritizationFeeLamports": 1000
}
EOF
)

JUPITER_SWAP=$(curl -s -X POST "https://public.jupiterapi.com/swap" \
  -H "Content-Type: application/json" \
  -d "$SWAP_REQUEST")
echo "Jupiter Swap:"
echo "$JUPITER_SWAP" | jq .

echo -e "\n✅ All API tests completed!"