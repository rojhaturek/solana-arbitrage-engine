#!/usr/bin/env python3

import os
import json
import base64
import time
import subprocess
import requests

# Wallet and token configuration
WALLET_PUBKEY = os.environ.get("WALLET_ADDRESS", "YOUR_WALLET_ADDRESS")
SOL_MINT = "So11111111111111111111111111111111111111112"
USDC_MINT = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
SWAP_AMOUNT = 5_000_000  # 0.005 SOL (small and conservative amount)
RPC_URL = os.environ.get("RPC_URL", "https://api.mainnet-beta.solana.com")

print("🚀 === REAL JUPITER STARTS SWAP ===")
print()
print(f"👛 Wallet: {WALLET_PUBKEY}")
print(f"💰 Swap: {SWAP_AMOUNT / 1e9} SOL -> USDC")
print()

# ADIM 1: Quote al
print("📍 STEP 1: Getting Quote...")
quote_url = f"https://public.jupiterapi.com/quote?inputMint={SOL_MINT}&outputMint={USDC_MINT}&amount={SWAP_AMOUNT}&slippageBps=300"

try:
    quote_response = requests.get(quote_url, timeout=10)
    quote_response.raise_for_status()
    quote_data = quote_response.json()
    
    input_amount = float(quote_data["inAmount"]) / 1e9
    output_amount = float(quote_data["outAmount"]) / 1e6
    
    print(f"✅ Quote successful!")
    print(f"   Input: {input_amount} SOL")
    print(f"   Output: {output_amount} USDC")
    print(f"   Price Impact: {quote_data.get('priceImpactPct', '0')}%")
    print()
    
except Exception as e:
    print(f"❌ Quote fail: {e}")
    exit(1)

# ADIM 2: Swap transaction al
print("📍 STEP 2: Swap transaction is being prepared...")

swap_request = {
    "quoteResponse": quote_data,
    "userPublicKey": WALLET_PUBKEY,
    "wrapAndUnwrapSol": True,
    "useSharedAccounts": True,
    "feeAccount": None,
    "trackingAccount": None,
    "prioritizationFeeLamports": {
        "priorityLevelWithMaxLamports": {
            "maxLamports": 10000000,  # 0.01 SOL
            "priorityLevel": "high"
        }
    },
    "dynamicComputeUnitLimit": True,
    "asLegacyTransaction": False
}

try:
    swap_response = requests.post(
        "https://public.jupiterapi.com/swap",
        json=swap_request,
        timeout=15
    )
    swap_response.raise_for_status()
    swap_data = swap_response.json()
    
    transaction_base64 = swap_data["swapTransaction"]
    
    print(f"✅ Swap transaction has been prepared!")
    print(f"   Transaction Length: {len(transaction_base64)} chars")
    print()
    
except Exception as e:
    print(f"❌ Swap transaction failed: {e}")
    exit(1)

# STEP 3: Submit the transaction via RPC
print("📍 STEP 3: Transaction is sent to mainnet...")
print("⚠️ This is the real process!LEFT will be spent!")
print()

rpc_payload = {
    "jsonrpc": "2.0",
    "id": 1,
    "method": "sendTransaction",
    "params": [
        transaction_base64,
        {
            "skipPreflight": False,
            "preflightCommitment": "processed",
            "encoding": "base64",
            "maxRetries": 5
        }
    ]
}

try:
    print("🔥 Transaction is being sent...")
    
    rpc_response = requests.post(RPC_URL, json=rpc_payload, timeout=20)
    rpc_response.raise_for_status()
    rpc_data = rpc_response.json()
    
    if "result" in rpc_data:
        signature = rpc_data["result"]
        print()
        print("🎉 === TRANSACTION SUCCESSFUL!===")
        print(f"✅ Transaction Signature: {signature}")
        print(f"✅ Solana Explorer: https://explorer.solana.com/tx/{signature}")
        print(f"✅ Solscan: https://solscan.io/tx/{signature}")
        
        print()
        print("⏳ Transaction confirmation is awaited...")
        time.sleep(5)
        
        # Yeni bakiye kontrol
        print("💰 Yeni bakiye kontrol ediliyor...")
        result = subprocess.run(["solana", "balance", WALLET_PUBKEY], capture_output=True, text=True)
        if result.returncode == 0:
            new_balance = result.stdout.strip()
            print(f"   Yeni bakiye: {new_balance}")
        
        print()
        print("🎊 === REAL MAINNET SWAP COMPLETED ===")
        print(f"✅ {input_amount} SOL -> {output_amount} USDC")
        print("✅ Your arbitrage bot is running on mainnet!")
        
    elif "error" in rpc_data:
        error_code = rpc_data["error"]["code"]
        error_message = rpc_data["error"]["message"]
        print()
        print("❌ === OPERATION FAILED ===")
        print(f"❌ RPC Error {error_code}: {error_message}")
        
        if error_code == -32003:
            print("💡 Signature verification failure - transaction may already be signed")
        elif error_code == -32002:
            print("💡 Transaction simulation failed")
        else:
            print("💡 General RPC error")
            
except Exception as e:
    print(f"❌ RPC request failed: {e}")

print()
print("🏁 === SWAP TRIAL COMPLETED ===")

















