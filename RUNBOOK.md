# RUNBOOK — Solana MEV Bot

This runbook provides a step-by-step guide for development, shadow mode validation, and production (live) operations.

## 1) Keypair Provisioning

```bash
# Recommended via Solana CLI
solana-keygen new --outfile ./keypair.json --no-bip39-passphrase
chmod 600 ./keypair.json
```

- Store `keypair.json` with restrictive permissions; only the bot process should read it.
- Reference the path in `.env` / configuration as `APP_KEYPAIR_PATH=./keypair.json`.

## 2) Environment & Configuration

Example bootstrap:
```bash
cp .env.example .env
# Minimum required overrides
export APP_ADMIN_TOKEN=changeme
export APP_KEYPAIR_PATH=./keypair.json
export APP_NETWORK=devnet            # devnet | mainnet
export APP_EXEC_MODE=shadow          # shadow | live
export APP_HTTP_BIND=0.0.0.0:8080

# RPC
export APP_RPC_HTTP_URLS=["https://api.devnet.solana.com"]
export APP_RPC_WS_URLS=["ws://api.devnet.solana.com"]
export APP_RPC_TIMEOUT_MS=5000
export APP_RPC_MAX_CONCURRENCY=64
export APP_RPC_RPS=50

# Risk
export APP_MAX_SLIPPAGE_BPS=50
export APP_MIN_PNL_USD=0
export APP_DAILY_STOP_LOSS_USD=200
export APP_MAX_NOTIONAL_USD=5000
export APP_ALLOW_LIST=[]
export APP_DENY_LIST=[]

# Priority fee
export APP_PRIORITY_FEE_MICROLAMPORTS=0

# Jupiter
export APP_JUP__BASE_URL=https://public.jupiterapi.com
export APP_JUP__QUOTE_ENDPOINTS=["/quote","/v6/quote"]
export APP_JUP__SWAP_URL=https://public.jupiterapi.com/swap
# Optional: override Pyth SOL/USD feed if you run your own oracle set
# export APP_ORACLE__TOKENS__0__PYTH_PRICE_FEED_ID=ef0d8b6fda2ceba41da15d4095d1da392a0d2f8ed0c6c7bc0f4cfac8c280b56d

# Jito
export APP_JITO__ENABLED=true
export APP_JITO__RELAY_URLS=["https://mainnet.block-engine.jito.wtf/api/v1"]
export APP_JITO__TIP_LAMPORTS=5000
export APP_JITO__SIMULATE_BUNDLE=true
export APP_JITO__STATUS_POLL_INTERVAL_MS=1200
export APP_JITO__STATUS_POLL_ATTEMPTS=15
# If you have an API key / UUID, uncomment:
# export APP_JITO__UUID="your-uuid-here"
```

Alternatively, edit `config/default.toml` and override with `.env` for environment-specific values.

### Auto-run (Optional)

To enable the auto-run arbitrage loop, ensure the following TOML or environment overrides:
```toml
[auto_run]
enabled = true
poll_interval_ms = 5000
max_routes = 3
min_profit_usd = 0.01
max_price_impact_bps = 1000
max_concurrent_trades = 1
token_pairs = [ "USDC_MINT-SOL_MINT" ]
```

- `token_pairs` entries follow the `INPUT-OUTPUT` format and are normalized with risk checks.
- While auto-run is active, `/smart-arbitrage/auto-run/status` returns the latest decision, profit summary, and next scan ETA.
- Prometheus metrics such as `auto_run_attempts_total`, `auto_run_approved_total`, `auto_run_executed_total`, `auto_run_failures_total`, and `auto_run_profit_total_usd` should back monitoring/alerts.
- Auto-run enforces `RiskManager` limits; observe behaviour in shadow mode before going live and tune bankroll limits (`MAX_NOTIONAL_USD`, `DAILY_STOP_LOSS_USD`).

### Jito Bundle Module

- When `APP_JITO__ENABLED=true`, the bot submits bundles to the Jito Block Engine after each Jupiter swap.
- `APP_JITO__TIP_LAMPORTS` (default 5000) funds the bundle tip; keep SOL balances sufficient.
- `APP_JITO__SIMULATE_BUNDLE=true` issues `simulateBundle` before broadcast to catch failures early.
- `APP_JITO__STATUS_POLL_INTERVAL_MS` and `APP_JITO__STATUS_POLL_ATTEMPTS` define how long we wait for `Landed`/`Finalized` confirmation.
- Supplying `APP_JITO__UUID` improves rate limits; without it you are limited to ~1 RPS.
- Shred Stream proxy integration is optional but lowers latency if you have access.

## 3) Devnet Faucet (Test Funds)

```bash
solana-keygen pubkey ./keypair.json
solana config set --url https://api.devnet.solana.com
solana airdrop 2 ./keypair.json
```

Note: faucet limits fluctuate; retry or use alternative faucets if throttled.

## 4) Development & Test Checklist

```bash
# Lint
cargo clippy -- -D warnings

# Tests
cargo test

# Benchmarks (criterion)
cargo bench

# Coverage (Linux, tarpaulin)
cargo install cargo-tarpaulin
cargo tarpaulin --out Html

# Smoke & Load Harnesses
./scripts/smoke-test.sh                # Fixture-backed health check
./scripts/load-simulation.sh           # 200 ms opportunity sim + memory guard
# Example extended runs:
#   LOAD_SIMULATION_ITERATIONS=200 LOAD_SIMULATION_INTERVAL_MS=150 ./scripts/load-simulation.sh
#   LOAD_SIMULATION_ALLOWED_MEMORY_KB=400000 ./scripts/load-simulation.sh
# Fixture handling details live under `tests/fixtures/README.md`.
```

Quick launch helpers:
```bash
./scripts/run-dev.sh      # Devnet/local
./scripts/run-shadow.sh   # Mainnet shadow simulation
./scripts/run-live.sh     # Mainnet live execution
```

## 5) Shadow Mode Verification

- Run with `APP_EXEC_MODE=shadow`; transactions simulate only and never broadcast.
- Validate:
  - `/health` reports all components as `healthy` (or at worst `degraded`).
  - `/ready` returns `ready=true` (otherwise the orchestrator will restart).
  - `/metrics` exposes Prometheus metrics without errors.
  - `/dex/jupiter/quote` responds with 200 when authenticated.
  - `/amm/xyk/quote` returns consistent numbers.
  - The arbitrage engine produces positive PnL previews in logs.

## 6) Live Launch — Throttles & Limits

Conservative starting limits:
- `APP_RPC_RPS=20`
- `APP_RPC_MAX_CONCURRENCY=16`
- `APP_MAX_SLIPPAGE_BPS=30`
- `APP_MIN_PNL_USD=0.5`
- `APP_DAILY_STOP_LOSS_USD=150`
- `APP_MAX_NOTIONAL_USD=250`

Always monitor Prometheus dashboards and RPC provider usage to adjust limits in real time.

## 7) Operational Tips

- Rotate `APP_ADMIN_TOKEN` regularly and restrict access to admin endpoints.
- Export `ADMIN_TOKEN`, `RPC_URL`, `WALLET_ADDRESS`, and `KEYPAIR_PATH` before using CLI helpers.
- Collect logs under `logs/` (git-ignored) and rotate them with your log pipeline.
- Back up marginfi account details (`APP__FLASH_LOAN__MARGINFI__MARGINFI_ACCOUNT`) securely.

## 8) Incident Response

- Enable tracing (`LOG_LEVEL=debug`) to inspect failing quotes or executions.
- Use `/admin/risk/status` to confirm stop-loss triggers.
- Review `route_err_total` and `flash_arbitrage_pnl_total_usd` metrics to isolate problematic DEX routes.
- When in doubt, disable auto-run by setting `APP__AUTO_RUN__ENABLED=false` and restart the service.

## 9) Post-Mortem Checklist

- Capture failing transaction signatures and RPC responses.
- Export Prometheus metrics snapshots (Grafana or raw scrape).
- Document mitigation steps, configuration changes, and update this runbook if new safeguards are introduced.

Stay cautious when moving to live capital: shadow test thoroughly, increment limits gradually, and never deploy without monitoring and alerting in place.
