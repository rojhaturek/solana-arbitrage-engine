## solana-arbitrage-engine

A low-latency Axum service that scouts Solana mainnet for MEV/arbitrage opportunities. Developed by **Rojhat Urek** and released as open source. The service provides dynamic configuration, Prometheus metrics, a marginfi flash-loan pipeline, and Jupiter/Raydium integrations.

### Architecture Overview

```mermaid
flowchart LR
    A[Strategy Runner] -->|Quotes| B[Jupiter API]
    A -->|Quotes| C[Raydium API]
    A -->|Risk Checks| D[Risk Manager]
    D -->|Approved Route| E[Executor]
    E -->|Transactions| F[Jito Bundle Submitter]
    E -->|Metrics| G[Prometheus]
    G --> H[Grafana/Alerting]
    subgraph Config & Controls
        I[.env / Figment Config]
        J[Admin HTTP Endpoints]
    end
    I --> A
    J --> A
```

### Highlights
- Axum-based REST API exposing `/health`, `/metrics`, `/smart-arbitrage/*`, and administrative endpoints.
- marginfi flash-loan support with configurable priority fees and whitelist protection.
- Prometheus metrics for auto-run, flash-loan operations, routing performance, and RPC health.
- Hierarchical configuration with Figment + `.env`, runtime overrides, and script-driven workflows.
- Sanitized repository: example `.env`, placeholder API keys, no personal wallets or secrets.

### Requirements
- Rust 1.75+ (no nightly required)
- Solana CLI 1.18+
- Python 3.10+ (for optional helper scripts)
- Docker (optional for container builds)
- Linux/macOS verified; Windows users should prefer WSL.

### Quick Start
1. Clone and prefetch dependencies:
   ```bash
   git clone <repo-url> solana-arbitrage-engine
   cd solana-arbitrage-engine
   cargo fetch
   ```
2. Copy the example environment:
   ```bash
   cp .env.example .env
   ```
3. Provide real values in `.env`:
   - `APP__ADMIN_TOKEN`, `APP__KEYPAIR_PATH`
   - `APP__FLASH_LOAN__MARGINFI__MARGINFI_ACCOUNT`
   - RPC endpoints (`APP__RPC_HTTP_URLS`, `APP__RPC_WS_URLS`)
4. Run in development mode:
   ```bash
   cargo run
   ```
5. Verify format, lint, and tests:
   ```bash
   cargo fmt
   cargo clippy -D warnings
   cargo test
   ```

### Configuration & Environment
- Primary configuration resides in `config/default.toml`.
- `.env.example` demonstrates the environment variables:
  - `APP__HTTP_BIND`, `APP__ADMIN_TOKEN`, `APP__EXEC_MODE`
  - `APP__RPC_*`, `APP__AUTO_RUN__*`
  - `APP__FLASH_LOAN__*` (marginfi parameters)
- Operational scripts expect exported variables such as `ADMIN_TOKEN`, `RPC_URL`, `WALLET_ADDRESS`, `KEYPAIR_PATH`.

### Operating Modes
- **Dev** – `./scripts/run-dev.sh`: local RPC, verbose logging, low stakes.
- **Shadow** – `./scripts/run-shadow.sh`: simulates on mainnet RPC without moving funds.
- **Live** – `./scripts/start_live.sh` or `./scripts/run-live.sh`: production-grade execution.
- Before running scripts, export:
  ```bash
  export ADMIN_TOKEN=...
  export RPC_URL=...
  export WALLET_ADDRESS=...
  ```

### CLI & Operational Tooling
- `scripts/run-shadow.sh` – kicks off the shadow pipeline.
- `scripts/run-live.sh` – production runner (release build + additional logging).
- `scripts/start_live.sh` – watch-dog style wrapper for long-lived runs.
- `scripts/load-test.sh` – simple health/metrics load test.
- `scripts/run_sol_usdc_sol_bundle.sh` – builds and submits Jito bundles.
- `arbitrage_monitor.sh`, `improved_arbitrage_bot.sh`, `real_arbitrage_bot.sh` – manual strategy loops via CLI.
- `real_jupiter_swap.py`, `send_transaction.sh` – example scripts for raw RPC execution.

### API & Telemetry
- `GET /health` – service health snapshot.
- `GET /metrics` – Prometheus-compatible metrics (routes, latency, RPC stats).
- `GET /smart-arbitrage/auto-run/status` – auto-run telemetry (requires admin token).
- `POST /execute/swap` – execute an approved route (requires admin token).
- Example metrics of interest:
  - `auto_run_attempts_total`, `auto_run_executed_total`, `auto_run_profit_total_usd`
  - `flash_borrow_total`, `flash_repay_total`, `flash_arbitrage_pnl_total_usd`
  - `route_ok_total`, `route_err_total`, `rpc_request_duration_seconds`

### Risk Controls
- Configure `APP__MAX_SLIPPAGE_BPS`, `APP__DAILY_STOP_LOSS_USD`, `APP__MAX_NOTIONAL_USD` to enforce guard rails.
- Auto-run reuses RiskManager protections (consecutive failure caps, slippage limits, stop-loss).
- Flash-loan operations rely on marginfi whitelists and compute-budget limits.

### Development & Testing
- Formatting & lint:
  ```bash
  cargo fmt
  cargo clippy -D warnings
  ```
- Unit & integration tests:
  ```bash
  cargo test
  ```
- Benchmarks (criterion):
  ```bash
  cargo bench
  ```
- Coverage (Linux, tarpaulin):
  ```bash
  cargo install cargo-tarpaulin
  cargo tarpaulin --out Html
  ```
- Load testing:
  ```bash
  CONC=10 REQ=100 URL=http://127.0.0.1:8080/health ./scripts/load-test.sh
  ```

### Project Layout
```
.
├── config/                 # Figment configuration defaults
├── scripts/                # Operational shell scripts
├── src/                    # Axum service, executors, risk logic, DEX adapters
│   ├── api/                # HTTP routes & middleware
│   ├── dex/                # Jupiter/Raydium/Orca connectors
│   ├── executor/           # Transaction builders, signatures, publishers
│   ├── oracle/             # Multi-source price feeds
│   ├── mev/                # Strategy engine components
│   └── utils/              # RPC pools and shared helpers
├── benches/                # Criterion benchmarks
├── tests/                  # Integration tests
├── data/                   # Runtime artifacts (tracked via `.gitkeep`)
└── logs/                   # Runtime logs (tracked via `.gitkeep`)
```

### Security Notes
- Never commit private keys; `.gitignore` already guards `keypair.json` but keep it local.
- Keep `.env` on local machines only; prefer a secrets manager in production.
- Generate a strong admin token (32+ random characters).
- Do not share RPC provider URLs or API keys publicly; placeholders must be replaced locally.

### Contributions
- Contribution guidelines live in `CONTRIBUTING.md`.
- Ensure tests pass and remove any secrets before opening a pull request.

### Contact
- Maintainer: **Rojhat Urek**
- Please file issues with relevant RPC logs or Prometheus excerpts when possible.

### License
- MIT License (see `LICENSE`)
- Copyright © 2025 Rojhat Urek

### Disclaimer
- This project is provided **as-is** without warranties of any kind. Use it at your own risk.
- You are solely responsible for securing private keys, tokens, and infrastructure.
- Rojhat Urek is **not liable** for financial losses, missed opportunities, or operational damage arising from the use of this codebase. Always test in shadow/devnet environments before sending real funds.
