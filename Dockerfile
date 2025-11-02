# syntax=docker/dockerfile:1

# ===== Builder =====
FROM rust:1.79-slim-bookworm AS builder
WORKDIR /build

# Cache deps
COPY Cargo.toml Cargo.lock* ./
COPY src ./src
COPY protos ./protos
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/build/target \
    cargo build --release && \
    strip target/release/solana-arbitrage-engine

# ===== Runtime =====
FROM debian:bookworm-slim AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates tzdata curl && \
    rm -rf /var/lib/apt/lists/*

ENV RUST_LOG=info \
    APP_HTTP_BIND=0.0.0.0:8080

WORKDIR /app
COPY --from=builder /build/target/release/solana-arbitrage-engine /usr/local/bin/solana-arbitrage-engine

# Config volume (TOML/.env if desired)
VOLUME ["/app/config"]

EXPOSE 8080

USER nobody
ENTRYPOINT ["/usr/local/bin/solana-arbitrage-engine"]
