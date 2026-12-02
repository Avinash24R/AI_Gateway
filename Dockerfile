# syntax=docker/dockerfile:1

# ---- Stage 1: build -------------------------------------------------------
FROM rust:1-bookworm AS builder
WORKDIR /app

# Build dependencies first so source-only changes reuse the cached layer.
COPY Cargo.toml Cargo.lock ./
RUN mkdir src && echo 'fn main() {}' > src/main.rs \
    && cargo build --release \
    && rm -rf src target/release/deps/ai_gateway* target/release/ai-gateway*

# Migrations are embedded into the binary at compile time (sqlx::migrate!).
COPY migrations ./migrations
COPY src ./src
RUN cargo build --release

# ---- Stage 2: runtime -----------------------------------------------------
FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --no-create-home gateway

COPY --from=builder /app/target/release/ai-gateway /usr/local/bin/ai-gateway

USER gateway
EXPOSE 3421
HEALTHCHECK --interval=15s --timeout=3s --retries=5 \
    CMD curl -fsS http://127.0.0.1:3421/health || exit 1

CMD ["ai-gateway"]
