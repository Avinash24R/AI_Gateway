# ---- Stage 1: build -------------------------------------------------------
FROM rust:1-bookworm AS builder
WORKDIR /app

# Build dependencies first so source-only changes reuse the cached layer.
COPY Cargo.toml Cargo.lock ./
RUN mkdir src && echo 'fn main() {}' > src/main.rs \
    && cargo build --release \
    && rm -rf src target/release/.fingerprint/ai-gateway-* \
       target/release/deps/ai_gateway* target/release/ai-gateway*

# Migrations are embedded into the binary at compile time (sqlx::migrate!).
COPY migrations ./migrations
COPY src ./src
# COPY keeps the files' old timestamps, which are older than the placeholder
# build above. Touching main.rs makes cargo rebuild the real program, and the
# size check fails the build loudly if a ~300 KB placeholder ever slips through
# (the real binary is several MB).
RUN touch src/main.rs \
    && cargo build --release \
    && test "$(stat -c %s target/release/ai-gateway)" -gt 3000000

# ---- Stage 2: runtime -----------------------------------------------------
FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl libssl3 \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --no-create-home gateway

COPY --from=builder /app/target/release/ai-gateway /usr/local/bin/ai-gateway

USER gateway
EXPOSE 3421
HEALTHCHECK --interval=15s --timeout=3s --start-period=30s --retries=5 \
    CMD curl -fsS http://127.0.0.1:3421/health || exit 1

CMD ["ai-gateway"]
