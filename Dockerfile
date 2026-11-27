# Stage 1: Build
FROM rust:1-bookworm AS builder

WORKDIR /app

COPY . .

RUN cargo build --release

# Stage 2: Runtime
FROM debian:bookworm-slim

WORKDIR /app

RUN apt-get update && \
    apt-get install -y --no-install-recommends ca-certificates curl && \
    rm -rf /var/lib/apt/lists/*

COPY --from=builder /app/target/release/Rust_AI /usr/local/bin/rust_ai_gateway

EXPOSE 3421

CMD ["rust_ai_gateway"]
