FROM rust:1-bookworm AS builder
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release --locked

FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*
ENV MALLOC_ARENA_MAX=2
COPY --from=builder /src/target/release/bot-gateway /usr/local/bin/bot-gateway
USER 1000:1001
HEALTHCHECK --interval=15s --timeout=5s --start-period=5s --retries=3 \
    CMD ["bot-gateway", "--healthcheck"]
ENTRYPOINT ["bot-gateway"]
CMD ["--config", "/config/gateway.toml"]
