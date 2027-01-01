# syntax=docker/dockerfile:1

FROM rust:1.96-bookworm AS builder

WORKDIR /usr/src/cachyon

COPY Cargo.toml Cargo.lock ./
COPY src ./src

RUN cargo build --release --locked --bins \
    && strip target/release/cachyon target/release/cachyon-cli

FROM debian:bookworm-slim AS runtime

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system --gid 999 cachyon \
    && useradd --system --uid 999 --gid 999 --home-dir /data --no-create-home cachyon \
    && mkdir -p /data /etc/cachyon \
    && chown -R cachyon:cachyon /data /etc/cachyon

COPY --from=builder /usr/src/cachyon/target/release/cachyon /usr/local/bin/cachyon
COPY --from=builder /usr/src/cachyon/target/release/cachyon-cli /usr/local/bin/cachyon-cli
COPY cachyon.conf.example /etc/cachyon/cachyon.conf.example

VOLUME ["/data"]
WORKDIR /data
USER cachyon:cachyon

EXPOSE 6379 9121

HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=3 \
    CMD ["cachyon-cli", "PING"]

ENTRYPOINT ["cachyon"]
CMD ["--bind", "0.0.0.0", "--port", "6379", "--dir", "/data", "--metrics-port", "9121"]
