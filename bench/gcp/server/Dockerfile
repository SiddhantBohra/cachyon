# One image holding every server under test, so they all run on the same VM.
# Build context: repo root.
FROM rust:1.96-bookworm AS cachyon
WORKDIR /src
COPY . .
RUN cargo build --release --locked --bin cachyon

FROM valkey/valkey:9 AS valkey
FROM docker.dragonflydb.io/dragonflydb/dragonfly AS dragonfly

# Debian 13 (glibc 2.41), the newest of the four bases, so every binary runs.
FROM redis:8
RUN apt-get update && apt-get install -y --no-install-recommends \
        python3 libsystemd0 libcap2 zlib1g libzstd1 util-linux procps iperf3 \
    && rm -rf /var/lib/apt/lists/*
COPY --from=cachyon /src/target/release/cachyon /usr/local/bin/cachyon
COPY --from=valkey /usr/local/bin/valkey-server /usr/local/bin/valkey-server
COPY --from=dragonfly /usr/local/bin/dragonfly /usr/local/bin/dragonfly
COPY bench/gcp/server/control.py /control.py
# Fail the build if any binary is missing a library.
RUN cachyon --help >/dev/null && redis-server --version && valkey-server --version \
    && dragonfly --version
EXPOSE 6379 7000 5201
CMD ["python3", "-u", "/control.py"]
