# Benchmark client for the GCP fair run: redis-benchmark (from the Redis image),
# memtier_benchmark (built from source), iperf3, and the driver.
FROM redis:8
ARG MEMTIER_VERSION=2.6.2
RUN apt-get update && apt-get install -y --no-install-recommends \
        python3 build-essential autoconf automake libevent-dev \
        pkg-config zlib1g-dev libssl-dev ca-certificates curl iperf3 \
    && curl -fsSL https://github.com/RedisLabs/memtier_benchmark/archive/refs/tags/${MEMTIER_VERSION}.tar.gz \
        | tar xz -C /tmp \
    && cd /tmp/memtier_benchmark-${MEMTIER_VERSION} \
    && autoreconf -ivf && ./configure && make -j"$(nproc)" && make install \
    && cd / && rm -rf /tmp/memtier_benchmark-* \
    && apt-get purge -y build-essential autoconf automake pkg-config \
    && apt-get autoremove -y && rm -rf /var/lib/apt/lists/*
RUN memtier_benchmark --version && redis-benchmark --version
COPY fair.py /fair.py
COPY all_commands.py /all_commands.py
CMD ["python3", "-u", "/fair.py"]
