# Cachyon server image for the Railway benchmark (build context: repo root).
FROM rust:1.96-bookworm AS build
WORKDIR /src
COPY . .
RUN cargo build --release --locked --bin cachyon

FROM debian:bookworm-slim
COPY --from=build /src/target/release/cachyon /usr/local/bin/cachyon
EXPOSE 6379
# Listen on IPv4 and IPv6: Railway's private network is IPv6.
CMD ["cachyon", "--bind", "::", "--port", "6379"]
