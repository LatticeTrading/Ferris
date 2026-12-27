FROM rust:1.98.1-slim-bookworm AS builder

WORKDIR /app

# Dependencies take most of a build, ccxt above all. Built against an empty
# program, their layer is reused until a manifest or vendor/ changes. Images are
# built on the production host: three jobs leave one of its four cores free.
COPY Cargo.toml Cargo.lock ./
COPY vendor ./vendor
RUN mkdir src \
    && echo 'fn main() {}' > src/main.rs \
    && touch src/lib.rs \
    && cargo build --locked --release --bin ferris-market-data-backend -j 3 \
    && cargo clean --locked --release -p ferris-market-data-backend \
    && rm -r src

COPY src ./src

RUN cargo build --locked --release --bin ferris-market-data-backend -j 3

FROM debian:bookworm-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*

RUN useradd --create-home app

WORKDIR /app

COPY --from=builder /app/target/release/ferris-market-data-backend /usr/local/bin/ferris-market-data-backend

ENV HOST=0.0.0.0
ENV PORT=8787

EXPOSE 8787

USER app

CMD ["ferris-market-data-backend"]
