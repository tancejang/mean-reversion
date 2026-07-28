FROM rust:1.82 as builder
WORKDIR /app
COPY . .
RUN cargo build --release -p app

FROM debian:bookworm-slim
RUN useradd -m runner
WORKDIR /app
RUN mkdir -p /app/bin /data/parquet && chown -R runner:runner /app /data
COPY --from=builder /app/target/release/app /app/bin/mean-reversion
USER runner
ENTRYPOINT ["/app/bin/mean-reversion"]
