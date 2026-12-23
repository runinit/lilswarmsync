# Build:  docker build -f deploy/swarm/Dockerfile -t lilswarmsync:0.6.0 .
FROM rust:1.94-bookworm AS build
WORKDIR /src
COPY . .
RUN cargo build --release --locked

FROM debian:bookworm-slim
COPY --from=build /src/target/release/lilswarmsync /usr/local/bin/lilswarmsync
# Runs as root on purpose: only root can apply synced file ownership.
VOLUME ["/data"]
# The daemon answers ping as soon as it has loaded its index; the
# first full scan of /data then runs in the background. The start
# period only needs to cover process start and index load.
HEALTHCHECK --interval=30s --timeout=10s --start-period=60s --retries=3 \
    CMD ["lilswarmsync", "ping", "/data"]
ENTRYPOINT ["lilswarmsync"]
CMD ["watch", "/data", "--port", "7420"]
