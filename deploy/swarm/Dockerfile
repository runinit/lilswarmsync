# Build:  docker build -f deploy/swarm/Dockerfile -t lilswarmsync:0.6.0 .
FROM rust:1.94-bookworm AS build
WORKDIR /src
COPY . .
RUN cargo build --release --locked

FROM debian:bookworm-slim
COPY --from=build /src/target/release/lilswarmsync /usr/local/bin/lilswarmsync
# Runs as root on purpose: only root can apply synced file ownership.
VOLUME ["/data"]
# Until C4 lands, the control socket appears only after the first full
# scan of /data, so first boot on a pre-filled volume is deaf while it
# hashes. Raise --start-period further if a cold scan outlasts 15m.
HEALTHCHECK --interval=30s --timeout=10s --start-period=15m --retries=3 \
    CMD ["lilswarmsync", "ping", "/data"]
ENTRYPOINT ["lilswarmsync"]
CMD ["watch", "/data", "--port", "7420"]
