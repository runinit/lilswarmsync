# Build:  docker build -f deploy/swarm/Dockerfile -t lilsync-swarm:0.6.0-swarm.1 .
FROM rust:1.94-bookworm AS build
WORKDIR /src
COPY . .
RUN cargo build --release --locked

FROM debian:bookworm-slim
COPY --from=build /src/target/release/lilsync /usr/local/bin/lilsync
# Runs as root on purpose: only root can apply synced file ownership.
VOLUME ["/data"]
HEALTHCHECK --interval=30s --timeout=5s CMD test -S /data/.lil/control.sock
ENTRYPOINT ["lilsync"]
CMD ["watch", "/data", "--port", "7420"]
