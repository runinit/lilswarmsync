# Build:  docker build -f deploy/swarm/Dockerfile -t lilswarmsync:0.6.0 .
FROM rust:1.94-bookworm AS build
WORKDIR /src
COPY . .
RUN cargo build --release --locked

FROM debian:bookworm-slim
COPY --from=build /src/target/release/lilswarmsync /usr/local/bin/lilswarmsync
# Runs as root on purpose: only root can apply synced file ownership.
VOLUME ["/data"]
HEALTHCHECK --interval=30s --timeout=5s CMD test -S /data/.lil/control.sock
ENTRYPOINT ["lilswarmsync"]
CMD ["watch", "/data", "--port", "7420"]
