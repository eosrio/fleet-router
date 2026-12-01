# Fleet Router — multi-stage build.
# aws-lc-rs (upstream wss://) needs the image's C compiler plus CMake.
# rs_abieos stays on its pure-Rust backend; libclang is not required.
# rust:1.100-trixie
FROM rust:1.100-trixie@sha256:e19840879045c951c905d0eaa9887f3439c62000e429963371b376bac8d38c31 AS builder
WORKDIR /build
RUN apt-get update && \
    apt-get install -y --no-install-recommends cmake && \
    rm -rf /var/lib/apt/lists/*
COPY . .
RUN cargo build --release --locked

# debian:trixie-slim
FROM debian:trixie-slim@sha256:8aa5a7bf5a1955bddbe7d74fcdd0b91ab30e74362a8b73af672b0481b35b44a0
RUN apt-get update && \
    apt-get install -y --no-install-recommends ca-certificates && \
    apt-get clean && rm -rf /var/lib/apt/lists/* && \
    useradd --system --uid 10001 --no-create-home --shell /usr/sbin/nologin fleet
COPY --from=builder /build/target/release/fleet-router /usr/local/bin/fleet-router
USER fleet
EXPOSE 17000
# Liveness probe: confirm the proxy port is accepting TCP connections.
# `fleet-router check` dials 127.0.0.1:17000, so the image does not need a shell.
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD ["fleet-router", "check"]
ENTRYPOINT ["fleet-router"]
