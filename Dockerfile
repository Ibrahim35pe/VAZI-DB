# Vazi DB server image — UNBUILT on the build machine (no Docker
# daemon there); the CI docker job (.github/workflows/ci.yml) is the
# first real build. The exact entrypoint/env below were proven
# natively with the release binaries (see docs/CI.md).
#
# VZP/1 on 7654, HTTP REST/WebSocket (+ /studio, /portal) on 7655.
# First run requires VAZI_ADMIN_PASSWORD (fail-closed otherwise:
# the server refuses to start with no users and no admin password).
#
# TLS is supported (rustls, Phase B) — the old "TLS planned" note was
# stale. Enable with VAZI_TLS_CERT + VAZI_TLS_KEY (PEM paths inside
# the container, e.g. mounted read-only) or VAZI_TLS_SELF_SIGNED=true
# (dev cert generated in /data/tls, clients must pin it), and
# VAZI_TLS_REQUIRE=true to refuse plaintext.
#
# Plaintext policy (Hardening Phase 1): the server refuses a
# non-loopback plaintext bind by default. A container must bind
# 0.0.0.0 for Docker port publishing to reach it (publishing to a
# loopback-only container listener does not work), so this image
# sets VAZI_ALLOW_INSECURE_PLAINTEXT_REMOTE=1 explicitly below.
# That override is scoped to this container image only; the server
# still logs a loud SECURITY WARNING on every plaintext start.
# The container network namespace + the operator's port-publishing
# choice are the boundary: publish to host loopback only
# (-p 127.0.0.1:7655:7655, as docker-compose.yml does), put a
# TLS-terminating proxy in front, or configure TLS above before
# exposing the ports beyond a trusted private network. With TLS
# configured the override is inert (no warning, no plaintext).
#
# Config is env-driven (vazi-server reads VAZI_*; see
# crates/vazi-server/src/lib.rs apply_env): VAZI_HOST, VAZI_PORT,
# VAZI_HTTP_PORT (or "off"), VAZI_PG_PORT (opt-in PG-wire),
# VAZI_DATA_DIR, VAZI_DATABASE, VAZI_ADMIN_USER,
# VAZI_ADMIN_PASSWORD, VAZI_ENCRYPTION_PASSPHRASE,
# VAZI_TLS_CERT/KEY/SELF_SIGNED/REQUIRE, VAZI_RATE_LIMIT_PER_MINUTE.

# ---- build stage (pinned major versions; bump deliberately) ----
FROM rust:1-slim-bookworm AS build
# The slim Rust image ships no C toolchain, but linking the binaries
# and building the `ring` crate (rustls crypto) both need cc; the
# first CI docker build failed on exactly that. perl is ring's
# build-script requirement on some targets.
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        build-essential pkg-config perl \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY . .
# Cache mounts keep rebuilds fast; binaries are copied out in the same
# RUN because cache-mounted /src/target is not part of the layer.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p vazi-cli -p vazi-server \
    && mkdir -p /out \
    && cp target/release/vazi target/release/vazi-server /out/

# ---- runtime stage ----
FROM debian:12-slim
# curl is only for the HEALTHCHECK; ca-certificates for completeness.
RUN apt-get update \
    && apt-get install -y --no-install-recommends curl ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system --gid 10001 vazi \
    && useradd --system --uid 10001 --gid vazi --home /data \
        --shell /usr/sbin/nologin vazi \
    && mkdir -p /data \
    && chown vazi:vazi /data
COPY --from=build /out/vazi /usr/local/bin/vazi
COPY --from=build /out/vazi-server /usr/local/bin/vazi-server
COPY LICENSE /usr/share/doc/vazi-db/LICENSE

ENV VAZI_HOST=0.0.0.0 \
    VAZI_PORT=7654 \
    VAZI_HTTP_PORT=7655 \
    VAZI_DATA_DIR=/data \
    VAZI_ALLOW_INSECURE_PLAINTEXT_REMOTE=1
USER vazi
VOLUME ["/data"]
EXPOSE 7654 7655
# /v1/health is public (no auth). With TLS on, the HTTP listener is
# HTTPS; -k is used only for this loopback health probe (self-signed
# dev certs), never for real client traffic.
HEALTHCHECK --interval=15s --timeout=5s --start-period=20s --retries=3 \
    CMD if [ -n "$VAZI_TLS_CERT" ] || [ "$VAZI_TLS_SELF_SIGNED" = "true" ]; then \
        curl -kfsS "https://127.0.0.1:${VAZI_HTTP_PORT:-7655}/v1/health"; \
    else \
        curl -fsS "http://127.0.0.1:${VAZI_HTTP_PORT:-7655}/v1/health"; \
    fi
ENTRYPOINT ["vazi-server"]
