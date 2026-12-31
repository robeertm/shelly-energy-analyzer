# Shelly Energy Analyzer — container image
#
# One process does the whole job: it polls the Shellys over their local HTTP
# API, keeps the SQLite database, publishes to MQTT for Home Assistant and
# serves the Flask dashboard. Everything it owns lives under /data, which you
# mount — the image carries code, never state.
FROM python:3.12-slim

# Fresh base layer: the OS packages of the base image are upgraded on every
# build whose BASE_REFRESH value changes. The value comes from the build
# (CI date / week stamp), never fixed here; "none" keeps the cached layer.
ARG BASE_REFRESH=none
RUN echo "base refresh: ${BASE_REFRESH}" \
 && apt-get update \
 && DEBIAN_FRONTEND=noninteractive apt-get -y --no-install-recommends upgrade \
 && apt-get clean && rm -rf /var/lib/apt/lists/*

LABEL org.opencontainers.image.title="Shelly Energy Analyzer" \
      org.opencontainers.image.description="Polls Shelly meters, keeps the history, publishes to MQTT for Home Assistant and serves a live dashboard." \
      org.opencontainers.image.source="https://github.com/robeertm/shelly-energy-analyzer"

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    TZ=Europe/Berlin \
    SEA_PORT=8765 \
    TS_STATE_DIR=/data/tailscale \
    TS_HOSTNAME=shelly-energy-analyzer \
    SEA_CONTAINER=1

# 🔑 SEA_CONTAINER=1 IS HOW THE APP KNOWS IT IS THIS IMAGE (since 17.7.0).
# The code lives in site-packages and the container is replaced on every
# update, so the in-app updater is switched off here — a file swap inside the
# container would be gone with the next `docker compose up`. Updates come with
# a new image (`docker compose pull && docker compose up -d`, or Watchtower).
# A Home-Assistant add-on keeps its own path; see `io/config.update_channel()`.

# Build tools for wheels that may need compiling (numpy/pandas ship wheels, but
# pymodbus/reportlab/pillow occasionally need a compiler on slim images).
RUN apt-get update \
    && apt-get install -y --no-install-recommends build-essential curl ca-certificates tzdata \
    && rm -rf /var/lib/apt/lists/*

# ── Tailscale, carried in the image ─────────────────────────────────────────
# 🔑 WHY IN THE IMAGE AND NOT AS A SIDECAR
# This service used to live in a VM that was on the tailnet as
# `shelly-energy-analyzer`. Home Assistant, bookmarks and the dashboard all
# know that name. Carrying Tailscale inside means the container can take over
# the SAME identity — nothing that points at the old name has to be touched.
#
# 🔑 WHY IT WORKS WITHOUT PRIVILEGES — measured on this NAS, not hoped:
# `tailscaled --tun=userspace-networking` needs neither `NET_ADMIN` nor
# `/dev/net/tun`. The same construction already runs in the Postwache and
# DocuSort images on the same machine.
#
# 🔴 A PINNED VERSION NEVER MOVES BY ITSELF. The image is rebuilt on every
# push, but Tailscale stays on exactly this number. A build that pulls "the
# newest" is not repeatable and would let a bad release in silently.
ARG TARGETARCH
ARG TAILSCALE_VERSION=1.106.5
RUN set -eux; \
    curl -fsSL "https://pkgs.tailscale.com/stable/tailscale_${TAILSCALE_VERSION}_${TARGETARCH}.tgz" \
      -o /tmp/ts.tgz; \
    tar xzf /tmp/ts.tgz -C /tmp; \
    mv /tmp/tailscale_${TAILSCALE_VERSION}_${TARGETARCH}/tailscaled /usr/local/bin/; \
    mv /tmp/tailscale_${TAILSCALE_VERSION}_${TARGETARCH}/tailscale  /usr/local/bin/; \
    rm -rf /tmp/ts.tgz /tmp/tailscale_*; \
    tailscaled --version

WORKDIR /app
COPY . /app
RUN pip install .

# Licence and third-party notices travel with the image (see
# scripts/drittlizenzen.py, which writes THIRD-PARTY-NOTICES.md).
RUN mkdir -p /usr/share/doc/shelly-energy-analyzer \
    && cp LICENSE THIRD-PARTY-NOTICES.md /usr/share/doc/shelly-energy-analyzer/

COPY docker-entrypoint.sh /usr/local/bin/docker-entrypoint.sh
RUN chmod +x /usr/local/bin/docker-entrypoint.sh

# 🔴 THE WORKING DIRECTORY IS PART OF THE CONTRACT.
# `io/storage.py` resolves the database as `Path.cwd() / "data" / "energy.db"`.
# With /data as the working directory the history therefore lives at
# /data/data/energy.db — exactly the layout the migration writes.
VOLUME ["/data"]
WORKDIR /data
EXPOSE 8765

# 🔑 The check asks for the app manifest: it needs no database read and, unlike
# everything under /api/, no login when an access token is set.
HEALTHCHECK --interval=60s --timeout=5s --start-period=60s --retries=3 \
    CMD curl -fsS -o /dev/null http://127.0.0.1:8765/manifest.webmanifest || exit 1

ENTRYPOINT ["/usr/local/bin/docker-entrypoint.sh"]
