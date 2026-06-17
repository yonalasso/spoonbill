#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

NATS_URL="${NATS_URL:-nats://localhost:4222}"
HEALTH_URL="${NATS_HEALTH_URL:-http://localhost:8222/healthz}"

PROVISION="${PROVISION:-auto}"
CONTAINER=spoonbill-nats-test
provisioned=0

ensure_nats() {
  if curl -fsS "$HEALTH_URL" >/dev/null 2>&1; then
    return 0
  fi
  if [ "$PROVISION" = "no" ]; then
    echo "no NATS at $HEALTH_URL (PROVISION=no)" >&2
    exit 1
  fi
  if ! command -v docker >/dev/null 2>&1; then
    echo "no docker available to provision NATS" >&2
    exit 1
  fi
  docker rm -f "$CONTAINER" >/dev/null 2>&1 || true
  docker run -d --name "$CONTAINER" -p 4222:4222 -p 8222:8222 nats:2.10-alpine -js -m 8222 >/dev/null
  provisioned=1
  for _ in $(seq 1 30); do
    curl -fsS "$HEALTH_URL" >/dev/null 2>&1 && return 0
    sleep 0.5
  done
  echo "NATS did not become healthy" >&2
  exit 1
}

cleanup() {
  if [ "$provisioned" = "1" ]; then
    docker rm -f "$CONTAINER" >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

ensure_nats

if [ ! -d .venv ]; then
  uv venv --python 3.11
fi
uv pip install --python .venv/bin/python cloudpickle fsspec pytest nats-py >/dev/null

NATS_URL="$NATS_URL" PYTHONPATH=. .venv/bin/pytest tests/nats_test.py -v
