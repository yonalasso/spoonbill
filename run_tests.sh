#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

PG_URL_DEFAULT="postgresql://spoonbill:spoonbill@localhost:5432/spoonbill"
PG_URL="${PG_URL:-$PG_URL_DEFAULT}"

PROVISION="${PROVISION:-auto}"
CONTAINER=spoonbill-postgres-test
provisioned=0

ensure_pg() {
  if .venv/bin/python -c "import psycopg, os; psycopg.connect(os.environ['PG_URL'], connect_timeout=2).close()" 2>/dev/null; then
    return 0
  fi
  if [ "$PROVISION" = "no" ]; then
    echo "no Postgres at $PG_URL (PROVISION=no)" >&2
    exit 1
  fi
  if ! command -v docker >/dev/null 2>&1; then
    echo "no docker available to provision Postgres" >&2
    exit 1
  fi
  docker rm -f "$CONTAINER" >/dev/null 2>&1 || true
  docker run -d --name "$CONTAINER" \
    -e POSTGRES_USER=spoonbill \
    -e POSTGRES_PASSWORD=spoonbill \
    -e POSTGRES_DB=spoonbill \
    -p 5432:5432 \
    postgres:16-alpine >/dev/null
  provisioned=1
  for _ in $(seq 1 60); do
    .venv/bin/python -c "import psycopg, os; psycopg.connect(os.environ['PG_URL'], connect_timeout=1).close()" 2>/dev/null && return 0
    sleep 0.5
  done
  echo "Postgres did not become ready" >&2
  exit 1
}

cleanup() {
  if [ "$provisioned" = "1" ]; then
    docker rm -f "$CONTAINER" >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

if [ ! -d .venv ]; then
  uv venv --python 3.11
fi
uv pip install --python .venv/bin/python cloudpickle fsspec pytest "psycopg[binary]" >/dev/null

PG_URL="$PG_URL" ensure_pg

PG_URL="$PG_URL" PYTHONPATH=. .venv/bin/pytest tests/postgres_test.py -v
