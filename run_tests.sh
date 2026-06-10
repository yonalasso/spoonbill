#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

docker compose -f docker-compose.test.yml up -d --wait

cleanup() { docker compose -f docker-compose.test.yml down -v >/dev/null 2>&1 || true; }
trap cleanup EXIT

if [ ! -d .venv ]; then
  uv venv --python 3.11
fi

uv pip install --python .venv/bin/python cloudpickle fsspec pytest "psycopg[binary]" >/dev/null

PYTHONPATH=. .venv/bin/pytest tests/postgres_test.py -v
