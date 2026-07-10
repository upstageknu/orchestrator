#!/usr/bin/env bash
set -Eeuo pipefail

ROOT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

if [[ ! -x .venv/bin/workflow-orchestrator ]]; then
  echo "missing .venv; run 'make install' first" >&2
  exit 1
fi

API_BASE_URL="${ORCHESTRATOR_API_BASE_URL:-http://127.0.0.1:8000}"
if ! curl -fsS "${API_BASE_URL}/upstageknu2607/db/health" >/dev/null; then
  echo "FastAPI DB endpoint is not ready: ${API_BASE_URL}" >&2
  exit 1
fi

echo "Starting workflow orchestrator in ${ROOT_DIR}"
echo "Stop with Ctrl-C; warm and replica containers will be cleaned up."
exec .venv/bin/workflow-orchestrator --log-level "${LOG_LEVEL:-INFO}"
