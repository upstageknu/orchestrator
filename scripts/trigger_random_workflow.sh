#!/usr/bin/env bash
set -Eeuo pipefail

ROOT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)"
ENV_FILE="${TEMP_WORKFLOW_ENV_FILE:-${ROOT_DIR}/.env}"
API_BASE_URL="${ORCHESTRATOR_API_BASE_URL:-http://127.0.0.1:8000}"

if [[ ! -f "$ENV_FILE" ]]; then
  echo "missing env file: $ENV_FILE" >&2
  exit 1
fi

token="$(sed -n 's/^TEMP_WORKFLOW_TRIGGER_TOKEN=//p' "$ENV_FILE")"
if [[ -z "$token" ]]; then
  echo "TEMP_WORKFLOW_TRIGGER_TOKEN is missing in $ENV_FILE" >&2
  exit 1
fi

curl -fsS \
  -X POST \
  -H "X-Temp-Trigger-Token: ${token}" \
  "${API_BASE_URL}/upstageknu2607/db/workflows/temp/random" \
  | jq '{
      selected_case,
      report_id: .workflow.report_id,
      workflow_status: .workflow.workflow_status
    }'
