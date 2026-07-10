#!/usr/bin/env bash
set -Eeuo pipefail

if [[ $# -ne 1 ]]; then
  echo "usage: $0 REPORT_ID" >&2
  exit 2
fi

REPORT_ID="$1"
API_BASE_URL="${ORCHESTRATOR_API_BASE_URL:-http://127.0.0.1:8000}"
INTERVAL_SECONDS="${WATCH_INTERVAL_SECONDS:-2}"
URL="${API_BASE_URL}/upstageknu2607/db/workflows/${REPORT_ID}"

while true; do
  response="$(curl -fsS "$URL")"
  workflow_status="$(jq -r '.workflow.workflow_status // "UNKNOWN"' <<<"$response")"

  if [[ -t 1 ]]; then
    printf '\033[2J\033[H'
  fi
  printf '%s  report=%s  workflow=%s\n\n' "$(date -u +'%Y-%m-%dT%H:%M:%SZ')" "$REPORT_ID" "$workflow_status"
  jq -r '
    .agent_jobs[]
    | [
        .agent_name,
        .status,
        (.duration_ms // "-"),
        (.result_message // "-")
      ]
    | @tsv
  ' <<<"$response" | column -t -s $'\t'

  case "$workflow_status" in
    COMPLETED|FAILED|CANCELLED)
      exit 0
      ;;
  esac
  sleep "$INTERVAL_SECONDS"
done
