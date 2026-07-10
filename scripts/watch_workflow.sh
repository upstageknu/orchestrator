#!/usr/bin/env bash
set -Eeuo pipefail

if [[ $# -gt 1 ]]; then
  echo "usage: $0 [REPORT_ID]" >&2
  exit 2
fi

REPORT_ID="${1:-}"
API_BASE_URL="${ORCHESTRATOR_API_BASE_URL:-http://127.0.0.1:8000}"
INTERVAL_SECONDS="${WATCH_INTERVAL_SECONDS:-2}"
WORKFLOWS_URL="${API_BASE_URL}/upstageknu2607/db/workflows"

while true; do
  if [[ -t 1 ]]; then
    printf '\033[2J\033[H'
  fi
  printf '%s  dispatch_mode=orchestrator\n\n' "$(date -u +'%Y-%m-%dT%H:%M:%SZ')"

  if [[ -n "$REPORT_ID" ]]; then
    report_ids=("$REPORT_ID")
  else
    list_response="$(curl -fsS "${WORKFLOWS_URL}?dispatch_mode=orchestrator&limit=200")"
    mapfile -t report_ids < <(jq -r '.workflows[].report_id' <<<"$list_response")
  fi

  if [[ ${#report_ids[@]} -eq 0 ]]; then
    echo "No orchestrator workflows found."
  else
    printf 'REPORT_ID\tWORKFLOW\tCURRENT_STAGE\tAGENT_JOBS\n'
    for report_id in "${report_ids[@]}"; do
      response="$(curl -fsS "${WORKFLOWS_URL}/${report_id}")"
      jq -r '
        . as $root
        | [
            $root.workflow.report_id,
            ($root.workflow.workflow_status // "UNKNOWN"),
            ([ $root.agent_jobs[] | select(.status == "RUNNING") | .agent_name ][0]
              // [ $root.agent_jobs[] | select(.status == "PENDING") | .agent_name ][0]
              // "-"),
            ([ $root.agent_jobs[] | "\(.agent_name):\(.status)" ] | join(" "))
          ]
        | @tsv
      ' <<<"$response"
    done | column -t -s $'\t'
  fi

  sleep "$INTERVAL_SECONDS"
done
