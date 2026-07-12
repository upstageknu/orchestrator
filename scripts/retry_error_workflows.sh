#!/usr/bin/env bash
set -Eeuo pipefail

PROJECT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
SOURCE_BATCH="${1:-EXP-20260711T142954Z-6FD92D}"
ARCHIVE="${2:-/home/ubuntu/bug-report-dataset_blind.zip}"
RETRY_BATCH="${3:-${SOURCE_BATCH}-RETRY-$(date -u +%Y%m%dT%H%M%SZ)}"
SOURCE_RESULTS="${PROJECT_DIR}/results/${SOURCE_BATCH}"
RESULT_DIR="${PROJECT_DIR}/results/${RETRY_BATCH}"
ENV_FILE="${EXPERIMENT_ENV_FILE:-/home/ubuntu/.env}"
API_BASE_URL="${ORCHESTRATOR_API_BASE_URL:-http://127.0.0.1:8000}"
POLL_SECONDS="${EXPERIMENT_POLL_SECONDS:-10}"
TIMEOUT_SECONDS="${EXPERIMENT_TIMEOUT_SECONDS:-7200}"

set -a
# shellcheck disable=SC1090
source "$ENV_FILE"
set +a
mkdir -p "$RESULT_DIR"
if [[ ! -f "${RESULT_DIR}/manifest.csv" ]]; then
  printf 'case_id,mode,original_report_id,retry_report_id\n' >"${RESULT_DIR}/manifest.csv"
fi

submit_mode() {
  local mode="$1"
  while IFS=, read -r case_id row_mode original_report_id _; do
    [[ "$case_id" == "case_id" || "$row_mode" != "$mode" ]] && continue
    if awk -F, -v case_id="$case_id" -v mode="$mode" 'NR > 1 && $1 == case_id && $2 == mode {found=1} END {exit !found}' "${RESULT_DIR}/manifest.csv"; then
      echo "already submitted mode=$mode case=$case_id"
      continue
    fi
    local number filename raw_text response retry_report_id
    number="${case_id#CASE-}"
    filename="case_${number}.txt"
    raw_text="$(unzip -p "$ARCHIVE" "$filename")"
    response="$(
      jq -n --arg raw_report_txt "$raw_text" --arg batch_id "$RETRY_BATCH" --arg source_batch "$SOURCE_BATCH" --arg case_id "$case_id" --arg mode "$mode" --arg original_report_id "$original_report_id" '{
          create_agent_jobs: true,
          metadata: {
            source: "vector-drop-error-retry",
            dispatch_mode: "orchestrator",
            experiment_batch_id: $batch_id,
            retry_source_batch_id: $source_batch,
            retry_of_report_id: $original_report_id,
            experiment_case_id: $case_id,
            experiment_mode: $mode,
            semantic_threshold: 0.70
          },
          workflow: {input: {raw_report_txt: $raw_report_txt}}
        }' |
        curl -fsS -X POST -H 'Content-Type: application/json' --data-binary @- "${API_BASE_URL}/upstageknu2607/db/workflows"
    )"
    retry_report_id="$(jq -er '.workflow.report_id' <<<"$response")"
    printf '%s,%s,%s,%s\n' "$case_id" "$mode" "$original_report_id" "$retry_report_id" >>"${RESULT_DIR}/manifest.csv"
    echo "submitted mode=$mode case=$case_id report_id=$retry_report_id"
  done < <(awk -F, 'NR == 1 || $7 == "ERROR"' "${SOURCE_RESULTS}/scored_workflows.csv")
}

wait_mode() {
  local mode="$1" expected started counts total terminal
  expected="$(awk -F, -v mode="$mode" 'NR > 1 && $2 == mode {n++} END {print n+0}' "${RESULT_DIR}/manifest.csv")"
  started="$(date +%s)"
  while true; do
    counts="$(
      psql "$WORKFLOW_DATABASE_URL" -X -At -F '|' -v ON_ERROR_STOP=1 -v batch="$RETRY_BATCH" -v mode="$mode" -c "
          SELECT count(*),
                 count(*) FILTER (
                   WHERE NOT EXISTS (
                     SELECT 1 FROM workflow_agent_jobs j
                     WHERE j.report_id=w.report_id AND j.status IN ('PENDING','RUNNING')
                   )
                 )
          FROM workflow_jobs w
          WHERE w.metadata->>'experiment_batch_id'='$RETRY_BATCH'
            AND w.metadata->>'experiment_mode'='$mode';
        "
    )"
    IFS='|' read -r total terminal <<<"$counts"
    echo "[$(date -u +%FT%TZ)] mode=$mode total=$total terminal=$terminal expected=$expected"
    [[ "$total" -eq "$expected" && "$terminal" -eq "$expected" ]] && return
    (( $(date +%s) - started < TIMEOUT_SECONDS )) || return 1
    sleep "$POLL_SECONDS"
  done
}

write_results() {
  psql "$WORKFLOW_DATABASE_URL" -X --csv -v ON_ERROR_STOP=1 -v batch="$RETRY_BATCH" -c "
      SELECT w.metadata->>'experiment_case_id' AS case_id,
             w.metadata->>'experiment_mode' AS mode,
             w.metadata->>'retry_of_report_id' AS original_report_id,
             w.report_id AS retry_report_id,
             w.workflow_status,
             d.status AS debate_status,
             CASE WHEN d.status='SUCCEEDED' THEN 'PASS'
                  WHEN w.workflow_status='DROPPED' THEN 'DROP'
                  ELSE 'ERROR' END AS retry_prediction,
             extract(epoch FROM (coalesce(w.completed_at,now())-w.created_at))::numeric(12,3)
               AS elapsed_seconds
      FROM workflow_jobs w
      LEFT JOIN workflow_agent_jobs d
        ON d.report_id=w.report_id AND d.agent_name='debate'
      WHERE w.metadata->>'experiment_batch_id'='$RETRY_BATCH'
      ORDER BY mode, case_id;
    " >"${RESULT_DIR}/retry_results.csv"
}

for mode in vector_drop_on vector_drop_off; do
  submit_mode "$mode"
  wait_mode "$mode"
done
write_results
echo "retry_batch=$RETRY_BATCH"
echo "results=${RESULT_DIR}/retry_results.csv"
