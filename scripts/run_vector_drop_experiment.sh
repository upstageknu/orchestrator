#!/usr/bin/env bash
set -Eeuo pipefail

PROJECT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
HOME_DIR="$(cd -- "${PROJECT_DIR}/.." && pwd)"
ARCHIVE="${1:-${HOME_DIR}/server_raw_inputs_100.zip}"
BATCH_ID="${2:-EXP-$(date -u +%Y%m%dT%H%M%SZ)-$(openssl rand -hex 3 | tr '[:lower:]' '[:upper:]')}"
ENV_FILE="${EXPERIMENT_ENV_FILE:-${HOME_DIR}/.env}"
API_BASE_URL="${ORCHESTRATOR_API_BASE_URL:-http://127.0.0.1:8000}"
POLL_SECONDS="${EXPERIMENT_POLL_SECONDS:-10}"
TIMEOUT_SECONDS="${EXPERIMENT_TIMEOUT_SECONDS:-14400}"
RESULT_DIR="${PROJECT_DIR}/results/${BATCH_ID}"
MANIFEST="${RESULT_DIR}/manifest.csv"

if [[ ! -f "$ARCHIVE" ]]; then
  echo "missing input archive: $ARCHIVE" >&2
  exit 1
fi
if [[ ! -f "$ENV_FILE" ]]; then
  echo "missing env file: $ENV_FILE" >&2
  exit 1
fi
for command in curl jq unzip psql openssl; do
  if ! command -v "$command" >/dev/null 2>&1; then
    echo "missing required command: $command" >&2
    exit 1
  fi
done

set -a
# shellcheck disable=SC1090
source "$ENV_FILE"
set +a
if [[ -z "${WORKFLOW_DATABASE_URL:-}" ]]; then
  echo "WORKFLOW_DATABASE_URL is missing in $ENV_FILE" >&2
  exit 1
fi

mapfile -t input_files < <(unzip -Z1 "$ARCHIVE" | LC_ALL=C sort)
if [[ "${#input_files[@]}" -ne 100 ]]; then
  echo "expected exactly 100 files, found ${#input_files[@]}" >&2
  exit 1
fi

read_input() {
  local input_file="$1"
  if [[ "$input_file" == *.json ]]; then
    unzip -p "$ARCHIVE" "$input_file" | jq -er '.raw_input_text'
  else
    unzip -p "$ARCHIVE" "$input_file"
  fi
}

for input_file in "${input_files[@]}"; do
  if [[ "$input_file" != *.json && "$input_file" != *.txt ]]; then
    echo "unsupported input file: $input_file" >&2
    exit 1
  fi
  if [[ -z "$(read_input "$input_file")" ]]; then
    echo "empty input text in $input_file" >&2
    exit 1
  fi
done

mkdir -p "$RESULT_DIR"
printf 'case_id,mode,report_id\n' >"$MANIFEST"
printf '%s\n' "$BATCH_ID" >"${RESULT_DIR}/batch_id.txt"

sql_literal() {
  local value="$1"
  printf "'%s'" "${value//\'/\'\'}"
}

status_counts() {
  local mode="$1"
  psql "$WORKFLOW_DATABASE_URL" -X -A -t -F '|' -v ON_ERROR_STOP=1 -c "
    SELECT
      count(*),
      count(*) FILTER (WHERE NOT EXISTS (
        SELECT 1 FROM workflow_agent_jobs pending_job
        WHERE pending_job.report_id = workflow_jobs.report_id
          AND pending_job.status NOT IN ('SUCCEEDED','FAILED','SKIPPED','CANCELLED')
      )),
      count(*) FILTER (WHERE EXISTS (
        SELECT 1 FROM workflow_agent_jobs final_job
        WHERE final_job.report_id = workflow_jobs.report_id
          AND final_job.agent_name = 'final_audit'
          AND final_job.status = 'SUCCEEDED'
      )),
      count(*) FILTER (WHERE workflow_status = 'DROPPED'),
      count(*) FILTER (WHERE EXISTS (
        SELECT 1 FROM workflow_agent_jobs failed_job
        WHERE failed_job.report_id = workflow_jobs.report_id
          AND failed_job.status = 'FAILED'
      ))
    FROM workflow_jobs
    WHERE metadata ->> 'experiment_batch_id' = $(sql_literal "$BATCH_ID")
      AND metadata ->> 'experiment_mode' = $(sql_literal "$mode");
  "
}

submit_round() {
  local mode="$1"
  echo "[$(date -u +%FT%TZ)] submitting mode=$mode batch=$BATCH_ID"

  for index in "${!input_files[@]}"; do
    local case_number=$((index + 1))
    local case_id
    local raw_text
    local response
    local report_id
    printf -v case_id 'CASE-%03d' "$case_number"
    raw_text="$(read_input "${input_files[$index]}")"
    response="$(
      jq -n \
        --arg raw_report_txt "$raw_text" \
        --arg batch_id "$BATCH_ID" \
        --arg case_id "$case_id" \
        --arg mode "$mode" \
        '{
          create_agent_jobs: true,
          metadata: {
            source: "vector-drop-experiment",
            dispatch_mode: "orchestrator",
            experiment_batch_id: $batch_id,
            experiment_case_id: $case_id,
            experiment_mode: $mode,
            semantic_threshold: 0.70
          },
          workflow: {input: {raw_report_txt: $raw_report_txt}}
        }' |
        curl -fsS \
          -X POST \
          -H 'Content-Type: application/json' \
          --data-binary @- \
          "${API_BASE_URL}/upstageknu2607/db/workflows"
    )"
    report_id="$(jq -er '.workflow.report_id' <<<"$response")"
    printf '%s,%s,%s\n' "$case_id" "$mode" "$report_id" >>"$MANIFEST"
  done
}

wait_for_round() {
  local mode="$1"
  local started_at
  local counts
  local total terminal completed dropped failed
  started_at="$(date +%s)"

  while true; do
    counts="$(status_counts "$mode")"
    IFS='|' read -r total terminal completed dropped failed <<<"$counts"
    echo "[$(date -u +%FT%TZ)] mode=$mode total=$total terminal=$terminal completed=$completed dropped=$dropped failed=$failed"
    if [[ "$total" -eq 100 && "$terminal" -eq 100 ]]; then
      return
    fi
    if (( $(date +%s) - started_at >= TIMEOUT_SECONDS )); then
      echo "timeout waiting for mode=$mode after ${TIMEOUT_SECONDS}s" >&2
      exit 1
    fi
    sleep "$POLL_SECONDS"
  done
}

write_results() {
  psql "$WORKFLOW_DATABASE_URL" -X --csv -v ON_ERROR_STOP=1 -c "
    WITH experiment AS (
      SELECT
        workflow.report_id,
        workflow.metadata ->> 'experiment_case_id' AS case_id,
        workflow.metadata ->> 'experiment_mode' AS mode,
        workflow.workflow_status,
        debate.status AS debate_status,
        extract(epoch FROM (coalesce(workflow.completed_at, now()) - workflow.created_at)) AS elapsed_seconds,
        (
          SELECT max((match ->> 'semantic_similarity')::double precision)
          FROM jsonb_array_elements(
            coalesce(
              dedup.output #> '{raw_dedup_response,agent_results,dedup,matches}',
              '[]'::jsonb
            )
          ) AS match
          WHERE jsonb_typeof(match -> 'semantic_similarity') = 'number'
        ) AS best_semantic_similarity
      FROM workflow_jobs AS workflow
      LEFT JOIN workflow_agent_jobs AS debate
        ON debate.report_id = workflow.report_id
       AND debate.agent_name = 'debate'
      LEFT JOIN workflow_agent_jobs AS dedup
        ON dedup.report_id = workflow.report_id
       AND dedup.agent_name = 'dedup'
      WHERE workflow.metadata ->> 'experiment_batch_id' = $(sql_literal "$BATCH_ID")
    )
    SELECT
      case_id,
      mode,
      report_id,
      workflow_status,
      debate_status,
      CASE
        WHEN debate_status = 'SUCCEEDED' THEN 'PASS'
        WHEN workflow_status = 'DROPPED' THEN 'DROP'
        ELSE 'ERROR'
      END AS prediction,
      round(best_semantic_similarity::numeric, 6) AS best_semantic_similarity,
      round(elapsed_seconds::numeric, 3) AS elapsed_seconds
    FROM experiment
    ORDER BY case_id, mode;
  " >"${RESULT_DIR}/workflow_details.csv"

  psql "$WORKFLOW_DATABASE_URL" -X --csv -v ON_ERROR_STOP=1 -c "
    WITH predictions AS (
      SELECT
        workflow.metadata ->> 'experiment_case_id' AS case_id,
        workflow.metadata ->> 'experiment_mode' AS mode,
        CASE
          WHEN debate.status = 'SUCCEEDED' THEN 'PASS'
          WHEN workflow.workflow_status = 'DROPPED' THEN 'DROP'
          ELSE 'ERROR'
        END AS prediction,
        (
          SELECT max((match ->> 'semantic_similarity')::double precision)
          FROM jsonb_array_elements(
            coalesce(
              dedup.output #> '{raw_dedup_response,agent_results,dedup,matches}',
              '[]'::jsonb
            )
          ) AS match
          WHERE jsonb_typeof(match -> 'semantic_similarity') = 'number'
        ) AS similarity
      FROM workflow_jobs AS workflow
      LEFT JOIN workflow_agent_jobs AS debate
        ON debate.report_id = workflow.report_id
       AND debate.agent_name = 'debate'
      LEFT JOIN workflow_agent_jobs AS dedup
        ON dedup.report_id = workflow.report_id
       AND dedup.agent_name = 'dedup'
      WHERE workflow.metadata ->> 'experiment_batch_id' = $(sql_literal "$BATCH_ID")
    )
    SELECT
      case_id,
      max(prediction) FILTER (WHERE mode = 'vector_drop_on') AS vector_drop_on,
      max(prediction) FILTER (WHERE mode = 'vector_drop_off') AS vector_drop_off,
      round(max(similarity) FILTER (WHERE mode = 'vector_drop_on')::numeric, 6) AS best_semantic_similarity
    FROM predictions
    GROUP BY case_id
    ORDER BY case_id;
  " >"${RESULT_DIR}/predictions.csv"

  {
    echo 'case_id,ground_truth'
    for index in "${!input_files[@]}"; do
      printf 'CASE-%03d,\n' "$((index + 1))"
    done
  } >"${RESULT_DIR}/ground_truth_template.csv"
}

for mode in vector_drop_on vector_drop_off; do
  submit_round "$mode"
  wait_for_round "$mode"
done

write_results
echo "experiment complete: $RESULT_DIR"
