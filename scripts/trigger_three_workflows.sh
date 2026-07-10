#!/usr/bin/env bash
set -Eeuo pipefail

API_BASE_URL="${ORCHESTRATOR_API_BASE_URL:-http://127.0.0.1:8000}"
SAMPLE_BASE_URL="${TEMP_WORKFLOW_SAMPLE_BASE_URL:-https://api.mingyo.kim/upstageknu2607/db/workflows}"
SAMPLE_IDS=(RPT-CURL-0001 RPT-CURL-0002 RPT-CURL-0003)
RESULT_DIR="$(mktemp -d)"
trap 'rm -rf -- "$RESULT_DIR"' EXIT

mapfile -t shuffled_ids < <(printf '%s\n' "${SAMPLE_IDS[@]}" | shuf)

submit_case() {
  local source_report_id="$1"
  local result_file="$2"
  local report_text

  report_text="$(
    curl -fsS "${SAMPLE_BASE_URL}/${source_report_id}" |
      jq -er '.workflow.input.raw_report_txt // .input.raw_report_txt | select(type == "string" and length > 0)'
  )"

  jq -n --arg raw_report_txt "$report_text" '{raw_report_txt: $raw_report_txt}' |
    curl -fsS \
      -X POST \
      -H 'Content-Type: application/json' \
      --data-binary @- \
      "${API_BASE_URL}/upstageknu2607/reports" >"$result_file"
}

pids=()
for index in "${!shuffled_ids[@]}"; do
  source_report_id="${shuffled_ids[$index]}"
  result_file="${RESULT_DIR}/${index}.json"
  submit_case "$source_report_id" "$result_file" &
  pids+=("$!")
done

failed=0
for pid in "${pids[@]}"; do
  if ! wait "$pid"; then
    failed=1
  fi
done

if ((failed)); then
  echo "one or more workflow submissions failed" >&2
  exit 1
fi

for index in "${!shuffled_ids[@]}"; do
  jq --arg selected_case "${shuffled_ids[$index]}" '{
    selected_case: $selected_case,
    report_id,
    workflow_status
  }' "${RESULT_DIR}/${index}.json"
done
