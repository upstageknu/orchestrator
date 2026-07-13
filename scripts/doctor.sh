#!/usr/bin/env bash
set -Eeuo pipefail

ROOT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
ENV_FILE="${ORCHESTRATOR_ENV_FILE:-${ROOT_DIR}/.env}"
failures=0

pass() { printf 'PASS  %s\n' "$1"; }
fail() { printf 'FAIL  %s\n' "$1" >&2; failures=$((failures + 1)); }

if [[ -f "$ENV_FILE" ]]; then
  # Parse the same simple KEY=VALUE format as the Python service without
  # executing values that contain spaces or shell metacharacters.
  eval "$(
    python3 - "$ENV_FILE" <<'PY'
import shlex
import sys

for raw in open(sys.argv[1], encoding="utf-8"):
    line = raw.strip()
    if not line or line.startswith("#") or "=" not in line:
        continue
    if line.startswith("export "):
        line = line[7:].strip()
    key, value = line.split("=", 1)
    key = key.strip()
    value = value.strip().strip("'\"")
    if key:
        print(f"export {key}={shlex.quote(value)}")
PY
  )"
  pass "environment file: $ENV_FILE"
else
  fail "missing environment file: $ENV_FILE"
fi

for command in curl git python3 psql; do
  if command -v "$command" >/dev/null 2>&1; then
    pass "command available: $command"
  else
    fail "missing command: $command"
  fi
done

docker_command="${ORCHESTRATOR_DOCKER_COMMAND:-sudo docker}"
read -r -a docker_parts <<<"$docker_command"
if [[ ${#docker_parts[@]} -gt 0 ]] && "${docker_parts[@]}" info >/dev/null 2>&1; then
  pass "Docker daemon reachable: $docker_command"
else
  fail "Docker daemon is not reachable with: $docker_command"
fi

api_base_url="${ORCHESTRATOR_API_BASE_URL:-http://127.0.0.1:8000}"
if curl -fsS --max-time 5 "${api_base_url%/}/api/health" >/dev/null; then
  pass "FastAPI health: ${api_base_url%/}/api/health"
else
  fail "FastAPI health failed: ${api_base_url%/}/api/health"
fi

database_url="${ORCHESTRATOR_WORKFLOW_DATABASE_URL:-${WORKFLOW_DATABASE_URL:-}}"
if [[ -z "$database_url" ]]; then
  fail "WORKFLOW_DATABASE_URL is not configured"
elif command -v psql >/dev/null 2>&1 && psql "$database_url" -X -Atqc \
  "SELECT bool_and(to_regclass(name) IS NOT NULL) FROM unnest(ARRAY['workflow_jobs','workflow_agent_jobs','workflow_events','agent_invocations']) AS name" \
  | grep -qx t; then
  pass "PostgreSQL workflow schema is ready"
else
  fail "PostgreSQL connection or required workflow schema check failed"
fi

key_count=0
[[ -n "${UPSTAGE_API_KEY:-}" ]] && key_count=$((key_count + 1))
for index in 2 3 4; do
  canonical="UPSTAGE_API_KEY_${index}"
  legacy="UPSTAGE_API_KEY${index}"
  if [[ -n "${!canonical:-${!legacy:-}}" ]]; then
    key_count=$((key_count + 1))
  fi
done
if ((key_count > 0)); then
  pass "non-empty Upstage key slots configured: $key_count"
else
  fail "no Upstage API key slot is configured"
fi

while IFS=$'\t' read -r agent_name repo_url; do
  if git ls-remote "$repo_url" HEAD >/dev/null 2>&1; then
    pass "private Git access: ${agent_name} (${repo_url})"
  else
    fail "cannot read Agent repository: ${agent_name} (${repo_url})"
  fi
done < <(
  python3 - "$ROOT_DIR/config/agents.toml" <<'PY'
import sys
import tomllib

with open(sys.argv[1], "rb") as file:
    config = tomllib.load(file)
for name, item in config["agents"].items():
    print(f"{name}\t{item['repo_url']}")
PY
)

if ((failures)); then
  printf '\nDoctor found %d problem(s).\n' "$failures" >&2
  exit 1
fi
printf '\nAll orchestrator prerequisites are ready.\n'
