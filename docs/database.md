# Database contract

This document records the PostgreSQL contract required by the orchestrator.
It is an operational reference, not an executable migration. The application
that owns PostgreSQL must keep versioned schema migrations separately.

Do not commit database volumes, production dumps, report contents, credentials,
or API keys to Git. If a sanitized dump is needed for tests, remove report text,
Agent payloads, headers, tokens, and identifying metadata first.

## Core relationships

```text
workflow_jobs (one row per report)
  ├── workflow_agent_jobs (one row per Agent attempt)
  │     ├── workflow_events (optional agent_job_id)
  │     └── agent_invocations (optional agent_job_id)
  ├── workflow_events
  └── agent_invocations
```

`report_id` is the workflow identity and primary key of `workflow_jobs`.
Deleting a workflow cascades to its jobs, events, and invocations. Deleting an
Agent job does not delete its events or invocations; their `agent_job_id` is set
to `NULL` so the audit trail remains attached to the report.

## `workflow_jobs`

Stores the durable state and common JSON document for one submitted report.

| Column | Purpose |
|---|---|
| `report_id TEXT PRIMARY KEY` | Stable public workflow identifier |
| `workflow_status TEXT` | Current workflow-level state |
| `raw_report_txt TEXT` | Original user report |
| `raw_report_sha256 TEXT` | Optional content fingerprint |
| `workflow JSONB` | Common input, Agent results, and workflow status document |
| `metadata JSONB` | Optional source and experiment metadata |
| `created_at`, `updated_at` | Lifecycle timestamps |
| `completed_at` | Terminal timestamp, otherwise `NULL` |

The common JSON document is shared by all Agents. Agent results are stored
under `workflow.agent_results`, while the relational `workflow_status` column
is used for efficient listing and monitoring. Writers must update both forms
consistently when changing the workflow state.

Important indexes cover `workflow_status`, newest-first `created_at`, optional
`raw_report_sha256`, and GIN queries over `workflow`.

## `workflow_agent_jobs`

Represents an independently claimable pipeline stage. A normal workflow has
one row for each stage:

```text
filter -> parser -> fact_check -> dedup -> debate -> final_audit
```

| Column group | Columns and purpose |
|---|---|
| Identity | `id`, `report_id`, `agent_name`, `attempt` |
| State | `status`, `queued_at`, `started_at`, `completed_at`, `duration_ms` |
| Data | `input JSONB`, `output JSONB`, nullable `error JSONB` |
| Trace | `trace_id`, `request_id`, `run_order` |
| Result | `http_status`, `result_code`, `result_message` |
| Model audit | `model`, `prompt_version`, `token_usage JSONB` |
| Retry audit | `retry_count` |

`(report_id, agent_name, attempt)` is unique. `attempt` starts at 1 and
`retry_count` cannot be negative. The current orchestrator does not retry a
failed job automatically.

Allowed job states are:

```text
PENDING, RUNNING, RETRYING, SUCCEEDED, FAILED, SKIPPED, CANCELLED
```

The orchestrator atomically changes an eligible job from `PENDING` to
`RUNNING`. A successful callback ends it as `SUCCEEDED`; an invocation error
ends it as `FAILED`. Policy decisions and failed dependencies may mark later
stages `SKIPPED`. Operational retirement uses `CANCELLED`.

Indexes support pending-queue order, status scans, Agent/status filtering,
report lookup, and optional trace/request lookup.

## `workflow_events`

Stores the ordered operational timeline for dashboards and diagnosis.

| Column | Purpose |
|---|---|
| `id BIGINT PRIMARY KEY` | Event identity |
| `report_id` | Owning workflow |
| `agent_job_id` | Optional exact stage execution |
| `agent_name` | Optional Agent name |
| `source` | Event producer, such as API, Agent, or orchestrator |
| `level` | `DEBUG`, `INFO`, `WARNING`, or `ERROR` |
| `event_type` | Stable machine-readable event name |
| `message` | Human-readable summary |
| `payload JSONB` | Structured event details and timings |
| `trace_id`, `request_id` | Cross-service correlation |
| `created_at` | Event time |

Events are append-only audit records. Consumers should order them by
`created_at`, using `id` as a deterministic tie-breaker.

## `agent_invocations`

Stores the HTTP-level request and response audit for an Agent invocation.

| Column group | Columns and purpose |
|---|---|
| Identity | `id`, `report_id`, optional `agent_job_id`, `agent_name` |
| Request | `method`, `endpoint_url`, `request_payload`, `request_headers` |
| Response | `http_status`, `result_code`, `result_message`, `response_payload` |
| Outcome | `status`, `error_message`, `retry_count`, `timeout_seconds` |
| Timing | `started_at`, `finished_at`, `duration_ms`, `created_at` |
| Trace/model | `trace_id`, `request_id`, `token_usage JSONB` |

Allowed invocation states are:

```text
STARTED, SUCCEEDED, FAILED, TIMEOUT, ERROR
```

Sensitive authorization headers must never be persisted. Store only headers
needed for diagnosis, and redact secrets before writing `request_headers` or
payload fields.

## Workflow lifecycle

The exact intermediate workflow status can follow the most recently completed
stage, while terminal states are stable:

```text
QUEUED/RUNNING
  -> stage-specific intermediate states
  -> COMPLETED | DROPPED | FAILED | CANCELLED
```

- `filter` and `parser` must succeed before downstream execution.
- A filter confidence below `0.6` changes the workflow to `DROPPED`.
- Fact-check policy can also change the workflow to `DROPPED`; remaining
  ordinary stages become `SKIPPED`, but `final_audit` still runs. A successful
  audit preserves `DROPPED`; an audit execution failure changes it to `FAILED`.
- From `fact_check` onward, a failed stage does not prevent the next eligible
  stage from running.
- A failed `final_audit` makes the workflow `FAILED`.
- There is no automatic retry.

## Concurrency and ownership

Queue claims must occur inside a transaction with row locking equivalent to
`FOR UPDATE SKIP LOCKED`. The service also holds a PostgreSQL advisory lock so
only one orchestrator process manages a database at a time. The configured
global active-job limit is enforced from `workflow_agent_jobs.status`.

## Backup and recovery

Back up before schema changes and periodically during operation. Keep backups
outside Git and encrypt them at rest.

Example logical backup:

```bash
pg_dump --format=custom --no-owner --file=workflow-db.dump "$WORKFLOW_DATABASE_URL"
```

Example restore into an empty database:

```bash
pg_restore --clean --if-exists --no-owner --dbname="$RESTORE_DATABASE_URL" workflow-db.dump
```

Before restoring, stop the orchestrator and FastAPI writers. After restoring,
verify table constraints, row counts, the API health endpoint, and the six warm
Agent containers before accepting new reports.

## Future repository split

If the database becomes independently maintained, move executable schema and
migrations to its own repository while retaining this document as the
orchestrator-facing contract. A minimal database repository should contain:

```text
README.md
schema.sql
migrations/
.env.example
```
