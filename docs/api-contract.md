# FastAPI and database contract

This repository does not own the FastAPI implementation or PostgreSQL
migrations. They must be deployed before the orchestrator starts.

## Required public API

| Method | Path | Purpose |
|---|---|---|
| GET | `/api/health` | startup readiness |
| POST | `/api/reports` | frontend raw-report submission |
| POST | `/api/workflows` | internal workflow/benchmark creation |
| GET | `/api/workflows` | workflow listing and monitoring |
| GET | `/api/workflows/{report_id}` | common workflow JSON |
| GET | `/api/workflows/{report_id}/jobs` | stage status listing |
| GET/POST | `/api/workflows/{report_id}/events` | workflow events |
| GET/POST | `/api/workflows/{report_id}/agents/{agent}/events` | Agent events |
| GET/POST | `/api/workflows/{report_id}/agents/{agent}/invocations` | Agent result audit |
| GET | `/api/token-usage` | aggregate LLM usage |

Some current Agent releases still call compatibility paths under
`/upstageknu2607/db`. FastAPI must keep those aliases until all six Agent
repositories have migrated to `/api`.

## Required PostgreSQL objects

- `workflow_jobs`: one row and common JSON document per report
- `workflow_agent_jobs`: six queued stage rows and stage state
- `workflow_events`: structured orchestration and Agent timeline
- `agent_invocations`: request/response audit and token usage

The job and invocation tables must include `token_usage JSONB`. Job statuses
used by this service include `PENDING`, `RUNNING`, `SUCCEEDED`, `FAILED`,
`SKIPPED`, and `CANCELLED`.

The poller ignores `dispatch_mode`. The current FastAPI `POST /api/workflows` contract may still require `metadata.dispatch_mode=orchestrator` only to create the six queue rows; `POST /api/reports` supplies it automatically.

Workflows without `experiment_mode` use the normal pipeline and continue from `dedup` to `debate`.
## Agent invocation input

Every Agent receives:

```json
{
  "report_id": "RPT-...",
  "trace_id": "trace-...",
  "request_id": "req-...",
  "agent_job_id": 123
}
```

An Agent should persist its own invocation result through FastAPI. If it returns
without doing so, the orchestrator writes a fallback invocation record.
