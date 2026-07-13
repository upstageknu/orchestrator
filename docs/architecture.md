# Architecture

The deployment is split into three independently versioned systems.

1. **Orchestrator** (this repository): polls queued jobs, enforces routing,
   manages Agent containers, and records dispatch fallback results.
2. **Application**: FastAPI provides the workflow API and serves the frontend.
3. **Database**: PostgreSQL owns durable workflow, job, event, invocation, and
   vector data.

```text
Browser
  -> FastAPI /api/reports
  -> PostgreSQL workflow_jobs + workflow_agent_jobs
  <- Python orchestrator polling
  -> six Agent Docker /invoke endpoints
  -> FastAPI invocation/event endpoints
  -> PostgreSQL
```

## Pipeline

```text
filter -> parser -> fact_check -> dedup -> debate -> final_audit
```

Stages are sequential within one workflow. Different workflows can progress at
the same time. Effective Agent concurrency is:

```text
min(ORCHESTRATOR_MAX_ACTIVE_JOBS, configured unique Upstage key slots)
```

There is no automatic retry. Filter and parser must succeed. From fact_check
onward, a failed stage does not block the next stage, except that final_audit
failure marks the workflow failed. A policy drop skips the remaining ordinary
stages and routes directly to final_audit; a successful audit preserves DROPPED.

## Agent source ownership

Agent source is not vendored and is not a Git submodule. `config/agents.toml`
contains the six private upstream SSH URLs. On startup the orchestrator clones a
missing repository or safely fast-forwards a clean checkout. Dirty or diverged
checkouts are never reset or merged automatically.

The standalone `poc-agent` repository is not a seventh pipeline stage. The
fact-check Agent currently embeds that package and invokes it internally.

## Containers

One warm container is started for every Agent. Key slot 1 uses warm containers;
other key slots launch temporary replicas that are removed after the job.
Containers expose dynamically allocated loopback-only host ports.

Fact-check additionally mounts the curl source checkout read-only. Its embedded
PoC runner receives the host Docker socket and a same-absolute-path work
directory, then launches the actual PoC container with network disabled and
CPU/memory limits.

## Single active orchestrator

The process takes a PostgreSQL advisory lock. A second process using the same DB
cannot start. On restart, orphaned `RUNNING` jobs are marked `FAILED`, matching
the current no-retry policy.
