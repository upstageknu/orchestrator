# Local Workflow Orchestrator

Python daemon that polls the workflow DB and invokes the six Agent Docker services.

~~~
filter -> parser -> fact_check -> dedup -> debate -> final_audit
~~~

A workflow runs its stages sequentially. Different workflows may run at the same time, but the total number of RUNNING Agent jobs is capped at 12.

## Behavior

- The frontend creates workflows through POST /upstageknu2607/db/workflows with create_agent_jobs=true.
- The daemon atomically claims one eligible workflow_agent_jobs row and changes it to RUNNING.
- It passes report_id, trace_id, request_id, and agent_job_id to the Agent /invoke.
- A successful Agent callback marks the exact claimed job as SUCCEEDED.
- There is no retry. A failed Agent marks all later pending stages SKIPPED and the workflow FAILED.
- One warm container per Agent starts at daemon startup. If that Agent is busy, an already-built replica is created; only active jobs count toward the global limit of 12.
- Git sync and Docker image build occur only at daemon startup, never per job. Repositories with local commits are not pulled over.

## First setup

The existing FastAPI API must be reachable from Agent containers. Start it on all host interfaces:

~~~
cd /home/ubuntu
API_HOST=0.0.0.0 make api
~~~

Then set up this project:

~~~
cd /home/ubuntu/orchestrator
cp .env.example .env
make install
~~~

Fill the API keys in .env. Do not commit that file.

Run the daemon:

~~~
make run
~~~

For one eligible Agent job only:

~~~
make once
~~~

## Container networking

The daemon talks to Agent containers through dynamically allocated loopback ports. Agent containers call the host API through:

~~~
http://host.docker.internal:8000
~~~

Every container receives --add-host host.docker.internal:host-gateway. Therefore the API must bind 0.0.0.0:8000, not only 127.0.0.1.

## Fact-check source repository

Without an additional setting, the fact-check Agent can use its configured REPO_URL. To mount a local checked-out source tree instead, set:

~~~
FACT_CHECK_REPO_HOST_PATH=/absolute/path/to/source/tree
~~~

The daemon mounts it read-only at /repo.

## Agent integration branches

Each cloned Agent repository is on orchestrator/integration-contract with a separate local commit:

| Agent | Commit |
|---|---|
| filter | 600cba4 |
| parser | cb8e6cd |
| fact_check | 81ea14a |
| dedup | a60f511 |
| debate | d9197a2 |
| final_audit | e005370 |

These commits are intended to be pushed from each nested repository as individual PRs later.

## Operational notes

The daemon takes a PostgreSQL advisory lock, so only one instance controls this workflow DB at a time. On a daemon restart, any old RUNNING job becomes FAILED; this matches the current no-retry policy.

The current flow intentionally treats a successful filter result as a successful stage even if its semantic judgment is negative. If a negative filter result should halt the pipeline, add that as an explicit routing rule rather than treating it as a transport failure.
