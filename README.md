# Local Workflow Orchestrator

Python daemon that polls the workflow DB, enforces the six-stage routing policy,
and manages Agent Docker containers. FastAPI/frontend and PostgreSQL are separate
deployable systems; this repository consumes their documented contracts.

All LLM-backed stages use Upstage Solar Pro 3 (`solar-pro3`) through
`https://api.upstage.ai/v1`. Filter Document Parse and dedup vector search are
separate non-LLM APIs and keep their own model settings.

- [Architecture](docs/architecture.md)
- [FastAPI and database contract](docs/api-contract.md)
- [Installation and operations](docs/operations.md)

~~~
filter -> parser -> fact_check -> dedup -> debate -> final_audit
~~~

A workflow runs its stages sequentially. Different workflows may run at the
same time. Effective concurrency is the smaller of the configured job limit and
the number of unique configured Upstage API keys.

Experiment workflows may set `metadata.experiment_mode` to
`vector_drop_on` or `vector_drop_off`. The on mode drops before debate when
the best dedup semantic similarity is below `metadata.semantic_threshold`
(default 0.70), including an empty candidate set. The off mode skips dedup and
continues directly to debate. Normal workflows are unaffected.

Run the paired 100-report vector-drop experiment (200 workflows total) with:

~~~
./scripts/run_vector_drop_experiment.sh /home/ubuntu/server_raw_inputs_100.zip
~~~

The ZIP must contain exactly 100 non-empty `.txt` files with raw reports, or
100 `.json` files containing `raw_input_text`. The script runs
`vector_drop_on` to completion before `vector_drop_off`, then writes per-case
predictions and a ground-truth template under `results/<batch>`.

## Behavior

- The frontend submits new reports through `POST /api/reports`.
- The daemon only manages workflows with metadata.dispatch_mode=orchestrator.
  It atomically claims one eligible workflow_agent_jobs row and changes it to RUNNING.
- Workflows written by result-only integration modules are ignored when that marker is absent.
- It passes report_id, trace_id, request_id, and agent_job_id to the Agent /invoke.
- A successful Agent callback marks the exact claimed job as SUCCEEDED.
- There is no orchestrator retry. A filter or parser failure marks all later
  stages SKIPPED. From fact_check onward, each stage runs after its predecessor
  reaches SUCCEEDED or FAILED; a final_audit failure marks the workflow FAILED.
- A successful filter result with confidence below 0.6 drops the workflow. A
  successful fact_check result also drops it when any library function, commit,
  or header has `exists=false`, or any function call has `valid=false`. Dropped
  workflows use status `DROPPED` and all later pending stages become `SKIPPED`.
- One warm container per Agent starts at daemon startup. If that Agent is busy, an already-built replica is created; only active jobs count toward the global limit of 12.
- Upstage keys form a global worker-slot pool. `UPSTAGE_API_KEY` is slot 1 and
  `UPSTAGE_API_KEY_2` through `_4` are optional slots. Each key can run at most
  one Agent job at a time, and effective concurrency is the smaller of the
  configured job limit and the number of non-empty unique keys. Slot 1 uses the
  warm containers; other slots launch temporary per-job replicas.
- Git sync and Docker image build occur only at daemon startup, never per job.
  Startup fetches the origin default branch and fast-forwards only when the local
  HEAD is its ancestor. Dirty or diverged repositories keep their local HEAD and
  log a warning; the daemon never resets, force-pulls, or creates a merge commit.

## First setup

Deploy the PostgreSQL schema and FastAPI/frontend system first. FastAPI must
listen on `0.0.0.0:8000` so Agent containers can reach it. Then install this
repository:

~~~bash
git clone git@github.com:upstageknu/orchestrator.git
cd orchestrator
./scripts/install.sh
$EDITOR .env
./scripts/doctor.sh
~~~

`doctor.sh` checks Docker, FastAPI, PostgreSQL schema, API key slots, and SSH
read access to all private Agent repositories. To install the rendered systemd
unit, run `./scripts/install.sh --service` after doctor passes.

Run the daemon in terminal 1:

~~~
./scripts/run_orchestrator.sh
~~~

Watch all orchestrator workflows continuously in terminal 2:

~~~
./scripts/watch_workflow.sh
~~~

Pass a report ID only when you want to narrow the display to one workflow.

Submit all three temporary samples concurrently in a newly shuffled order:

~~~
./scripts/trigger_three_workflows.sh
~~~

The real frontend submits a completely new report, not one of the temporary
samples. It should call `POST /api/reports` with:

~~~json
{
  "raw_report_txt": "new report text from the user"
}
~~~

The API generates a new report_id and six queued Agent jobs. Result-only
integration modules continue to use the internal DB API without dispatch_mode,
so their stored outputs are never claimed.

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

At daemon startup, the orchestrator ensures a full curl Git checkout exists at
`source-repos/curl`. It clones or fast-forwards that checkout once per startup,
then mounts it read-only into every fact_check container. Containers never clone
the target repository themselves.

To use an existing checkout instead, set:

~~~
FACT_CHECK_REPO_HOST_PATH=/absolute/path/to/source/tree
~~~

The daemon mounts it read-only at /repo.

## Private Agent repositories

Agent sources are intentionally excluded from this Git repository. On first
startup, the orchestrator clones the six SSH URLs in `config/agents.toml` into
`agents/`. The service account therefore needs GitHub read access. Development
uses private forks, while runtime `origin` should continue to point to the
organization upstream.

## Operational notes

The daemon takes a PostgreSQL advisory lock, so only one instance controls this
workflow DB at a time. On a daemon restart, any old RUNNING job becomes FAILED;
this matches the current no-retry policy. See [operations](docs/operations.md)
before restarting a busy service.

The current flow intentionally treats a successful filter result as a successful stage even if its semantic judgment is negative. If a negative filter result should halt the pipeline, add that as an explicit routing rule rather than treating it as a transport failure.
