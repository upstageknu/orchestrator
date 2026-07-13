# Operations

## First installation

Prerequisites are Python 3.11+, Git, Docker, curl, PostgreSQL client tools, a
running FastAPI service, and SSH read access to every private Agent repository.

```bash
git clone git@github.com:upstageknu/orchestrator.git
cd orchestrator
./scripts/install.sh
$EDITOR .env
./scripts/doctor.sh
```

Install the systemd unit after `doctor` passes:

```bash
./scripts/install.sh --service
sudo systemctl start workflow-orchestrator.service
```

`install.sh --service` renders the repository path and current user into the
service template. It does not start the service automatically.

## Private repository access

The service user must be able to run this successfully for all URLs in
`config/agents.toml`:

```bash
git ls-remote git@github.com:upstageknu/filter-agent.git HEAD
```

Private forks are used for development PRs, but runtime `origin` should point to
the organization upstream. After a PR is merged, normalize the local runtime
checkout to the intended upstream `main` commit before restarting. This is
especially important after squash merges because a feature-branch commit is not
an ancestor of the squashed upstream commit and therefore cannot fast-forward.

## Startup sequence

1. Acquire the PostgreSQL advisory lock.
2. Mark orphaned `RUNNING` jobs failed.
3. Reconcile drops, failed dependencies, and terminal workflow state.
4. Fetch/clone Agent repositories and the curl source repository.
5. Build six commit-addressed Docker images.
6. Start and health-check six warm containers.
7. Poll eligible jobs every configured interval.

Image tags use the Agent commit, for example:

```text
local-workflow/fact-check:6f7b039d024e
```

## Monitoring

```bash
systemctl status workflow-orchestrator.service
journalctl -u workflow-orchestrator.service -f
./scripts/watch_workflow.sh
./scripts/watch_workflow.sh RPT-...
```

Events are available through
`GET /api/workflows/{report_id}/events`. Fact-check emits detailed deterministic
checks, LLM tool calls, and embedded PoC stage timings.

## Safe restart

Because retries are disabled, avoid restarting while replica containers are
running. A restart intentionally marks interrupted jobs failed.

```bash
sudo docker ps --filter label=local.workflow.orchestrator=true
sudo systemctl restart workflow-orchestrator.service
```

## Experiment scripts

The vector-drop and retry scripts are benchmark tooling, not service startup
dependencies. They write only under ignored `results/` paths. Temporary sample
submission is isolated in `scripts/trigger_three_workflows.sh`.
