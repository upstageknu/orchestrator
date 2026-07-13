import os
from pathlib import Path

import pytest

from orchestrator.app import (
    PIPELINE,
    AgentSpec,
    DockerRuntime,
    Orchestrator,
    Settings,
    load_upstage_api_keys,
)


def test_pipeline_is_strictly_linear():
    assert PIPELINE == (
        "filter",
        "parser",
        "fact_check",
        "dedup",
        "debate",
        "final_audit",
    )


def test_upstage_key_pool_ignores_empty_and_duplicate_slots(monkeypatch):
    monkeypatch.setenv("UPSTAGE_API_KEY", "key-one")
    monkeypatch.setenv("UPSTAGE_API_KEY_2", "key-two")
    monkeypatch.setenv("UPSTAGE_API_KEY_3", "key-one")
    monkeypatch.setenv("UPSTAGE_API_KEY_4", "")

    assert load_upstage_api_keys() == ("key-one", "key-two")


def test_upstage_key_pool_accepts_legacy_slot_names(monkeypatch):
    monkeypatch.setenv("UPSTAGE_API_KEY", "key-one")
    monkeypatch.delenv("UPSTAGE_API_KEY_2", raising=False)
    monkeypatch.setenv("UPSTAGE_API_KEY2", "key-two")
    monkeypatch.setenv("UPSTAGE_API_KEY3", "key-three")
    monkeypatch.setenv("UPSTAGE_API_KEY4", "key-four")

    assert load_upstage_api_keys() == (
        "key-one",
        "key-two",
        "key-three",
        "key-four",
    )


def test_upstage_key_pool_requires_at_least_one_key(monkeypatch):
    for name in (
        "UPSTAGE_API_KEY",
        "UPSTAGE_API_KEY_2",
        "UPSTAGE_API_KEY_3",
        "UPSTAGE_API_KEY_4",
        "UPSTAGE_API_KEY2",
        "UPSTAGE_API_KEY3",
        "UPSTAGE_API_KEY4",
    ):
        monkeypatch.delenv(name, raising=False)

    with pytest.raises(RuntimeError, match="at least one"):
        load_upstage_api_keys()


def test_fact_check_fallback_uses_inner_result():
    assert Orchestrator.output_for_agent(
        "fact_check", {"report_id": "RPT-1", "fact_check": {"summary": "ok"}}
    ) == {"summary": "ok"}


def test_other_agent_fallback_keeps_output():
    output = {"verdict": "NO_DUPLICATE_FOUND"}
    assert Orchestrator.output_for_agent("dedup", output) == output


def test_agent_environment_uses_canonical_upstage_settings(monkeypatch, tmp_path):
    monkeypatch.setenv("UPSTAGE_API_KEY", "upstage-key")
    monkeypatch.setenv("UPSTAGE_BASE_URL", "https://api.upstage.ai/v1")
    monkeypatch.setenv("SOLAR_MODEL", "solar-pro3")
    monkeypatch.setenv("LLM_API_KEY", "legacy-key")
    monkeypatch.setenv("LLM_BASE_URL", "https://legacy.invalid/v1")
    monkeypatch.setenv("LLM_MODEL", "legacy-model")

    spec = AgentSpec(
        name="debate",
        repo_dir=tmp_path / "debate",
        repo_url="git@example.invalid/debate.git",
        internal_port=8000,
    )
    settings = Settings(
        root=tmp_path,
        database_url="postgresql://example.invalid/workflows",
        api_base_url="http://127.0.0.1:8000",
        container_api_base_url="http://host.docker.internal:8000",
        docker_command=("docker",),
        max_active_jobs=12,
        poll_interval_seconds=1.0,
        request_timeout_seconds=900.0,
        startup_sync=False,
        worker_id="test-worker",
        agents={"debate": spec},
        upstage_api_keys=("upstage-key",),
    )

    environment = DockerRuntime(settings)._agent_environment(spec, "upstage-key")

    assert environment["UPSTAGE_API_KEY"] == "upstage-key"
    assert environment["UPSTAGE_BASE_URL"] == "https://api.upstage.ai/v1"
    assert environment["SOLAR_MODEL"] == "solar-pro3"
    assert not {"LLM_API_KEY", "LLM_BASE_URL", "LLM_MODEL"} & environment.keys()

    dedup_spec = AgentSpec(
        name="dedup",
        repo_dir=tmp_path / "dedup",
        repo_url="git@example.invalid/dedup.git",
        internal_port=8000,
    )
    dedup_environment = DockerRuntime(settings)._agent_environment(
        dedup_spec, "upstage-key"
    )

    assert not {
        "UPSTAGE_API_KEY",
        "UPSTAGE_BASE_URL",
        "SOLAR_MODEL",
    } & dedup_environment.keys()


def test_fact_check_environment_includes_poc_timeout(monkeypatch, tmp_path):
    monkeypatch.setenv("POC_LLM_TIMEOUT_SECONDS", "45")
    spec = AgentSpec(
        name="fact_check",
        repo_dir=tmp_path / "fact-check",
        repo_url="git@example.invalid/fact-check.git",
        internal_port=8000,
    )
    settings = Settings(
        root=tmp_path,
        database_url="postgresql://example.invalid/workflows",
        api_base_url="http://127.0.0.1:8000",
        container_api_base_url="http://host.docker.internal:8000",
        docker_command=("docker",),
        max_active_jobs=12,
        poll_interval_seconds=1.0,
        request_timeout_seconds=900.0,
        startup_sync=False,
        worker_id="test-worker",
        agents={"fact_check": spec},
        upstage_api_keys=("upstage-key",),
    )

    environment = DockerRuntime(settings)._agent_environment(spec, "upstage-key")

    assert environment["POC_LLM_TIMEOUT_SECONDS"] == "45"
    assert environment["POC_WORK_ROOT"] == str((tmp_path / "poc-runs").resolve())


def test_launch_passes_secrets_through_temporary_env_file(monkeypatch, tmp_path):
    monkeypatch.setenv("UPSTAGE_API_KEY", "test-secret")
    spec = AgentSpec(
        name="filter",
        repo_dir=tmp_path / "filter",
        repo_url="git@example.invalid/filter.git",
        internal_port=8000,
        image_tag="local/filter:test",
    )
    settings = Settings(
        root=tmp_path,
        database_url="postgresql://example.invalid/workflows",
        api_base_url="http://127.0.0.1:8000",
        container_api_base_url="http://host.docker.internal:8000",
        docker_command=("docker",),
        max_active_jobs=12,
        poll_interval_seconds=1.0,
        request_timeout_seconds=900.0,
        startup_sync=False,
        worker_id="test-worker",
        agents={"filter": spec},
        upstage_api_keys=("test-secret",),
    )
    runtime = DockerRuntime(settings)
    observed = {}

    def fake_run(*args, **kwargs):
        if args[0] == "run":
            env_path = Path(args[args.index("--env-file") + 1])
            observed["command"] = args
            observed["env_path"] = env_path
            observed["env"] = env_path.read_text(encoding="utf-8")
            return "container-id"
        return "32770"

    monkeypatch.setattr(runtime, "_run", fake_run)
    handle = runtime._launch(
        spec,
        warm=True,
        key_slot=1,
        upstage_api_key="test-secret",
    )

    assert "UPSTAGE_API_KEY=test-secret" in observed["env"]
    assert handle.key_slot == 1
    assert all("test-secret" not in argument for argument in observed["command"])
    assert not observed["env_path"].exists()


def test_fact_check_source_defaults_to_managed_checkout(monkeypatch, tmp_path):
    monkeypatch.delenv("FACT_CHECK_REPO_HOST_PATH", raising=False)
    source_path = tmp_path / "source-repos" / "curl"
    (source_path / ".git").mkdir(parents=True)
    spec = AgentSpec(
        name="fact_check",
        repo_dir=tmp_path / "fact-check",
        repo_url="git@example.invalid/fact-check.git",
        internal_port=8000,
    )
    settings = Settings(
        root=tmp_path,
        database_url="postgresql://example.invalid/workflows",
        api_base_url="http://127.0.0.1:8000",
        container_api_base_url="http://host.docker.internal:8000",
        docker_command=("docker",),
        max_active_jobs=12,
        poll_interval_seconds=1.0,
        request_timeout_seconds=900.0,
        startup_sync=False,
        worker_id="test-worker",
        agents={"fact_check": spec},
        upstage_api_keys=("upstage-key",),
    )

    runtime = DockerRuntime(settings)
    runtime.prepare_external_assets()

    assert os.environ["FACT_CHECK_REPO_HOST_PATH"] == str(source_path)
