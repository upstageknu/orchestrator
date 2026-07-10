from orchestrator.app import (
    PIPELINE,
    AgentSpec,
    DockerRuntime,
    Orchestrator,
    Settings,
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
    )

    environment = DockerRuntime(settings)._agent_environment(spec)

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
    dedup_environment = DockerRuntime(settings)._agent_environment(dedup_spec)

    assert not {
        "UPSTAGE_API_KEY",
        "UPSTAGE_BASE_URL",
        "SOLAR_MODEL",
    } & dedup_environment.keys()
