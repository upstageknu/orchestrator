from orchestrator.app import PIPELINE, Orchestrator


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
