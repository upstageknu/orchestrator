from __future__ import annotations

from typing import Any

from orchestrator.app import SEMANTIC_DROP_THRESHOLD, WorkflowDatabase


class FakeCursor:
    def __init__(self) -> None:
        self.queries: list[str] = []
        self.rowcount = 0
        self._row: dict[str, Any] | None = None

    def __enter__(self) -> "FakeCursor":
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def execute(self, query: object, params: object = None) -> None:
        sql = str(query)
        self.queries.append(sql)
        self.rowcount = 0
        self._row = None
        if "SELECT count(*) AS count" in sql:
            self._row = {"count": 0}
        elif "WITH candidate AS" in sql:
            self._row = {
                "id": 6,
                "report_id": "RPT-DROPPED",
                "agent_name": "final_audit",
                "trace_id": "trace-test",
                "request_id": "request-test",
            }
        elif "workflow_dropped" in sql:
            self.rowcount = 4

    def fetchone(self) -> dict[str, Any] | None:
        return self._row


class FakeTransaction:
    def __enter__(self) -> "FakeTransaction":
        return self

    def __exit__(self, *args: object) -> None:
        return None


class FakeConnection:
    def __init__(self, cursor: FakeCursor) -> None:
        self._cursor = cursor

    def __enter__(self) -> "FakeConnection":
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def transaction(self) -> FakeTransaction:
        return FakeTransaction()

    def cursor(self) -> FakeCursor:
        return self._cursor


def database_with_cursor(cursor: FakeCursor) -> WorkflowDatabase:
    database = WorkflowDatabase("postgresql://unused", "test-worker")
    database._connect = lambda: FakeConnection(cursor)  # type: ignore[method-assign]
    return database


def test_drop_skips_ordinary_children_but_keeps_final_audit_pending() -> None:
    assert SEMANTIC_DROP_THRESHOLD == 0.95
    cursor = FakeCursor()
    database = database_with_cursor(cursor)

    assert database.reconcile_failures() == 4

    drop_sql = next(sql for sql in cursor.queries if "workflow_dropped" in sql)
    assert "completed_at = NULL" in drop_sql
    assert "child.agent_name <> 'final_audit'" in drop_sql
    assert "best.score >= 0.95" in drop_sql
    assert "semantic_similarity_threshold_met" in drop_sql
    assert "best_match" in drop_sql
    assert "workflow.dropped" in drop_sql
    assert "drop_candidates AS" in drop_sql
    assert "UNION ALL" in drop_sql
    assert "ORDER BY report_id, position" in drop_sql
    assert "bug_report_checker,is_bug_report" in drop_sql
    assert "= 'false'::jsonb" in drop_sql
    assert "experiment_mode" not in drop_sql


def test_dropped_workflow_can_claim_final_audit_without_debate() -> None:
    cursor = FakeCursor()
    database = database_with_cursor(cursor)

    job = database.claim_next_job(capacity=12)

    assert job is not None
    assert job.agent_name == "final_audit"
    candidate_sql = next(sql for sql in cursor.queries if "WITH candidate AS" in sql)
    assert "workflow.workflow_status = 'DROPPED'" in candidate_sql
    assert "job.agent_name = 'final_audit'" in candidate_sql
    assert ">= %s" in candidate_sql
    assert "bug_report_checker,is_bug_report" in candidate_sql
    assert "= 'false'::jsonb" in candidate_sql
    assert "experiment_mode" not in candidate_sql


def test_failed_final_audit_can_change_dropped_workflow_to_failed() -> None:
    cursor = FakeCursor()
    database = database_with_cursor(cursor)

    database.reconcile_failures()

    failure_sql = next(
        sql
        for sql in cursor.queries
        if "SET workflow_status = 'FAILED'" in sql
    )
    assert "WHERE workflow_status NOT IN ('FAILED', 'CANCELLED', 'COMPLETED')" in failure_sql
    assert "'final_audit'" in failure_sql
