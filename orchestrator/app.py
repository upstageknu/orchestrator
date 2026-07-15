from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import shlex
import signal
import socket
import subprocess
import tempfile
import time
import tomllib
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import httpx
import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb


PIPELINE = ("filter", "parser", "fact_check", "dedup", "debate", "final_audit")
TERMINAL_STATUSES = {"SUCCEEDED", "FAILED", "SKIPPED", "CANCELLED"}
SEMANTIC_DROP_THRESHOLD = 0.95
LOG = logging.getLogger("workflow_orchestrator")


def load_dotenv(path: Path) -> None:
    if not path.exists():
        return
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        if line.startswith("export "):
            line = line[7:].strip()
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip("'").strip('"')
        if key and key not in os.environ:
            os.environ[key] = value


def env_flag(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def load_upstage_api_keys() -> tuple[str, ...]:
    configured_keys = [
        os.getenv("UPSTAGE_API_KEY", "").strip(),
        *(
            (
                os.getenv(f"UPSTAGE_API_KEY_{index}")
                or os.getenv(f"UPSTAGE_API_KEY{index}")
                or ""
            ).strip()
            for index in range(2, 5)
        ),
    ]
    keys = tuple(dict.fromkeys(key for key in configured_keys if key))
    if not keys:
        raise RuntimeError("at least one UPSTAGE_API_KEY slot must be configured")
    return keys


@dataclass
class AgentSpec:
    name: str
    repo_dir: Path
    repo_url: str
    internal_port: int
    image_tag: str = ""


@dataclass(frozen=True)
class Settings:
    root: Path
    database_url: str
    api_base_url: str
    container_api_base_url: str
    docker_command: tuple[str, ...]
    max_active_jobs: int
    poll_interval_seconds: float
    request_timeout_seconds: float
    startup_sync: bool
    worker_id: str
    agents: dict[str, AgentSpec]
    upstage_api_keys: tuple[str, ...]

    @classmethod
    def load(cls, root: Path) -> "Settings":
        load_dotenv(root / ".env")
        with (root / "config" / "agents.toml").open("rb") as file:
            data = tomllib.load(file)

        runtime = data["runtime"]
        api = data["api"]
        agents: dict[str, AgentSpec] = {}
        for name in PIPELINE:
            item = data["agents"][name]
            agents[name] = AgentSpec(
                name=name,
                repo_dir=root / item["repo_dir"],
                repo_url=item["repo_url"],
                internal_port=int(item["internal_port"]),
            )

        database_url = (
            os.getenv("ORCHESTRATOR_WORKFLOW_DATABASE_URL")
            or os.getenv("WORKFLOW_DATABASE_URL")
            or "postgresql://bugbounty:bugbounty@localhost:5432/bugbounty_jobs"
        )
        docker_command = tuple(
            shlex.split(os.getenv("ORCHESTRATOR_DOCKER_COMMAND", "sudo docker"))
        )
        if not docker_command:
            raise RuntimeError("ORCHESTRATOR_DOCKER_COMMAND must not be empty")

        upstage_api_keys = load_upstage_api_keys()

        return cls(
            root=root,
            database_url=database_url,
            api_base_url=os.getenv("ORCHESTRATOR_API_BASE_URL", api["base_url"]).rstrip("/"),
            container_api_base_url=os.getenv(
                "ORCHESTRATOR_CONTAINER_API_BASE_URL", api["container_base_url"]
            ).rstrip("/"),
            docker_command=docker_command,
            max_active_jobs=int(
                os.getenv("ORCHESTRATOR_MAX_ACTIVE_JOBS", runtime["max_active_jobs"])
            ),
            poll_interval_seconds=float(
                os.getenv("ORCHESTRATOR_POLL_INTERVAL", runtime["poll_interval_seconds"])
            ),
            request_timeout_seconds=float(
                os.getenv(
                    "ORCHESTRATOR_REQUEST_TIMEOUT",
                    runtime["request_timeout_seconds"],
                )
            ),
            startup_sync=env_flag(
                "ORCHESTRATOR_STARTUP_SYNC", bool(runtime["startup_sync"])
            ),
            worker_id=os.getenv(
                "ORCHESTRATOR_WORKER_ID",
                f"{socket.gethostname()}-{os.getpid()}",
            ),
            agents=agents,
            upstage_api_keys=upstage_api_keys,
        )


@dataclass(frozen=True)
class Job:
    id: int
    report_id: str
    agent_name: str
    trace_id: str
    request_id: str


class WorkflowDatabase:
    lock_key = 7602607

    def __init__(self, database_url: str, worker_id: str) -> None:
        self.database_url = database_url
        self.worker_id = worker_id
        self._lock_connection: psycopg.Connection[Any] | None = None

    def _connect(self) -> psycopg.Connection[Any]:
        return psycopg.connect(self.database_url, row_factory=dict_row)

    def acquire_single_worker_lock(self) -> None:
        self._lock_connection = psycopg.connect(self.database_url)
        with self._lock_connection.cursor() as cursor:
            cursor.execute("SELECT pg_try_advisory_lock(%s)", (self.lock_key,))
            if not cursor.fetchone()[0]:
                self._lock_connection.close()
                self._lock_connection = None
                raise RuntimeError("another orchestrator already holds the workflow lock")

    def release_single_worker_lock(self) -> None:
        if self._lock_connection is None:
            return
        try:
            with self._lock_connection.cursor() as cursor:
                cursor.execute("SELECT pg_advisory_unlock(%s)", (self.lock_key,))
        finally:
            self._lock_connection.close()
            self._lock_connection = None

    def record_event(
        self,
        job: Job,
        event_type: str,
        message: str,
        level: str = "INFO",
        payload: dict[str, Any] | None = None,
    ) -> None:
        with self._connect() as connection, connection.cursor() as cursor:
            cursor.execute(
                '''
                INSERT INTO workflow_events (
                    report_id, agent_job_id, agent_name, source, level,
                    event_type, message, payload, trace_id, request_id
                )
                VALUES (%s, %s, %s, 'orchestrator', %s, %s, %s, %s, %s, %s)
                ''',
                (
                    job.report_id,
                    job.id,
                    job.agent_name,
                    level,
                    event_type,
                    message,
                    Jsonb(payload or {}),
                    job.trace_id,
                    job.request_id,
                ),
            )

    def recover_orphaned_jobs(self) -> int:
        with self._connect() as connection, connection.transaction(), connection.cursor() as cursor:
            cursor.execute(
                '''
                UPDATE workflow_agent_jobs AS job
                SET status = 'FAILED',
                    completed_at = now(),
                    error = jsonb_build_object(
                        'type', 'orchestrator_restart',
                        'message', 'orchestrator restarted while job was RUNNING'
                    ),
                    result_code = '500',
                    result_message = 'orchestrator restart interrupted the job'
                FROM workflow_jobs AS workflow
                WHERE job.report_id = workflow.report_id
                  AND job.status = 'RUNNING'
                RETURNING job.id, job.report_id, job.agent_name, job.trace_id, job.request_id
                '''
            )
            rows = cursor.fetchall()
            for row in rows:
                cursor.execute(
                    '''
                    INSERT INTO workflow_events (
                        report_id, agent_job_id, agent_name, source, level,
                        event_type, message, payload, trace_id, request_id
                    )
                    VALUES (%s, %s, %s, 'orchestrator', 'ERROR',
                            'agent.orphaned', %s, %s, %s, %s)
                    ''',
                    (
                        row["report_id"],
                        row["id"],
                        row["agent_name"],
                        "job marked failed after orchestrator restart",
                        Jsonb({"worker_id": self.worker_id}),
                        row["trace_id"],
                        row["request_id"],
                    ),
                )
        return len(rows)

    def reconcile_failures(self) -> int:
        pipeline_values = ", ".join(
            f"('{name}', {position})" for position, name in enumerate(PIPELINE, start=1)
        )
        with self._connect() as connection, connection.transaction(), connection.cursor() as cursor:
            cursor.execute(
                f'''
                WITH pipeline(agent_name, position) AS (VALUES {pipeline_values}),
                dedup_matches AS (
                    SELECT workflow.report_id,
                           item,
                           CASE
                               WHEN jsonb_typeof(item -> 'semantic_similarity') = 'number'
                               THEN (item ->> 'semantic_similarity')::double precision
                               WHEN jsonb_typeof(item -> 'best_similarity') = 'number'
                               THEN (item ->> 'best_similarity')::double precision
                               WHEN jsonb_typeof(item -> 'score') = 'number'
                               THEN (item ->> 'score')::double precision
                           END AS score
                    FROM workflow_jobs AS workflow
                    JOIN workflow_agent_jobs AS dedup_job
                      ON dedup_job.report_id = workflow.report_id
                     AND dedup_job.agent_name = 'dedup'
                     AND dedup_job.status = 'SUCCEEDED'
                    CROSS JOIN LATERAL jsonb_array_elements(
                        CASE
                            WHEN jsonb_typeof(dedup_job.output -> 'matches') = 'array'
                             AND jsonb_array_length(dedup_job.output -> 'matches') > 0
                            THEN dedup_job.output -> 'matches'
                            WHEN jsonb_typeof(dedup_job.output -> 'candidates') = 'array'
                             AND jsonb_array_length(dedup_job.output -> 'candidates') > 0
                            THEN dedup_job.output -> 'candidates'
                            WHEN jsonb_typeof(dedup_job.output #> '{{raw_dedup_response,agent_results,dedup,matches}}') = 'array'
                            THEN dedup_job.output #> '{{raw_dedup_response,agent_results,dedup,matches}}'
                            ELSE '[]'::jsonb
                        END
                    ) AS item
                ),
                best_dedup_match AS (
                    SELECT DISTINCT ON (report_id) report_id, item, score
                    FROM dedup_matches
                    WHERE score IS NOT NULL
                    ORDER BY report_id, score DESC
                ),
                drop_candidates AS (
                    SELECT workflow.report_id, 1 AS position,
                           NULL::jsonb AS best_match,
                           NULL::double precision AS best_similarity
                    FROM workflow_jobs AS workflow
                    WHERE workflow.workflow_status NOT IN ('FAILED', 'CANCELLED', 'COMPLETED', 'DROPPED')
                      AND EXISTS (
                          SELECT 1 FROM workflow_agent_jobs AS filter_job
                          WHERE filter_job.report_id = workflow.report_id
                            AND filter_job.agent_name = 'filter'
                            AND filter_job.status = 'SUCCEEDED'
                      )
                      AND (
                          workflow.workflow #> '{{agent_results,bug_report_checker,is_bug_report}}' = 'false'::jsonb
                          OR (
                              jsonb_typeof(workflow.workflow #> '{{agent_results,bug_report_checker,confidence}}') = 'number'
                              AND (workflow.workflow #>> '{{agent_results,bug_report_checker,confidence}}')::double precision < 0.6
                          )
                      )

                    UNION ALL

                    SELECT workflow.report_id, 3 AS position,
                           NULL::jsonb AS best_match,
                           NULL::double precision AS best_similarity
                    FROM workflow_jobs AS workflow
                    WHERE workflow.workflow_status NOT IN ('FAILED', 'CANCELLED', 'COMPLETED', 'DROPPED')
                      AND EXISTS (
                          SELECT 1 FROM workflow_agent_jobs AS fact_job
                          WHERE fact_job.report_id = workflow.report_id
                            AND fact_job.agent_name = 'fact_check'
                            AND fact_job.status = 'SUCCEEDED'
                      )
                      AND (
                          EXISTS (
                              SELECT 1 FROM jsonb_array_elements(
                                  CASE WHEN jsonb_typeof(workflow.workflow #> '{{agent_results,fact_check,library_function_check}}') = 'array'
                                       THEN workflow.workflow #> '{{agent_results,fact_check,library_function_check}}'
                                       ELSE '[]'::jsonb END
                              ) AS item WHERE item -> 'exists' = 'false'::jsonb
                          )
                          OR EXISTS (
                              SELECT 1 FROM jsonb_array_elements(
                                  CASE WHEN jsonb_typeof(workflow.workflow #> '{{agent_results,fact_check,commit_check}}') = 'array'
                                       THEN workflow.workflow #> '{{agent_results,fact_check,commit_check}}'
                                       ELSE '[]'::jsonb END
                              ) AS item WHERE item -> 'exists' = 'false'::jsonb
                          )
                          OR EXISTS (
                              SELECT 1 FROM jsonb_array_elements(
                                  CASE WHEN jsonb_typeof(workflow.workflow #> '{{agent_results,fact_check,header_check}}') = 'array'
                                       THEN workflow.workflow #> '{{agent_results,fact_check,header_check}}'
                                       ELSE '[]'::jsonb END
                              ) AS item WHERE item -> 'exists' = 'false'::jsonb
                          )
                          OR EXISTS (
                              SELECT 1 FROM jsonb_array_elements(
                                  CASE WHEN jsonb_typeof(workflow.workflow #> '{{agent_results,fact_check,function_call_check}}') = 'array'
                                       THEN workflow.workflow #> '{{agent_results,fact_check,function_call_check}}'
                                       ELSE '[]'::jsonb END
                              ) AS item WHERE item -> 'valid' = 'false'::jsonb
                          )
                      )

                    UNION ALL

                    SELECT workflow.report_id, 4 AS position,
                           best.item AS best_match,
                           best.score AS best_similarity
                    FROM workflow_jobs AS workflow
                    JOIN best_dedup_match AS best ON best.report_id = workflow.report_id
                    WHERE workflow.workflow_status NOT IN ('FAILED', 'CANCELLED', 'COMPLETED', 'DROPPED')
                      AND best.score >= {SEMANTIC_DROP_THRESHOLD}
                ),
                drop_stage AS (
                    SELECT DISTINCT ON (report_id)
                           report_id, position, best_match, best_similarity
                    FROM drop_candidates
                    ORDER BY report_id, position
                ),
                drop_decision AS (
                    SELECT report_id,
                           position,
                           CASE
                               WHEN position = 4 THEN jsonb_build_object(
                                   'type', 'semantic_similarity_threshold_met',
                                   'message', 'similar report met semantic similarity threshold',
                                   'threshold', {SEMANTIC_DROP_THRESHOLD},
                                   'best_similarity', best_similarity,
                                   'best_match', jsonb_build_object(
                                       'report_id', coalesce(best_match ->> 'report_id', best_match ->> 'id'),
                                       'title', coalesce(best_match ->> 'title', best_match ->> 'report_title'),
                                       'url', coalesce(best_match ->> 'url', best_match ->> 'report_url')
                                   )
                               )
                               ELSE jsonb_build_object(
                                   'type', 'validation_policy_failed',
                                   'message', 'workflow dropped by validation policy',
                                   'stage_position', position
                               )
                           END AS drop_reason
                    FROM drop_stage
                    WHERE position IS NOT NULL
                ),
                dropped AS (
                    UPDATE workflow_jobs AS workflow
                    SET workflow_status = 'DROPPED',
                        workflow = jsonb_set(
                            jsonb_set(workflow, '{{workflow_status}}', to_jsonb('DROPPED'::text), true),
                            '{{drop_reason}}',
                            drop_decision.drop_reason,
                            true
                        ),
                        completed_at = NULL
                    FROM drop_decision
                    WHERE workflow.report_id = drop_decision.report_id
                    RETURNING workflow.report_id, drop_decision.position, drop_decision.drop_reason
                ),
                drop_events AS (
                    INSERT INTO workflow_events (report_id, source, level, event_type, message, payload)
                    SELECT report_id, 'orchestrator', 'INFO', 'workflow.dropped',
                           drop_reason ->> 'message', drop_reason
                    FROM dropped
                    RETURNING report_id
                )
                UPDATE workflow_agent_jobs AS child
                SET status = 'SKIPPED',
                    completed_at = now(),
                    error = jsonb_build_object(
                        'type', 'workflow_dropped',
                        'message', dropped.drop_reason ->> 'message',
                        'drop_reason', dropped.drop_reason
                    ),
                    result_code = 'DROPPED',
                    result_message = dropped.drop_reason ->> 'message'
                FROM pipeline AS child_stage, dropped
                WHERE child.agent_name = child_stage.agent_name
                  AND child.agent_name <> 'final_audit'
                  AND child.status = 'PENDING'
                  AND dropped.report_id = child.report_id
                  AND dropped.position < child_stage.position
                '''
            )
            dropped_skipped = cursor.rowcount
            cursor.execute(
                f'''
                WITH pipeline(agent_name, position) AS (VALUES {pipeline_values}),
                failed AS (
                    SELECT failed_job.report_id, failed_stage.position AS failed_position
                    FROM workflow_agent_jobs AS failed_job
                    JOIN workflow_jobs AS workflow
                      ON workflow.report_id = failed_job.report_id
                    JOIN pipeline AS failed_stage
                      ON failed_stage.agent_name = failed_job.agent_name
                    WHERE failed_job.status = 'FAILED'
                      AND failed_job.agent_name IN ('filter', 'parser')
                )
                UPDATE workflow_agent_jobs AS child
                SET status = 'SKIPPED',
                    completed_at = now(),
                    error = jsonb_build_object(
                        'type', 'dependency_failed',
                        'message', 'an earlier pipeline stage failed'
                    ),
                    result_code = 'SKIPPED',
                    result_message = 'skipped because an earlier stage failed'
                FROM pipeline AS child_stage
                WHERE child.agent_name = child_stage.agent_name
                  AND child.status = 'PENDING'
                  AND EXISTS (
                      SELECT 1
                      FROM failed
                      WHERE failed.report_id = child.report_id
                        AND failed.failed_position < child_stage.position
                  )
                '''
            )
            skipped = cursor.rowcount
            cursor.execute(
                '''
                UPDATE workflow_jobs AS workflow
                SET workflow_status = 'FAILED',
                    workflow = jsonb_set(
                        workflow,
                        '{workflow_status}',
                        to_jsonb('FAILED'::text),
                        true
                    ),
                    completed_at = coalesce(completed_at, now())
                WHERE workflow_status NOT IN ('FAILED', 'CANCELLED', 'COMPLETED')
                  AND EXISTS (
                      SELECT 1
                      FROM workflow_agent_jobs AS job
                      WHERE job.report_id = workflow.report_id
                        AND job.status = 'FAILED'
                        AND job.agent_name IN ('filter', 'parser', 'final_audit')
                  )
                '''
            )
        return skipped + dropped_skipped

    def claim_next_job(self, capacity: int) -> Job | None:
        trace_id = f"trace-{uuid.uuid4()}"
        request_id = f"req-{uuid.uuid4()}"
        with self._connect() as connection, connection.transaction(), connection.cursor() as cursor:
            cursor.execute(
                '''
                SELECT count(*) AS count
                FROM workflow_agent_jobs AS job
                JOIN workflow_jobs AS workflow ON workflow.report_id = job.report_id
                WHERE job.status = 'RUNNING'
                '''
            )
            if int(cursor.fetchone()["count"]) >= capacity:
                return None

            candidate_sql = '''
                WITH candidate AS (
                    SELECT job.id
                    FROM workflow_agent_jobs AS job
                    JOIN workflow_jobs AS workflow ON workflow.report_id = job.report_id
                    WHERE job.status = 'PENDING'
                      AND (
                          coalesce(workflow.workflow_status, 'RUNNING')
                              NOT IN ('FAILED', 'CANCELLED', 'COMPLETED', 'DROPPED')
                          OR (
                              job.agent_name = 'final_audit'
                              AND workflow.workflow_status = 'DROPPED'
                          )
                      )
                      AND NOT (
                          job.agent_name <> 'final_audit'
                          AND EXISTS (
                              SELECT 1 FROM workflow_agent_jobs AS filter_job
                              WHERE filter_job.report_id = workflow.report_id
                                AND filter_job.agent_name = 'filter'
                                AND filter_job.status = 'SUCCEEDED'
                          )
                          AND (
                              workflow.workflow #> '{agent_results,bug_report_checker,is_bug_report}' = 'false'::jsonb
                              OR (
                                  jsonb_typeof(workflow.workflow #> '{agent_results,bug_report_checker,confidence}') = 'number'
                                  AND (workflow.workflow #>> '{agent_results,bug_report_checker,confidence}')::double precision < 0.6
                              )
                          )
                      )
                      AND NOT (
                          job.agent_name <> 'final_audit'
                          AND EXISTS (
                              SELECT 1 FROM workflow_agent_jobs AS fact_job
                              WHERE fact_job.report_id = workflow.report_id
                                AND fact_job.agent_name = 'fact_check'
                                AND fact_job.status = 'SUCCEEDED'
                          )
                          AND (
                              EXISTS (
                                  SELECT 1 FROM jsonb_array_elements(coalesce(workflow.workflow #> '{agent_results,fact_check,library_function_check}', '[]'::jsonb)) AS item
                                  WHERE item -> 'exists' = 'false'::jsonb
                              )
                              OR EXISTS (
                                  SELECT 1 FROM jsonb_array_elements(coalesce(workflow.workflow #> '{agent_results,fact_check,commit_check}', '[]'::jsonb)) AS item
                                  WHERE item -> 'exists' = 'false'::jsonb
                              )
                              OR EXISTS (
                                  SELECT 1 FROM jsonb_array_elements(coalesce(workflow.workflow #> '{agent_results,fact_check,header_check}', '[]'::jsonb)) AS item
                                  WHERE item -> 'exists' = 'false'::jsonb
                              )
                              OR EXISTS (
                                  SELECT 1 FROM jsonb_array_elements(coalesce(workflow.workflow #> '{agent_results,fact_check,function_call_check}', '[]'::jsonb)) AS item
                                  WHERE item -> 'valid' = 'false'::jsonb
                              )
                          )
                      )
                      AND NOT (
                          job.agent_name <> 'final_audit'
                          AND EXISTS (
                              SELECT 1 FROM workflow_agent_jobs AS dedup_job
                              WHERE dedup_job.report_id = workflow.report_id
                                AND dedup_job.agent_name = 'dedup'
                                AND dedup_job.status = 'SUCCEEDED'
                          )
                          AND coalesce(
                              (
                                  SELECT max(CASE
                                      WHEN jsonb_typeof(item -> 'semantic_similarity') = 'number'
                                      THEN (item ->> 'semantic_similarity')::double precision
                                      WHEN jsonb_typeof(item -> 'best_similarity') = 'number'
                                      THEN (item ->> 'best_similarity')::double precision
                                      WHEN jsonb_typeof(item -> 'score') = 'number'
                                      THEN (item ->> 'score')::double precision
                                  END)
                                  FROM workflow_agent_jobs AS score_job
                                  CROSS JOIN LATERAL jsonb_array_elements(
                                      CASE
                                          WHEN jsonb_typeof(score_job.output -> 'matches') = 'array'
                                           AND jsonb_array_length(score_job.output -> 'matches') > 0
                                          THEN score_job.output -> 'matches'
                                          WHEN jsonb_typeof(score_job.output -> 'candidates') = 'array'
                                           AND jsonb_array_length(score_job.output -> 'candidates') > 0
                                          THEN score_job.output -> 'candidates'
                                          WHEN jsonb_typeof(score_job.output #> '{raw_dedup_response,agent_results,dedup,matches}') = 'array'
                                          THEN score_job.output #> '{raw_dedup_response,agent_results,dedup,matches}'
                                          ELSE '[]'::jsonb
                                      END
                                  ) AS item
                                  WHERE score_job.report_id = workflow.report_id
                                    AND score_job.agent_name = 'dedup'
                                    AND score_job.status = 'SUCCEEDED'
                              ),
                              -1.0
                          ) >= %s
                      )
                      AND (
                          job.agent_name = 'filter'
                          OR (
                              job.agent_name = 'parser'
                              AND EXISTS (
                                  SELECT 1 FROM workflow_agent_jobs AS parent
                                  WHERE parent.report_id = job.report_id
                                    AND parent.agent_name = 'filter'
                                    AND parent.status = 'SUCCEEDED'
                              )
                          )
                          OR (
                              job.agent_name = 'fact_check'
                              AND EXISTS (
                                  SELECT 1 FROM workflow_agent_jobs AS parent
                                  WHERE parent.report_id = job.report_id
                                    AND parent.agent_name = 'parser'
                                    AND parent.status = 'SUCCEEDED'
                              )
                          )
                          OR (
                              job.agent_name = 'dedup'
                              AND EXISTS (
                                  SELECT 1 FROM workflow_agent_jobs AS parent
                                  WHERE parent.report_id = job.report_id
                                    AND parent.agent_name = 'fact_check'
                                    AND parent.status IN ('SUCCEEDED', 'FAILED')
                              )
                          )
                          OR (
                              job.agent_name = 'debate'
                              AND EXISTS (
                                  SELECT 1 FROM workflow_agent_jobs AS parent
                                  WHERE parent.report_id = job.report_id
                                    AND parent.agent_name = 'dedup'
                                    AND parent.status IN ('SUCCEEDED', 'FAILED', 'SKIPPED')
                              )
                          )
                          OR (
                              job.agent_name = 'final_audit'
                              AND (
                                  workflow.workflow_status = 'DROPPED'
                                  OR EXISTS (
                                      SELECT 1 FROM workflow_agent_jobs AS parent
                                      WHERE parent.report_id = job.report_id
                                        AND parent.agent_name = 'debate'
                                        AND parent.status IN ('SUCCEEDED', 'FAILED')
                                  )
                              )
                          )
                      )
                    ORDER BY job.queued_at, job.id
                    FOR UPDATE OF job SKIP LOCKED
                    LIMIT 1
                )
                UPDATE workflow_agent_jobs AS job
                SET status = 'RUNNING',
                    started_at = coalesce(job.started_at, now()),
                    trace_id = %s,
                    request_id = %s,
                    retry_count = 0,
                    input = coalesce(job.input, '{}'::jsonb)
                        || %s::jsonb
                FROM candidate
                WHERE job.id = candidate.id
                RETURNING job.id, job.report_id, job.agent_name, job.trace_id, job.request_id
            '''
            cursor.execute(
                candidate_sql,
                (
                    SEMANTIC_DROP_THRESHOLD,
                    trace_id,
                    request_id,
                    Jsonb({"orchestrator": {"worker_id": self.worker_id}}),
                ),
            )

            row = cursor.fetchone()
            if row is None:
                return None
            job = Job(
                id=int(row["id"]),
                report_id=str(row["report_id"]),
                agent_name=str(row["agent_name"]),
                trace_id=str(row["trace_id"]),
                request_id=str(row["request_id"]),
            )
            cursor.execute(
                '''
                INSERT INTO workflow_events (
                    report_id, agent_job_id, agent_name, source, level,
                    event_type, message, payload, trace_id, request_id
                )
                VALUES (%s, %s, %s, 'orchestrator', 'INFO',
                        'agent.claimed', 'job claimed for dispatch', %s, %s, %s)
                ''',
                (
                    job.report_id,
                    job.id,
                    job.agent_name,
                    Jsonb({"worker_id": self.worker_id}),
                    job.trace_id,
                    job.request_id,
                ),
            )
            return job

    def job_status(self, job_id: int) -> str | None:
        with self._connect() as connection, connection.cursor() as cursor:
            cursor.execute(
                "SELECT status FROM workflow_agent_jobs WHERE id = %s", (job_id,)
            )
            row = cursor.fetchone()
        return None if row is None else str(row["status"])

    def mark_failed(self, job: Job, reason: str, payload: dict[str, Any]) -> None:
        with self._connect() as connection, connection.transaction(), connection.cursor() as cursor:
            cursor.execute(
                '''
                UPDATE workflow_agent_jobs
                SET status = 'FAILED',
                    completed_at = now(),
                    error = %s::jsonb,
                    result_code = '500',
                    result_message = %s
                WHERE id = %s AND status = 'RUNNING'
                ''',
                (Jsonb(payload), reason, job.id),
            )
            if cursor.rowcount:
                cursor.execute(
                    '''
                    INSERT INTO workflow_events (
                        report_id, agent_job_id, agent_name, source, level,
                        event_type, message, payload, trace_id, request_id
                    )
                    VALUES (%s, %s, %s, 'orchestrator', 'ERROR',
                            'agent.error', %s, %s, %s, %s)
                    ''',
                    (
                        job.report_id,
                        job.id,
                        job.agent_name,
                        reason,
                        Jsonb(payload),
                        job.trace_id,
                        job.request_id,
                    ),
                )


@dataclass
class ContainerHandle:
    agent_name: str
    container_name: str
    endpoint: str
    warm: bool
    key_slot: int
    busy: bool = False


@dataclass(frozen=True)
class KeySlot:
    index: int
    api_key: str


class DockerRuntime:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.warm: dict[str, ContainerHandle] = {}
        self.created: dict[str, ContainerHandle] = {}
        self.sequence = 0

    def _run(self, *args: str, check: bool = True) -> str:
        command = [*self.settings.docker_command, *args]
        result = subprocess.run(
            command,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            check=False,
        )
        if check and result.returncode != 0:
            detail = result.stderr.strip() or result.stdout.strip()
            raise RuntimeError(f"docker command failed: {' '.join(command)}: {detail}")
        return result.stdout.strip()

    def _git(self, repo: Path, *args: str, check: bool = True) -> str:
        result = subprocess.run(
            ["git", "-C", str(repo), *args],
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            check=False,
        )
        if check and result.returncode != 0:
            raise RuntimeError(result.stderr.strip() or result.stdout.strip())
        return result.stdout.strip()

    def _sync_repo(self, spec: AgentSpec) -> None:
        if not spec.repo_dir.exists():
            spec.repo_dir.parent.mkdir(parents=True, exist_ok=True)
            subprocess.run(
                ["git", "clone", spec.repo_url, str(spec.repo_dir)],
                check=True,
                text=True,
            )
            return
        if not self.settings.startup_sync:
            return
        if self._git(spec.repo_dir, "status", "--porcelain"):
            LOG.info("%s has local changes; startup pull skipped", spec.name)
            return
        self._git(spec.repo_dir, "fetch", "origin", "--prune", check=False)
        remote_head = self._git(
            spec.repo_dir,
            "symbolic-ref",
            "--short",
            "refs/remotes/origin/HEAD",
            check=False,
        )
        if not remote_head:
            for candidate in ("origin/main", "origin/master"):
                if self._git(
                    spec.repo_dir,
                    "rev-parse",
                    "--verify",
                    "--quiet",
                    candidate,
                    check=False,
                ):
                    remote_head = candidate
                    break
        if not remote_head:
            LOG.warning("%s has no discoverable origin default branch", spec.name)
            return

        local_revision = self._git(spec.repo_dir, "rev-parse", "HEAD")
        remote_revision = self._git(spec.repo_dir, "rev-parse", remote_head)
        if local_revision == remote_revision:
            LOG.info("%s already matches %s", spec.name, remote_head)
            return

        merge_base = self._git(
            spec.repo_dir,
            "merge-base",
            "HEAD",
            remote_head,
            check=False,
        )
        if merge_base != local_revision:
            LOG.warning(
                "%s cannot fast-forward to %s; keeping local HEAD %s",
                spec.name,
                remote_head,
                local_revision[:12],
            )
            return
        LOG.info(
            "fast-forwarding %s from %s to %s (%s)",
            spec.name,
            local_revision[:12],
            remote_revision[:12],
            remote_head,
        )
        self._git(spec.repo_dir, "merge", "--ff-only", remote_head)

    def prepare_external_assets(self) -> None:
        configured_path = os.getenv("FACT_CHECK_REPO_HOST_PATH")
        source_path = (
            Path(configured_path).expanduser().resolve()
            if configured_path
            else self.settings.root / "source-repos" / "curl"
        )
        source_url = os.getenv(
            "FACT_CHECK_REPO_URL", "https://github.com/curl/curl.git"
        )
        if not source_path.exists():
            source_path.parent.mkdir(parents=True, exist_ok=True)
            LOG.info("cloning fact-check source %s into %s", source_url, source_path)
            subprocess.run(
                ["git", "clone", source_url, str(source_path)],
                check=True,
                text=True,
            )
        if not (source_path / ".git").is_dir():
            raise RuntimeError(
                f"FACT_CHECK_REPO_HOST_PATH is not a Git checkout: {source_path}"
            )
        if self.settings.startup_sync and not self._git(
            source_path, "status", "--porcelain"
        ):
            self._git(source_path, "fetch", "origin", "--prune", "--tags", check=False)
            upstream = self._git(
                source_path,
                "rev-parse",
                "--abbrev-ref",
                "--symbolic-full-name",
                "@{upstream}",
                check=False,
            )
            if upstream:
                self._git(source_path, "pull", "--ff-only")
        os.environ["FACT_CHECK_REPO_HOST_PATH"] = str(source_path)
        LOG.info("fact-check source ready at %s", source_path)

    def prepare_images(self) -> None:
        self.prepare_external_assets()
        for spec in self.settings.agents.values():
            self._sync_repo(spec)
            revision = self._git(spec.repo_dir, "rev-parse", "--short=12", "HEAD")
            repository = spec.name.replace("_", "-")
            spec.image_tag = f"local-workflow/{repository}:{revision}"
            LOG.info("building %s from %s", spec.image_tag, spec.repo_dir)
            self._run("build", "--tag", spec.image_tag, str(spec.repo_dir))

    def _agent_environment(
        self, spec: AgentSpec, upstage_api_key: str | None = None
    ) -> dict[str, str]:
        env = {
            "AGENT_NAME": spec.name,
            "ORCHESTRATOR_BASE_URL": self.settings.container_api_base_url,
            "PYTHONUNBUFFERED": "1",
        }
        if spec.name in {"filter", "parser"}:
            env["HUB_BASE_URL"] = (
                f"{self.settings.container_api_base_url}/upstageknu2607"
            )
        if spec.name == "dedup":
            env["API_BASE_URL"] = self.settings.container_api_base_url
        if spec.name in {"fact_check", "debate"}:
            env["DATABASE_URL"] = self.settings.container_api_base_url

        names = {"ORCHESTRATOR_API_KEY"}
        if spec.name in {"filter", "parser", "fact_check", "final_audit"}:
            names.update(
                {
                    "UPSTAGE_BASE_URL",
                    "SOLAR_MODEL",
                }
            )
            if not upstage_api_key:
                raise RuntimeError(f"{spec.name} requires an Upstage API key slot")
            env["UPSTAGE_API_KEY"] = upstage_api_key
        if spec.name == "debate":
            debate_key = os.getenv("DEBATE_LLM_API_KEY", "").strip()
            if not debate_key:
                raise RuntimeError("debate requires DEBATE_LLM_API_KEY")
            env.update(
                {
                    "LLM_API_KEY": debate_key,
                    "LLM_BASE_URL": os.getenv(
                        "DEBATE_LLM_BASE_URL", "https://api.x.ai/v1"
                    ),
                    "LLM_MODEL": os.getenv("DEBATE_LLM_MODEL", "grok-4"),
                }
            )
        if spec.name in {"filter", "parser"}:
            names.update({"DOCUMENT_PARSE_URL", "DOCUMENT_PARSE_MODEL"})
        if spec.name == "fact_check":
            names.update({"REPO_PATH", "REPO_URL", "POC_LLM_TIMEOUT_SECONDS"})

        for name in names:
            value = os.getenv(name)
            if value:
                env[name] = value
        if spec.name == "fact_check" and os.getenv("FACT_CHECK_REPO_HOST_PATH"):
            env["REPO_PATH"] = "/repo"
        if spec.name == "fact_check":
            # The nested PoC container is created by the host Docker daemon. Its
            # bind sources must exist at the same absolute path on host and agent.
            env["POC_WORK_ROOT"] = str((self.settings.root / "poc-runs").resolve())
        return env

    def _launch(
        self,
        spec: AgentSpec,
        warm: bool,
        key_slot: int,
        upstage_api_key: str,
    ) -> ContainerHandle:
        self.sequence += 1
        role = "warm" if warm else "replica"
        name = f"workflow-{spec.name.replace('_', '-')}-{role}-{self.sequence}"
        command = [
            "run",
            "--detach",
            "--rm",
            "--name",
            name,
            "--label",
            "local.workflow.orchestrator=true",
            "--label",
            f"local.workflow.agent={spec.name}",
            "--label",
            f"local.workflow.key-slot={key_slot}",
            "--add-host",
            "host.docker.internal:host-gateway",
            "--publish",
            f"127.0.0.1::{spec.internal_port}",
        ]
        if spec.name == "fact_check":
            source_path = os.getenv("FACT_CHECK_REPO_HOST_PATH")
            if source_path:
                command.extend(
                    ["--volume", f"{Path(source_path).resolve()}:/repo:ro"]
                )
            docker_socket = Path("/var/run/docker.sock")
            if not docker_socket.exists():
                raise RuntimeError(
                    "fact_check PoC execution requires /var/run/docker.sock"
                )
            poc_work_root = (self.settings.root / "poc-runs").resolve()
            poc_work_root.mkdir(parents=True, exist_ok=True)
            command.extend(
                [
                    "--volume",
                    "/var/run/docker.sock:/var/run/docker.sock",
                    "--volume",
                    f"{poc_work_root}:{poc_work_root}",
                ]
            )
        environment = self._agent_environment(spec, upstage_api_key)
        for key, value in environment.items():
            if "\n" in value or "\r" in value:
                raise RuntimeError(f"{key} contains a newline and cannot be passed to Docker")
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            prefix=f"workflow-{spec.name}-",
            suffix=".env",
            delete=False,
        ) as env_file:
            env_file.writelines(
                f"{key}={value}\n" for key, value in sorted(environment.items())
            )
            env_file_path = Path(env_file.name)
        env_file_path.chmod(0o600)
        command.extend(["--env-file", str(env_file_path)])
        command.append(spec.image_tag)
        try:
            self._run(*command)
        finally:
            env_file_path.unlink(missing_ok=True)
        template = (
            "{{(index (index .NetworkSettings.Ports \""
            f"{spec.internal_port}/tcp"
            "\") 0).HostPort}}"
        )
        host_port = self._run("inspect", "--format", template, name)
        handle = ContainerHandle(
            agent_name=spec.name,
            container_name=name,
            endpoint=f"http://127.0.0.1:{host_port}",
            warm=warm,
            key_slot=key_slot,
        )
        self.created[name] = handle
        return handle

    def _health_status(self, handle: ContainerHandle) -> str:
        try:
            response = httpx.get(f"{handle.endpoint}/health", timeout=3.0)
            if response.status_code != 200:
                return ""
            body = response.json()
            return str(body.get("status", "")).strip().lower()
        except (httpx.HTTPError, ValueError):
            return ""

    def _wait_ready(self, handle: ContainerHandle, seconds: float = 30.0) -> bool:
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            if self._health_status(handle) in {"ready", "up"}:
                return True
            time.sleep(0.5)
        return False

    def start_warm_pool(self) -> None:
        primary_key = self.settings.upstage_api_keys[0]
        for spec in self.settings.agents.values():
            handle = self._launch(
                spec,
                warm=True,
                key_slot=1,
                upstage_api_key=primary_key,
            )
            self.warm[spec.name] = handle
            if not self._wait_ready(
                handle, seconds=self.settings.request_timeout_seconds
            ):
                self.stop(handle)
                raise RuntimeError(
                    f"{spec.name} warm container did not become ready"
                )
            LOG.info("%s warm container ready at %s", spec.name, handle.endpoint)

    def acquire(self, agent_name: str, key_slot: KeySlot) -> ContainerHandle:
        spec = self.settings.agents[agent_name]
        handle = self.warm.get(agent_name)
        if handle is None:
            raise RuntimeError(f"{agent_name} warm container is missing")
        if handle.key_slot == key_slot.index and not handle.busy:
            if self._health_status(handle) not in {"ready", "up"} and not self._wait_ready(
                handle, seconds=self.settings.request_timeout_seconds
            ):
                raise RuntimeError(
                    f"{agent_name} warm container did not become ready"
                )
            handle.busy = True
            return handle

        # Slots other than the primary key use a temporary per-job replica.
        replica = self._launch(
            spec,
            warm=False,
            key_slot=key_slot.index,
            upstage_api_key=key_slot.api_key,
        )
        if not self._wait_ready(
            replica, seconds=self.settings.request_timeout_seconds
        ):
            self.stop(replica)
            raise RuntimeError(f"{agent_name} replica did not become ready")
        replica.busy = True
        return replica

    def release(self, handle: ContainerHandle) -> None:
        handle.busy = False
        if not handle.warm:
            self.stop(handle)

    def stop(self, handle: ContainerHandle) -> None:
        self._run("stop", "--time", "10", handle.container_name, check=False)
        self.created.pop(handle.container_name, None)

    def shutdown(self) -> None:
        for handle in list(self.created.values()):
            self.stop(handle)


class Orchestrator:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.database = WorkflowDatabase(settings.database_url, settings.worker_id)
        self.runtime = DockerRuntime(settings)
        self.stop_event = asyncio.Event()
        self.tasks: set[asyncio.Task[None]] = set()
        self.key_slots: asyncio.Queue[KeySlot] = asyncio.Queue()
        for index, api_key in enumerate(settings.upstage_api_keys, start=1):
            self.key_slots.put_nowait(KeySlot(index=index, api_key=api_key))

    async def prepare(self) -> None:
        await asyncio.to_thread(self.database.acquire_single_worker_lock)
        orphaned = await asyncio.to_thread(self.database.recover_orphaned_jobs)
        if orphaned:
            LOG.warning("marked %s orphaned RUNNING jobs as FAILED", orphaned)
        await asyncio.to_thread(self.database.reconcile_failures)
        await asyncio.to_thread(self.runtime.prepare_images)
        await asyncio.to_thread(self.runtime.start_warm_pool)

    async def invoke_agent(
        self, job: Job, handle: ContainerHandle
    ) -> tuple[dict[str, Any], int]:
        payload = {
            "report_id": job.report_id,
            "trace_id": job.trace_id,
            "request_id": job.request_id,
            "agent_job_id": job.id,
        }
        timeout = httpx.Timeout(self.settings.request_timeout_seconds)
        async with httpx.AsyncClient(timeout=timeout) as client:
            response = await client.post(f"{handle.endpoint}/invoke", json=payload)
        try:
            body = response.json()
        except ValueError:
            body = {}
        if not isinstance(body, dict):
            body = {}
        body.setdefault("status_code", response.status_code)
        body.setdefault("message", f"{job.agent_name} returned HTTP {response.status_code}")
        body.setdefault("output", None)
        return body, response.status_code

    @staticmethod
    def output_for_agent(agent_name: str, output: Any) -> dict[str, Any] | None:
        if not isinstance(output, dict):
            return None
        if agent_name == "fact_check" and isinstance(output.get("fact_check"), dict):
            return output["fact_check"]
        return output

    async def record_fallback(
        self,
        job: Job,
        handle: ContainerHandle | None,
        envelope: dict[str, Any],
        http_status: int | None,
        duration_ms: int,
    ) -> None:
        raw_code = envelope.get("status_code", http_status or 500)
        try:
            status_code = int(raw_code)
        except (TypeError, ValueError):
            status_code = http_status or 500
        output = self.output_for_agent(job.agent_name, envelope.get("output"))
        succeeded = 200 <= status_code < 300
        payload = {
            "agent_job_id": job.id,
            "status_code": status_code,
            "message": str(envelope.get("message") or f"{job.agent_name} failed"),
            "output": output if succeeded else None,
            "error": envelope.get("error") if not succeeded else None,
            "endpoint_url": None if handle is None else f"{handle.endpoint}/invoke",
            "request_payload": {
                "report_id": job.report_id,
                "trace_id": job.trace_id,
                "request_id": job.request_id,
                "agent_job_id": job.id,
            },
            "response_payload": envelope,
            "http_status": http_status,
            "trace_id": job.trace_id,
            "request_id": job.request_id,
            "retry_count": 0,
            "duration_ms": duration_ms,
            "token_usage": envelope.get("token_usage") or {},
        }
        path = (
            f"/api/workflows/{job.report_id}"
            f"/agents/{job.agent_name}/invocations"
        )
        try:
            async with httpx.AsyncClient(timeout=20.0) as client:
                response = await client.post(
                    f"{self.settings.api_base_url}{path}", json=payload
                )
                response.raise_for_status()
        except httpx.HTTPError as error:
            reason = f"fallback invocation record failed: {error}"
            await asyncio.to_thread(
                self.database.mark_failed,
                job,
                reason,
                {"type": error.__class__.__name__, "message": str(error)},
            )

    async def dispatch(self, job: Job) -> None:
        started = time.perf_counter()
        handle: ContainerHandle | None = None
        key_slot: KeySlot | None = None
        try:
            key_slot = await self.key_slots.get()
            LOG.info(
                "assigned key_slot=%s job=%s agent=%s",
                key_slot.index,
                job.id,
                job.agent_name,
            )
            await asyncio.to_thread(
                self.database.record_event,
                job,
                "agent.dispatch",
                "dispatching Agent Docker invocation",
                "INFO",
                {
                    "worker_id": self.settings.worker_id,
                    "key_slot": key_slot.index,
                },
            )
            handle = await asyncio.to_thread(
                self.runtime.acquire, job.agent_name, key_slot
            )
            envelope, http_status = await self.invoke_agent(job, handle)
            status = await asyncio.to_thread(self.database.job_status, job.id)
            if status not in TERMINAL_STATUSES:
                await self.record_fallback(
                    job,
                    handle,
                    envelope,
                    http_status,
                    int((time.perf_counter() - started) * 1000),
                )
        except Exception as error:
            envelope = {
                "status_code": 500,
                "message": f"{job.agent_name} dispatch failed: {error}",
                "output": None,
                "error": {"type": error.__class__.__name__, "message": str(error)},
            }
            await self.record_fallback(
                job,
                handle,
                envelope,
                None,
                int((time.perf_counter() - started) * 1000),
            )
        finally:
            if handle is not None:
                await asyncio.to_thread(self.runtime.release, handle)
            if key_slot is not None:
                self.key_slots.put_nowait(key_slot)
                LOG.info("released key_slot=%s job=%s", key_slot.index, job.id)
            await asyncio.to_thread(self.database.reconcile_failures)

    def _track(self, task: asyncio.Task[None]) -> None:
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)

    async def run(self, once: bool = False) -> None:
        await self.prepare()
        try:
            while not self.stop_event.is_set():
                await asyncio.to_thread(self.database.reconcile_failures)
                job = await asyncio.to_thread(
                    self.database.claim_next_job,
                    min(
                        self.settings.max_active_jobs,
                        len(self.settings.upstage_api_keys),
                    ),
                )
                if job is None:
                    if once:
                        return
                    await asyncio.sleep(self.settings.poll_interval_seconds)
                    continue
                LOG.info(
                    "claimed job=%s report=%s agent=%s",
                    job.id,
                    job.report_id,
                    job.agent_name,
                )
                self._track(asyncio.create_task(self.dispatch(job)))
                if once:
                    await asyncio.gather(*self.tasks)
                    return
        finally:
            if self.tasks:
                await asyncio.gather(*self.tasks, return_exceptions=True)
            await asyncio.to_thread(self.runtime.shutdown)
            await asyncio.to_thread(self.database.release_single_worker_lock)

    def request_stop(self) -> None:
        self.stop_event.set()


async def run_main(once: bool) -> None:
    root = Path(__file__).resolve().parents[1]
    settings = Settings.load(root)
    orchestrator = Orchestrator(settings)
    loop = asyncio.get_running_loop()
    for signum in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(signum, orchestrator.request_stop)
        except NotImplementedError:
            pass
    await orchestrator.run(once=once)


def main() -> None:
    parser = argparse.ArgumentParser(description="Local Docker workflow orchestrator")
    parser.add_argument(
        "--once",
        action="store_true",
        help="claim and process at most one eligible workflow Agent job",
    )
    parser.add_argument("--log-level", default=os.getenv("LOG_LEVEL", "INFO"))
    args = parser.parse_args()
    logging.basicConfig(
        level=getattr(logging, str(args.log_level).upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    asyncio.run(run_main(args.once))
