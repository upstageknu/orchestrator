#!/usr/bin/env python3
"""Submit every accept dataset text file and monitor the workflows to terminal state."""

from __future__ import annotations

import argparse
import csv
import json
import re
import sys
import time
import urllib.error
import urllib.request
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path


TERMINAL = {"COMPLETED", "DROPPED", "FAILED", "CANCELLED"}
ROOT = Path(__file__).resolve().parents[2]
RESULTS_ROOT = ROOT / "orchestrator" / "results"


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def request_json(api_base: str, method: str, path: str, payload: dict | None = None) -> dict:
    body = None if payload is None else json.dumps(payload).encode("utf-8")
    request = urllib.request.Request(
        api_base.rstrip("/") + path,
        data=body,
        method=method,
        headers={"Content-Type": "application/json"},
    )
    for attempt in range(5):
        try:
            with urllib.request.urlopen(request, timeout=60) as response:
                return json.load(response)
        except (urllib.error.URLError, TimeoutError):
            if attempt == 4:
                raise
            time.sleep(2 ** attempt)
    raise RuntimeError("unreachable")


def natural_key(path: Path) -> tuple:
    return tuple(int(part) if part.isdigit() else part for part in re.split(r"(\d+)", path.name))


def write_json(path: Path, value: object) -> None:
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input_dir", type=Path, help="directory containing accept report TXT files")
    parser.add_argument("--api-base", default="http://127.0.0.1:8000/api")
    parser.add_argument("--expected-count", type=int, default=51)
    args = parser.parse_args()

    files = sorted(args.input_dir.glob("RPT-BATCH-ACCEPT-*.txt"), key=natural_key)
    if len(files) != args.expected_count:
        raise SystemExit(f"expected {args.expected_count} accept files, found {len(files)}")

    batch_id = datetime.now(timezone.utc).strftime("ACCEPT-%Y%m%dT%H%M%SZ")
    result_dir = RESULTS_ROOT / batch_id
    result_dir.mkdir(parents=True)
    (result_dir / "batch_id.txt").write_text(batch_id + "\n", encoding="utf-8")
    (result_dir / "started_at.txt").write_text(utc_now() + "\n", encoding="utf-8")

    rows: list[dict] = []
    for index, path in enumerate(files, 1):
        response = request_json(
            args.api_base,
            "POST",
            "/reports",
            {"raw_report_txt": path.read_text(encoding="utf-8")},
        )
        row = {
            "case_id": f"ACCEPT-{index:02d}",
            "source_filename": path.name,
            "report_id": response["report_id"],
            "submitted_status": response.get("workflow_status", ""),
            "job_count": len(response.get("agent_jobs", [])),
        }
        rows.append(row)
        print(f"SUBMITTED {index:02d}/{args.expected_count} {path.name} -> {row['report_id']}", flush=True)

    with (result_dir / "manifest.csv").open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)

    last_terminal = -1
    statuses: dict[str, str] = {}
    while True:
        details: list[dict] = []
        for row in rows:
            report_id = row["report_id"]
            response = request_json(args.api_base, "GET", f"/workflows/{report_id}")
            workflow = response.get("workflow", response)
            status = workflow.get("workflow_status", "UNKNOWN")
            statuses[report_id] = status
            details.append({
                "case_id": row["case_id"],
                "source_filename": row["source_filename"],
                "report_id": report_id,
                "workflow_status": status,
                "created_at": workflow.get("created_at"),
                "updated_at": workflow.get("updated_at"),
                "completed_at": workflow.get("completed_at"),
            })

        counts = Counter(statuses.values())
        terminal_count = sum(count for status, count in counts.items() if status in TERMINAL)
        progress = {
            "batch_id": batch_id,
            "checked_at": utc_now(),
            "total": len(rows),
            "terminal": terminal_count,
            "status_counts": dict(sorted(counts.items())),
        }
        write_json(result_dir / "progress.json", progress)
        write_json(result_dir / "workflow_results.json", details)
        if terminal_count != last_terminal:
            print(f"PROGRESS {terminal_count}/51 {dict(sorted(counts.items()))}", flush=True)
            last_terminal = terminal_count
        if terminal_count == len(rows):
            break
        time.sleep(10)

    failures: list[dict] = []
    stage_counts: Counter = Counter()
    for row in rows:
        response = request_json(args.api_base, "GET", f"/workflows/{row['report_id']}/jobs")
        jobs = response.get("jobs", response.get("agent_jobs", []))
        for job in jobs:
            stage_counts[(job.get("agent_name", "UNKNOWN"), job.get("status", "UNKNOWN"))] += 1
            if job.get("status") == "FAILED":
                failures.append({
                    "case_id": row["case_id"],
                    "source_filename": row["source_filename"],
                    "report_id": row["report_id"],
                    "agent_name": job.get("agent_name"),
                    "http_status": job.get("http_status"),
                    "result_message": job.get("result_message"),
                    "error": job.get("error"),
                })

    summary = {
        "batch_id": batch_id,
        "started_at": (result_dir / "started_at.txt").read_text().strip(),
        "finished_at": utc_now(),
        "total": len(rows),
        "terminal": len(rows),
        "status_counts": dict(sorted(Counter(statuses.values()).items())),
        "stage_status_counts": {
            f"{agent}:{status}": count
            for (agent, status), count in sorted(stage_counts.items())
        },
        "failed_stage_count": len(failures),
    }
    write_json(result_dir / "summary.json", summary)
    write_json(result_dir / "failed_stages.json", failures)
    (result_dir / "finished_at.txt").write_text(summary["finished_at"] + "\n", encoding="utf-8")
    print("COMPLETE " + json.dumps(summary, ensure_ascii=False), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
