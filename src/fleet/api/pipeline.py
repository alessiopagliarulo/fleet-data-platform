"""Pipeline health: queries against ops.* and dw.fact_trip, plus the overall status rule."""

import asyncio
from datetime import UTC, datetime

LATEST_RUNS = """
SELECT dag_id, task_id, status, started_at, ended_at, rows_written, error FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY dag_id, task_id ORDER BY started_at DESC, run_id DESC) AS rn
  FROM ops.pipeline_runs
) r WHERE rn = 1 ORDER BY dag_id, task_id"""

FAILURES_24H = """
SELECT dag_id, task_id, status, started_at, ended_at, rows_written, error
FROM ops.pipeline_runs
WHERE status = 'failed' AND started_at >= DATEADD(hour, -24, SYSUTCDATETIME())
ORDER BY started_at DESC"""

FRESHNESS = "SELECT source_system, MAX(loaded_at) AS last_loaded_at FROM dw.fact_trip GROUP BY source_system"

LATEST_DQ = """
SELECT check_name, table_name, status, run_at, observed, threshold FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY check_name, table_name ORDER BY run_at DESC, result_id DESC) AS rn
  FROM ops.dq_results
) r WHERE rn = 1 ORDER BY check_name, table_name"""


def overall_status(latest_runs: list[dict], failures_24h: list[dict], dq: list[dict]) -> str:
    if any(r["status"] == "failed" for r in latest_runs) or any(c["status"] == "fail" for c in dq):
        return "failing"
    return "degraded" if failures_24h else "ok"


def _age_seconds(iso: str) -> float:
    return round((datetime.now(UTC).replace(tzinfo=None) - datetime.fromisoformat(iso)).total_seconds(), 1)


async def pipeline_health(pool) -> dict:
    latest, failures, fresh, dq = await asyncio.gather(
        pool.fetch(LATEST_RUNS), pool.fetch(FAILURES_24H), pool.fetch(FRESHNESS), pool.fetch(LATEST_DQ)
    )
    freshness = [
        {**f, "age_seconds": _age_seconds(f["last_loaded_at"])} for f in fresh if f["last_loaded_at"]
    ]
    return {
        "status": overall_status(latest, failures, dq),
        "latest_runs": latest,
        "failures_24h": failures,
        "freshness": freshness,
        "dq_checks": dq,
    }
