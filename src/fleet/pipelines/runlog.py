"""Run logging to ops.pipeline_runs.

The log row is written on its own autocommit connection, so a failed task's rolled-back work
never erases the record that it failed.
"""

from collections.abc import Callable, Iterator
from contextlib import closing, contextmanager
from dataclasses import dataclass

from fleet.config import get_settings
from fleet.db import mssql_connect

MAX_ERROR_CHARS = 4000


def _log_conn():
    return mssql_connect(get_settings().mssql_dw_db, "etl", autocommit=True)


@dataclass
class RunStats:
    run_id: int | None = None
    rows_read: int = 0
    rows_written: int = 0


@contextmanager
def run_logged(
    dag_id: str,
    task_id: str,
    airflow_run_id: str | None = None,
    connect: Callable = _log_conn,
) -> Iterator[RunStats]:
    """Insert a 'running' row, yield stats for the task to fill, then mark success or failed."""
    stats = RunStats()
    with closing(connect()) as conn:
        cur = conn.cursor()
        cur.execute(
            "INSERT INTO ops.pipeline_runs (dag_id, task_id, airflow_run_id, started_at, status) "
            "OUTPUT INSERTED.run_id VALUES (%s, %s, %s, SYSUTCDATETIME(), 'running')",
            (dag_id, task_id, airflow_run_id),
        )
        stats.run_id = int(cur.fetchone()[0])
        error = None
        try:
            yield stats
        except BaseException as exc:
            error = f"{type(exc).__name__}: {exc}"[:MAX_ERROR_CHARS]
            raise
        finally:
            cur.execute(
                "UPDATE ops.pipeline_runs SET ended_at = SYSUTCDATETIME(), status = %s, rows_read = %s, "
                "rows_written = %s, error = %s WHERE run_id = %s",
                ("failed" if error else "success", stats.rows_read, stats.rows_written, error, stats.run_id),
            )


def airflow_failure_callback(context: dict, connect: Callable = _log_conn) -> None:
    """DAG on_failure_callback. Catches failures the task wrapper cannot see (killed worker, timeout).

    Marks any run still 'running' for this task as failed; otherwise inserts a failed row.
    """
    dag_id, task_id, run_id = context["dag"].dag_id, context["task_instance"].task_id, context["run_id"]
    exc = context.get("exception")
    error = f"{type(exc).__name__}: {exc}"[:MAX_ERROR_CHARS]
    with closing(connect()) as conn:
        cur = conn.cursor()
        cur.execute(
            "UPDATE ops.pipeline_runs SET ended_at = SYSUTCDATETIME(), status = 'failed', error = %s "
            "WHERE dag_id = %s AND airflow_run_id = %s AND status = 'running' AND task_id LIKE %s",
            (error, dag_id, run_id, task_id + "%"),
        )
        if cur.rowcount == 0:
            cur.execute(
                "INSERT INTO ops.pipeline_runs (dag_id, task_id, airflow_run_id, started_at, ended_at, "
                "status, error) SELECT %s, %s, %s, SYSUTCDATETIME(), SYSUTCDATETIME(), 'failed', %s "
                "WHERE NOT EXISTS (SELECT 1 FROM ops.pipeline_runs WHERE dag_id = %s AND "
                "airflow_run_id = %s AND task_id LIKE %s AND status = 'failed')",
                (dag_id, task_id, run_id, error, dag_id, run_id, task_id + "%"),
            )
