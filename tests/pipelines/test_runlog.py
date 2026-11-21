from types import SimpleNamespace

import pytest

from fleet.pipelines.runlog import airflow_failure_callback, run_logged
from tests.pipelines.fakes import FakeConn


def conn_factory(conn):
    return lambda: conn


def test_success_marks_row_with_counts():
    conn = FakeConn([("INSERT INTO ops.pipeline_runs", [(42,)])])
    with run_logged("d", "t", "run1", conn_factory(conn)) as stats:
        stats.rows_read, stats.rows_written = 10, 9
    sql, params = conn.log[-1]
    assert "UPDATE ops.pipeline_runs" in sql
    assert params == ("success", 10, 9, None, 42)


def test_failure_records_error_and_reraises():
    conn = FakeConn([("INSERT INTO ops.pipeline_runs", [(7,)])])
    with pytest.raises(ValueError), run_logged("d", "t", "run1", conn_factory(conn)):
        raise ValueError("boom")
    status, _, _, error, run_id = conn.log[-1][1]
    assert status == "failed" and "ValueError: boom" in error and run_id == 7


def test_failure_callback_updates_running_row_or_inserts():
    ctx = {
        "dag": SimpleNamespace(dag_id="d"), "task_instance": SimpleNamespace(task_id="t"),
        "run_id": "r", "exception": RuntimeError("killed"),
    }  # fmt: skip
    conn = FakeConn([("UPDATE ops.pipeline_runs", [])])  # rowcount 0: nothing was running
    airflow_failure_callback(ctx, conn_factory(conn))
    assert conn.statements("INSERT INTO ops.pipeline_runs")
    conn = FakeConn([("UPDATE ops.pipeline_runs", [(1,)])])
    airflow_failure_callback(ctx, conn_factory(conn))
    assert not conn.statements("INSERT INTO ops.pipeline_runs")
