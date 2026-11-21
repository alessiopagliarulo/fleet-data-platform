"""Shared DAG defaults. Logic lives in fleet.pipelines; DAG files only wire tasks together."""

from datetime import datetime, timedelta

from fleet.pipelines.runlog import airflow_failure_callback

START = datetime(2024, 1, 1)

DEFAULT_ARGS = {
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
    "on_failure_callback": airflow_failure_callback,
}
