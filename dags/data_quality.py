"""Data quality checks; any failed check fails the task. Conf: months (list), freshness_minutes."""

from _common import DEFAULT_ARGS, START
from airflow.sdk import dag, get_current_context, task

from fleet.pipelines import tasks

DAG_ID = "data_quality"


@dag(
    dag_id=DAG_ID,
    schedule=None,
    start_date=START,
    catchup=False,
    default_args={**DEFAULT_ARGS, "retries": 0},
    params={"months": None, "freshness_minutes": 30},
    tags=["fleet", "quality"],
)
def data_quality():
    @task
    def run_checks() -> None:
        ctx = get_current_context()
        conf = ctx["dag_run"].conf or {}
        params = {**ctx["params"], **conf}
        tasks.run_data_quality(DAG_ID, ctx["run_id"], params["months"], params["freshness_minutes"])

    run_checks()


data_quality()
