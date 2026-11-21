"""Every 5 minutes: apply CDC changes from fleet_ops.dbo.trips to dw.fact_trip."""

from _common import DEFAULT_ARGS, START
from airflow.sdk import dag, get_current_context, task

from fleet.pipelines import tasks

DAG_ID = "trips_cdc"


@dag(
    dag_id=DAG_ID,
    schedule="*/5 * * * *",
    start_date=START,
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["fleet", "cdc"],
)
def trips_cdc():
    @task
    def cdc_merge() -> dict:
        return tasks.run_trips_cdc(DAG_ID, get_current_context()["run_id"])

    cdc_merge()


trips_cdc()
