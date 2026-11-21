"""Reload the zone lookup and apply changes to dw.dim_zone as SCD Type 2 rows."""

from _common import DEFAULT_ARGS, START
from airflow.sdk import dag, get_current_context, task

from fleet.pipelines import tasks

DAG_ID = "zone_scd2"


@dag(
    dag_id=DAG_ID,
    schedule=None,
    start_date=START,
    catchup=False,
    default_args=DEFAULT_ARGS,
    params={"demo_rename": False},
    tags=["fleet", "dimension"],
)
def zone_scd2():
    @task
    def merge_zones() -> dict:
        ctx = get_current_context()
        conf = ctx["dag_run"].conf or {}
        demo = bool(conf.get("demo_rename", ctx["params"]["demo_rename"]))
        return tasks.load_zones_and_merge(DAG_ID, ctx["run_id"], demo)

    merge_zones()


zone_scd2()
