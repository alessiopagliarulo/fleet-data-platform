"""Backfill TLC months: download -> lake -> staging -> dims -> fact, one mapped task set per month."""

from _common import DEFAULT_ARGS, START
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import dag, get_current_context, task

from fleet.pipelines import tasks

DAG_ID = "tlc_backfill"


def _run_id() -> str:
    return get_current_context()["run_id"]


@dag(
    dag_id=DAG_ID,
    schedule=None,
    start_date=START,
    catchup=False,
    default_args=DEFAULT_ARGS,
    params={"months": ["2024-01"]},
    tags=["fleet", "batch"],
)
def tlc_backfill():
    @task
    def list_months() -> list[str]:
        ctx = get_current_context()
        conf = ctx["dag_run"].conf or {}
        return list(conf.get("months") or ctx["params"]["months"])

    @task
    def build_dims() -> None:
        tasks.build_dims(DAG_ID, _run_id())

    @task
    def extract(month: str) -> str:
        return tasks.extract_month(DAG_ID, _run_id(), month)

    @task
    def load_staging(month: str) -> str:
        return tasks.load_staging_month(DAG_ID, _run_id(), month)

    @task(max_active_tis_per_dag=1)  # the 2-core worker fits one driver plus one executor, not two jobs
    def spark_zone_metrics(month: str) -> str:
        return tasks.spark_daily_zone_metrics(DAG_ID, _run_id(), month)

    @task
    def sync_lake(_months: list[str]) -> None:
        tasks.sync_lake(DAG_ID, _run_id())

    @task
    def build_fact(month: str) -> str:
        return tasks.build_fact_month(DAG_ID, _run_id(), month)

    months = list_months()
    dims = build_dims()
    extracted = extract.expand(month=months)
    # Spark writes lake/curated, so the Trino sync (which also registers its partitions) runs after it.
    lake = sync_lake(spark_zone_metrics.expand(month=extracted))
    facts = build_fact.expand(month=load_staging.expand(month=extracted))
    dims >> facts
    # Freshness only matters for the live ops feed, so the post-backfill run skips it.
    [facts, lake] >> TriggerDagRunOperator(
        task_id="trigger_data_quality", trigger_dag_id="data_quality", conf={"freshness_minutes": None}
    )


tlc_backfill()
