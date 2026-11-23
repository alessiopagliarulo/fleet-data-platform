"""One function per Airflow task: connect, run the step, log to ops.pipeline_runs.

The DAG files only call these. Nothing here imports airflow, so tests and scripts can use it too.
"""

from contextlib import closing

from fleet.config import REPO_ROOT, get_settings
from fleet.db import mssql_connect, trino_connect
from fleet.pipelines import cdc, dims, dq, extract, fact, spark_submit, staging
from fleet.pipelines.runlog import run_logged

ETL_QUERY_TIMEOUT_S = 1800  # a month's MERGE runs for minutes; the 30 s default is for API reads


def _dw():
    return closing(mssql_connect(get_settings().mssql_dw_db, "etl", timeout=ETL_QUERY_TIMEOUT_S))


def _ops():
    return closing(mssql_connect(get_settings().mssql_ops_db, "etl", timeout=ETL_QUERY_TIMEOUT_S))


def extract_month(dag_id: str, run_id: str, month: str) -> str:
    with run_logged(dag_id, f"extract[{month}]", run_id) as stats:
        extract.upload_month(month)
        stats.rows_written = 1
    return month


def spark_daily_zone_metrics(dag_id: str, run_id: str, month: str) -> str:
    """Run the Scala job (raw lake -> curated daily zone metrics) on the Spark cluster and wait for it."""
    with run_logged(dag_id, f"spark_daily_zone_metrics[{month}]", run_id) as stats:
        spark_submit.submit_and_wait(month)
        stats.rows_written = 1
    return month


TRINO_SQL_DIR = REPO_ROOT / "sql" / "trino"


def trino_statements() -> list[str]:
    """The lake DDL and partition sync, one statement per file, comments and trailing ';' removed."""
    statements = []
    for path in sorted(TRINO_SQL_DIR.glob("*.sql")):
        lines = [ln for ln in path.read_text().splitlines() if not ln.lstrip().startswith("--")]
        statements.append("\n".join(lines).strip().rstrip(";"))
    return statements


def sync_lake(dag_id: str, run_id: str) -> None:
    """Create the lake table if needed and register new year=/month= partitions (idempotent)."""
    with run_logged(dag_id, "sync_lake", run_id) as stats, closing(trino_connect(catalog="lake")) as trino:
        cur = trino.cursor()
        for sql in trino_statements():
            cur.execute(sql)
            cur.fetchall()
        stats.rows_written = 1


def load_staging_month(dag_id: str, run_id: str, month: str) -> str:
    with run_logged(dag_id, f"load_staging[{month}]", run_id) as stats, _dw() as conn:
        result = staging.load_staging(conn, extract.download_month(month), month, run_id)
        stats.rows_read = stats.rows_written = result["rows"]
    return month


def build_dims(dag_id: str, run_id: str) -> None:
    with run_logged(dag_id, "build_dims", run_id) as stats, _dw() as conn:
        extract.upload_zones()
        stats.rows_read = dims.load_zones_staging(conn, extract.download_zones())
        zones = dims.merge_zones_scd2(conn)
        stats.rows_written = dims.build_dim_date(conn) + zones["new_zones"] + zones["changed_zones"]


def build_fact_month(dag_id: str, run_id: str, month: str) -> str:
    with run_logged(dag_id, f"build_fact[{month}]", run_id) as stats, _dw() as conn:
        result = fact.load_fact_month(conn, month)
        stats.rows_read, stats.rows_written = result["rows_staged"], result["rows_merged"]
    return month


def run_trips_cdc(dag_id: str, run_id: str) -> dict:
    with run_logged(dag_id, "cdc_merge", run_id) as stats, _ops() as ops_conn, _dw() as dw_conn:
        result = cdc.run_cdc(ops_conn, dw_conn, batch_id=f"cdc-{run_id}"[:64])
        stats.rows_read, stats.rows_written = result.rows_read, result.rows_written
    return {"status": result.status, "rows": result.rows_written, "deletes": result.deletes}


def load_zones_and_merge(dag_id: str, run_id: str, demo_rename: bool = False) -> dict:
    with run_logged(dag_id, "zone_scd2", run_id) as stats, _dw() as conn:
        extract.upload_zones()
        stats.rows_read = dims.load_zones_staging(conn, extract.download_zones())
        result = dims.apply_zone_changes(conn) if demo_rename else dims.merge_zones_scd2(conn)
        stats.rows_written = result["new_zones"] + result["changed_zones"]
    return result


def run_data_quality(dag_id: str, run_id: str, months: list[str] | None, freshness_minutes: float | None):
    with run_logged(dag_id, "dq_checks", run_id) as stats, _dw() as conn, closing(trino_connect()) as trino:
        results = dq.run_checks(conn, trino, months, freshness_minutes)
        stats.rows_read = stats.rows_written = len(results)
