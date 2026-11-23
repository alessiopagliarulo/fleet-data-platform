"""Spark benchmark: the Scala daily zone aggregation vs the same aggregation as one Trino query.

Needs the stack up with 2024-01 loaded (`tlc_backfill`). Times, for the month 2024-01:
1. the Spark job, end to end (REST submit, cluster start, read raw Parquet, aggregate, write curated);
2. one Trino query computing the same table over lake.raw.yellow_trips;
3. one Trino query computing the same table over the warehouse (dw.fact_trip, SCD2 zone keys).
Then compares trips and revenue totals. Writes results/spark_bench.json.
Baseline: same daily zone aggregation as one Trino query over the raw lake.
"""

import sys
import time
from contextlib import closing

from fleet.db import trino_connect
from fleet.pipelines import dq, spark_submit, tasks
from fleet.pipelines.results import write_results

MONTH = "2024-01"

# Same columns as the Spark job: daily per zone metrics, rolling 7 row trips and a daily revenue rank.
_AGG = """
WITH daily AS (
    SELECT {day} AS pickup_date, {zone} AS zone, count(*) AS trips, sum(total_amount) AS revenue,
           sum({miles}) AS miles, avg({minutes}) AS avg_duration_min
    FROM {source} WHERE {where} GROUP BY 1, 2
)
SELECT pickup_date, zone, trips, revenue, miles, avg_duration_min,
       revenue / nullif(miles, 0) AS revenue_per_mile,
       sum(trips) OVER (PARTITION BY zone ORDER BY pickup_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) AS trips_rolling_7d,
       rank() OVER (PARTITION BY pickup_date ORDER BY revenue DESC) AS revenue_rank
FROM daily
"""  # noqa: E501

RAW_SQL = _AGG.format(
    day="CAST(tpep_pickup_datetime AS DATE)",
    zone="pulocationid",
    miles="trip_distance",
    minutes="CASE WHEN tpep_dropoff_datetime >= tpep_pickup_datetime "
    "THEN date_diff('second', tpep_pickup_datetime, tpep_dropoff_datetime) / 60.0 END",
    source="lake.raw.yellow_trips",
    where="year = 2024 AND month = 1 AND tpep_pickup_datetime >= TIMESTAMP '2024-01-01 00:00:00' "
    "AND tpep_pickup_datetime < TIMESTAMP '2024-02-01 00:00:00'",
)
DW_SQL = _AGG.format(
    day="pickup_date_key",
    zone="pu_zone_sk",
    miles="trip_distance_mi",
    minutes="duration_min",
    source="dw.dw.fact_trip",
    where="source_system = 'tlc' AND pickup_date_key >= 20240101 AND pickup_date_key < 20240201",
)


def timed_query(trino, sql: str) -> dict:
    cur = trino.cursor()
    t0 = time.monotonic()
    cur.execute(sql)
    rows = cur.fetchall()
    seconds = time.monotonic() - t0
    return {
        "seconds": round(seconds, 2),
        "rows": len(rows),
        "trips": sum(r[2] for r in rows),
        "revenue": round(float(sum(r[3] or 0 for r in rows)), 2),
    }


def main() -> None:
    t0 = time.monotonic()
    spark_submit.submit_and_wait(MONTH)
    spark_s = time.monotonic() - t0

    with closing(trino_connect()) as trino:
        cur = trino.cursor()
        for sql in tasks.trino_statements():
            cur.execute(sql)  # idempotent: registers the partition Spark just wrote
            cur.fetchall()
        timed_query(trino, RAW_SQL)  # warm-up: file listing and metadata caches, so the timed run is fair
        raw = timed_query(trino, RAW_SQL)
        if raw["trips"] <= 0:
            sys.exit("no raw trips for 2024-01: run tlc_backfill first")
        dw = timed_query(trino, DW_SQL)
        (c_trips, c_rev), _ = dq.collect_curated_reconciliation(trino, MONTH)
        cur.execute("SELECT count(*) FROM lake.curated.daily_zone_metrics WHERE year = 2024 AND month = 1")
        curated_rows = cur.fetchone()[0]

    spark = {"seconds": round(spark_s, 2), "rows": curated_rows, "trips": c_trips, "revenue": round(c_rev, 2)}
    tol = dq.RECONCILE_TOLERANCE
    match = all(
        abs(spark[k] - other[k]) <= tol * abs(other[k]) for other in (raw, dw) for k in ("trips", "revenue")
    )
    if not match:
        sys.exit(f"totals do not match, not writing results: spark={spark} raw={raw} dw={dw}")
    numbers = {
        "month": MONTH,
        "spark_job": spark,
        "trino_over_raw_lake": raw,
        "trino_over_warehouse": dw,
        "totals_match_within_tolerance": match,
        "tolerance": tol,
        "speedup_vs_trino_raw_x": round(raw["seconds"] / spark["seconds"], 2) if spark["seconds"] else None,
    }
    path = write_results(
        "spark_bench", "same daily zone aggregation as one Trino query over the raw lake", numbers
    )
    print(f"wrote {path}: spark {spark_s:.1f}s, trino raw {raw['seconds']}s, trino dw {dw['seconds']}s")
    print(f"totals match: {match}")


if __name__ == "__main__":
    main()
