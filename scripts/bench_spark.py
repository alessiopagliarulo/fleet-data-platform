"""Spark benchmark: the Scala daily zone aggregation vs the same aggregation as one Trino query.

Needs the stack up with the months loaded (`tlc_backfill`). `--months 2024-01` (default) or a range
`2024-01:2024-12` (one Spark application). Times:
1. the Spark job, end to end (REST submit, cluster start, read raw Parquet, aggregate, write curated);
2. one Trino query computing the same table over lake.raw.yellow_trips;
3. one Trino query computing the same table over the warehouse (dw.fact_trip, SCD2 zone keys).
Then asserts the three agree exactly on rows, trips and revenue to the cent (exits nonzero otherwise).
Writes results/spark_bench.json.
Baseline: same daily zone aggregation as one Trino query over the raw lake.
"""

import argparse
import re
import sys
import time
from contextlib import closing
from decimal import ROUND_HALF_EVEN, Decimal

from fleet.db import trino_connect
from fleet.pipelines import spark_submit, tasks
from fleet.pipelines.results import write_results

# Same columns as the Spark job: daily per zone metrics, rolling 7 row trips and a daily revenue rank.
_AGG = """
WITH daily AS (
    SELECT {day} AS pickup_date, {zone} AS zone, count(*) AS trips, sum(total_amount) AS revenue,
           sum({miles}) AS miles, avg({minutes}) AS avg_duration_min
    FROM {source} WHERE {where} GROUP BY 1, 2
)
SELECT pickup_date, zone, trips, revenue, miles, avg_duration_min,
       revenue / nullif(miles, 0) AS revenue_per_mile,
       sum(trips) OVER (PARTITION BY zone, {month_of_day} ORDER BY pickup_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) AS trips_rolling_7d,
       rank() OVER (PARTITION BY pickup_date ORDER BY revenue DESC) AS revenue_rank
FROM daily
"""  # noqa: E501


def expand(months: str) -> list[str]:
    """'2024-01' or inclusive '2024-01:2024-12' -> ['2024-01', ...]."""
    if not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])(:\d{4}-(0[1-9]|1[0-2]))?", months):
        raise ValueError(f"expected YYYY-MM or YYYY-MM:YYYY-MM, got {months!r}")
    first, _, last = months.partition(":")
    y, m = map(int, first.split("-"))
    ly, lm = map(int, (last or first).split("-"))
    out = []
    while (y, m) <= (ly, lm):
        out.append(f"{y}-{m:02d}")
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    if not out:
        raise ValueError(f"empty month range: {months}")
    return out


def partitions(months: list[str]) -> str:
    """Hive partition predicate for the months (lets Trino prune to just those files)."""
    return " OR ".join(f"(year = {int(m[:4])} AND month = {int(m[5:])})" for m in months)


def raw_sql(months: list[str]) -> str:
    """Per file month, the same pickup filter the Spark job applies."""
    bounds = " OR ".join(
        f"(year = {y} AND month = {mo} AND tpep_pickup_datetime >= TIMESTAMP '{y}-{mo:02d}-01 00:00:00' "
        f"AND tpep_pickup_datetime < TIMESTAMP '{y + (mo == 12)}-{mo % 12 + 1:02d}-01 00:00:00')"
        for y, mo in ((int(m[:4]), int(m[5:])) for m in months)
    )
    return _AGG.format(
        day="CAST(tpep_pickup_datetime AS DATE)",
        zone="pulocationid",
        miles="trip_distance",
        minutes="CASE WHEN tpep_dropoff_datetime >= tpep_pickup_datetime "
        "THEN date_diff('second', tpep_pickup_datetime, tpep_dropoff_datetime) / 60.0 END",
        source="lake.raw.yellow_trips",
        where=bounds,
        month_of_day="date_trunc('month', pickup_date)",
    )


def dw_sql(months: list[str]) -> str:
    first, last = months[0], months[-1]
    lo = int(first.replace("-", "") + "01")
    ly, lm = int(last[:4]), int(last[5:])
    hi = int(f"{ly + (lm == 12)}{lm % 12 + 1:02d}01")
    return _AGG.format(
        day="pickup_date_key",
        zone="pu_zone_sk",
        miles="trip_distance_mi",
        minutes="duration_min",
        source="dw.dw.fact_trip",
        where=f"source_system = 'tlc' AND pickup_date_key >= {lo} AND pickup_date_key < {hi}",
        month_of_day="pickup_date / 100",
    )


def cents(value) -> int:
    """A zone-day revenue in whole cents. Every fare is in cents, so a double sum (Spark, raw lake) is off by
    float error far below half a cent and rounds to the same integer as the warehouse's DECIMAL(10,2) sum."""
    return int((Decimal(value or 0) * 100).to_integral_value(ROUND_HALF_EVEN))


def totals(rows) -> dict:
    """(trips, revenue) per zone-day -> row count, trips and revenue as exact integer cents."""
    rows = list(rows)
    revenue_cents = sum(cents(revenue) for _, revenue in rows)
    return {
        "rows": len(rows),
        "trips": sum(int(trips) for trips, _ in rows),
        "revenue_cents": revenue_cents,
        "revenue": f"{Decimal(revenue_cents).scaleb(-2):.2f}",
    }


def mismatches(sides: dict[str, dict]) -> list[str]:
    """Every side must equal the first exactly on rows, trips and revenue cents; [] means an exact match."""
    (ref_name, ref), *others = sides.items()
    return [
        f"{key}: {name}={side[key]} != {ref_name}={ref[key]}"
        for key in ("rows", "trips", "revenue_cents")
        for name, side in others
        if side[key] != ref[key]
    ]


def timed_query(trino, sql: str) -> dict:
    cur = trino.cursor()
    t0 = time.monotonic()
    cur.execute(sql)
    rows = cur.fetchall()
    seconds = time.monotonic() - t0
    return {"seconds": round(seconds, 2), **totals((r[2], r[3]) for r in rows)}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--months", default="2024-01", help="YYYY-MM or inclusive range YYYY-MM:YYYY-MM")
    arg = ap.parse_args().months
    months = expand(arg)
    raw_q, dw_q, parts = raw_sql(months), dw_sql(months), partitions(months)
    t0 = time.monotonic()
    spark_submit.submit_and_wait(arg)
    spark_s = time.monotonic() - t0

    with closing(trino_connect()) as trino:
        cur = trino.cursor()
        for sql in tasks.trino_statements():
            cur.execute(sql)  # idempotent: registers the partition Spark just wrote
            cur.fetchall()
        timed_query(trino, raw_q)  # warm-up: file listing and metadata caches, so the timed run is fair
        raw = timed_query(trino, raw_q)
        if raw["trips"] <= 0:
            sys.exit(f"no raw trips for {arg}: run tlc_backfill first")
        timed_query(trino, dw_q)  # warm-up too, so neither Trino number is a cold run
        dw = timed_query(trino, dw_q)
        cur.execute(f"SELECT trips, revenue FROM lake.curated.daily_zone_metrics WHERE {parts}")
        curated = totals(cur.fetchall())
        cur.execute(f"SELECT count(*) FROM lake.raw.yellow_trips WHERE {parts}")
        raw_rows_in_partitions = cur.fetchone()[0]

    spark = {"seconds": round(spark_s, 2), **curated}
    diffs = mismatches({"spark_job": spark, "trino_over_raw_lake": raw, "trino_over_warehouse": dw})
    if diffs:
        sys.exit(f"totals do not match exactly, not writing results: {'; '.join(diffs)}")
    numbers = {
        "months": months,
        "raw_rows_in_partitions": raw_rows_in_partitions,
        "spark_job": spark,
        "trino_over_raw_lake": raw,
        "trino_over_warehouse": dw,
        "totals_match_exactly": True,
        "speedup_vs_trino_raw_x": round(raw["seconds"] / spark["seconds"], 2) if spark["seconds"] else None,
    }
    path = write_results(
        "spark_bench",
        "same daily zone aggregation as one Trino query over the raw lake (warm); "
        "Spark time is end to end: submit, cluster start, read, aggregate and write curated Parquet",
        numbers,
    )
    print(f"wrote {path}: spark {spark_s:.1f}s, trino raw {raw['seconds']}s, trino dw {dw['seconds']}s")
    print(f"totals match exactly: {spark['rows']} rows, {spark['trips']} trips, revenue {spark['revenue']}")


if __name__ == "__main__":
    main()
