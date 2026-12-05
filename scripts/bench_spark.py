"""Spark benchmark: the Scala daily zone aggregation vs the same aggregation as one Trino query.

Needs the stack up with the months loaded (`tlc_backfill`). `--months 2024-01` (default) or a range
`2024-01:2024-12` (one Spark application). Times:
1. the Spark job, end to end (REST submit, cluster start, read raw Parquet, aggregate, write curated);
2. one Trino query computing the same table over lake.raw.yellow_trips;
3. one Trino query computing the same table over the warehouse (dw.fact_trip, SCD2 zone keys).
Then asserts the three agree exactly on every (pickup date, pickup location) zone-day: same key set, same
trips and same revenue to the cent per key (exits nonzero, writing nothing, otherwise).
Writes results/spark_bench.json.
Baseline: same daily zone aggregation as one Trino query over the raw lake.
"""

import argparse
import re
import sys
import time
from collections.abc import Iterable, Sequence
from contextlib import closing
from datetime import date
from decimal import ROUND_HALF_EVEN, Decimal
from pathlib import Path
from typing import Any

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
    # Keyed by the pickup location id (via the SCD2 zone version) so every zone-day lines up with Spark's.
    return _AGG.format(
        day="f.pickup_date_key",
        zone="z.zone_id",
        miles="f.trip_distance_mi",
        minutes="f.duration_min",
        source="dw.dw.fact_trip f JOIN dw.dw.dim_zone z ON z.zone_sk = f.pu_zone_sk",
        where=f"f.source_system = 'tlc' AND f.is_deleted = false "
        f"AND f.pickup_date_key >= {lo} AND f.pickup_date_key < {hi}",
        month_of_day="pickup_date / 100",
    )


ZoneDay = tuple[int, int]  # (pickup date as yyyymmdd, pickup location id)
ZoneDays = dict[ZoneDay, tuple[int, int]]  # zone-day -> (trips, revenue in cents)

METHOD = (
    "zone-days keyed by (pickup date, pickup location id); the warehouse maps pu_zone_sk to the "
    "location id through dim_zone and skips soft-deleted rows (is_deleted = false). Each zone-day "
    "revenue is rounded half even to whole cents: raw fares are doubles holding cent amounts "
    "(raw_fares_not_whole_cents counts any fare more than 1e-6 cents off a whole cent), so float "
    "summation error in Spark and the raw lake is far below half a cent and the rounded sum equals the "
    "warehouse's exact DECIMAL(10,2) sum. Every zone-day must match on trips and cents on all three "
    "sides: exact equality."
)


def cents(value: float | Decimal | None) -> int:
    """A zone-day revenue in whole cents (see METHOD for why rounding a double sum is exact here)."""
    return int((Decimal(value or 0) * 100).to_integral_value(ROUND_HALF_EVEN))


def day_key(day: date | int) -> int:
    return int(day.strftime("%Y%m%d")) if isinstance(day, date) else int(day)


def zone_days(rows: Iterable[Sequence[Any]]) -> ZoneDays:
    """Rows starting (day, location id, trips, revenue) -> {(yyyymmdd, location id): (trips, cents)}."""
    out: ZoneDays = {}
    for day, zone, trips, revenue, *_ in rows:
        key = (day_key(day), int(zone))
        if key in out:
            raise ValueError(f"duplicate zone-day {key}")
        out[key] = (int(trips), cents(revenue))
    return out


def totals(days: ZoneDays) -> dict[str, int | str]:
    revenue_cents = sum(c for _, c in days.values())
    return {
        "rows": len(days),
        "trips": sum(t for t, _ in days.values()),
        "revenue_cents": revenue_cents,
        "revenue": f"{Decimal(revenue_cents).scaleb(-2):.2f}",
    }


def mismatches(sides: dict[str, ZoneDays]) -> list[str]:
    """One line per zone-day where the sides disagree on presence, trips or cents; [] means an exact match."""
    keys = sorted(set().union(*sides.values()))
    out = []
    for key in keys:
        values = [side.get(key) for side in sides.values()]
        if any(v != values[0] for v in values):
            shown = " ".join(
                f"{name}={'missing' if v is None else v}" for name, v in zip(sides, values, strict=True)
            )
            out.append(f"{key[0]} zone {key[1]}: {shown}")
    return out


def finish(
    sides: dict[str, ZoneDays],
    seconds: dict[str, float],
    extra: dict[str, Any],
    directory: Path | None = None,
) -> Path:
    """Exit nonzero and write nothing unless every zone-day matches exactly; else write the results."""
    diffs = mismatches(sides)
    if diffs:
        sys.exit(
            f"{len(diffs)} zone-days do not match exactly, not writing results. First: "
            + "; ".join(diffs[:5])
        )
    spark_s, raw_s = seconds["spark_job"], seconds["trino_over_raw_lake"]
    numbers = {
        **extra,
        **{name: {"seconds": round(seconds[name], 2), **totals(days)} for name, days in sides.items()},
        "zone_days_compared": len(set().union(*sides.values())),
        "zone_days_mismatched": 0,
        "totals_match_exactly": True,
        "method": METHOD,
        "speedup_vs_trino_raw_x": round(raw_s / spark_s, 2) if spark_s else None,
    }
    return write_results(
        "spark_bench",
        "same daily zone aggregation as one Trino query over the raw lake (warm); "
        "Spark time is end to end: submit, cluster start, read, aggregate and write curated Parquet",
        numbers,
        directory,
    )


def timed_query(trino: Any, sql: str) -> tuple[float, ZoneDays]:
    cur = trino.cursor()
    t0 = time.monotonic()
    cur.execute(sql)
    rows = cur.fetchall()
    return time.monotonic() - t0, zone_days(rows)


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
        raw_s, raw = timed_query(trino, raw_q)
        if not raw:
            sys.exit(f"no raw trips for {arg}: run tlc_backfill first")
        timed_query(trino, dw_q)  # warm-up too, so neither Trino number is a cold run
        dw_s, dw = timed_query(trino, dw_q)
        curated = "SELECT pickup_date, pu_zone_id, trips, revenue FROM lake.curated.daily_zone_metrics"
        cur.execute(f"{curated} WHERE {parts}")
        spark = zone_days(cur.fetchall())
        cur.execute(
            "SELECT count(*), count_if(abs(total_amount * 100 - round(total_amount * 100)) > 1e-6) "
            f"FROM lake.raw.yellow_trips WHERE {parts}"
        )
        raw_rows_in_partitions, not_whole_cents = cur.fetchone()

    sides = {"spark_job": spark, "trino_over_raw_lake": raw, "trino_over_warehouse": dw}
    seconds = {"spark_job": spark_s, "trino_over_raw_lake": raw_s, "trino_over_warehouse": dw_s}
    extra = {
        "months": months,
        "raw_rows_in_partitions": raw_rows_in_partitions,
        "raw_fares_not_whole_cents": not_whole_cents,
    }
    path = finish(sides, seconds, extra)
    t = totals(spark)
    print(f"wrote {path}: spark {spark_s:.1f}s, trino raw {raw_s:.1f}s, trino dw {dw_s:.1f}s")
    print(f"all {len(spark)} zone-days match exactly: {t['trips']} trips, revenue {t['revenue']}")
    print(f"raw fares not in whole cents: {not_whole_cents}")


if __name__ == "__main__":
    main()
