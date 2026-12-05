"""Data quality checks. Check functions are pure; collect_* read numbers from the databases."""

import re
from dataclasses import dataclass

from fleet.pipelines.extract import month_file
from fleet.pipelines.fact import month_bounds

MAX_NULL_RATE = 0.01
MAX_NEGATIVE_FARE_RATE = 0.01
# TLC books refunds as negative fares on these payment types (No charge, Dispute, Voided trip), so only
# negatives on other types are defects. 2024-01: 1.26% negative overall, 0.35% outside these types.
REVERSAL_PAYMENT_TYPES = (3, 4, 6)
RECONCILE_TOLERANCE = 0.001  # 0.1%
KEY_COLUMNS = ("pickup_at", "dropoff_at", "total_amount", "trip_distance_mi")


class DataQualityError(Exception):
    pass


@dataclass
class CheckResult:
    check_name: str
    table_name: str
    passed: bool
    observed: float | None
    threshold: float | None
    details: str = ""


def _rate(part: int, total: int) -> float:
    return part / total if total else 0.0


def check_row_count(table: str, scope: str, rows: int, minimum: int = 1) -> CheckResult:
    return CheckResult(f"row_count[{scope}]", table, rows >= minimum, rows, minimum)


def check_null_rate(
    table: str, scope: str, column: str, nulls: int, rows: int, maximum: float = MAX_NULL_RATE
):
    rate = _rate(nulls, rows)
    return CheckResult(
        f"null_rate.{column}[{scope}]", table, rate <= maximum, rate, maximum, f"{nulls}/{rows}"
    )


def check_no_duplicates(table: str, scope: str, duplicate_keys: int) -> CheckResult:
    return CheckResult(f"duplicate_keys[{scope}]", table, duplicate_keys == 0, duplicate_keys, 0)


def check_freshness(table: str, age_minutes: float | None, maximum: float) -> CheckResult:
    ok = age_minutes is not None and age_minutes <= maximum
    return CheckResult("freshness_minutes[ops]", table, ok, age_minutes, maximum)


def check_negative_fare_rate(
    table: str, scope: str, negatives: int, rows: int, maximum: float = MAX_NEGATIVE_FARE_RATE
):
    rate = _rate(negatives, rows)
    return CheckResult(
        f"negative_fare_rate[{scope}]", table, rate <= maximum, rate, maximum, f"{negatives}/{rows}"
    )


def check_reconciliation(
    month: str,
    lake_count: int,
    dw_count: int,
    lake_sum: float,
    dw_sum: float,
    tolerance: float = RECONCILE_TOLERANCE,
    name: str = "reconcile",
    table: str = "lake vs dw.fact_trip",
) -> list[CheckResult]:
    def rel(a: float, b: float) -> float:
        return abs(a - b) / abs(a) if a else float(a != b)

    detail = f"lake={lake_count} dw={dw_count}"
    amount_detail = f"lake={lake_sum:.2f} dw={dw_sum:.2f}"
    c, s = rel(lake_count, dw_count), rel(lake_sum, dw_sum)
    return [
        CheckResult(f"{name}_count[{month}]", table, c <= tolerance, c, tolerance, detail),
        CheckResult(f"{name}_amount[{month}]", table, s <= tolerance, s, tolerance, amount_detail),
    ]


def evaluate_stats(table: str, scope: str, stats: dict) -> list[CheckResult]:
    """Row count, null rates, duplicate keys and negative fares from a collect_*_stats dict."""
    rows = stats["rows"]
    results = [check_row_count(table, scope, rows)]
    results += [check_null_rate(table, scope, c, stats[f"null_{c}"], rows) for c in KEY_COLUMNS]
    results.append(check_no_duplicates(table, scope, stats["duplicate_keys"]))
    results.append(check_negative_fare_rate(table, scope, stats["negative_fares"], rows))
    return results


def _stats_from_row(row) -> dict:
    keys = ["rows", *[f"null_{c}" for c in KEY_COLUMNS], "negative_fares", "duplicate_keys"]
    return {k: int(v or 0) for k, v in zip(keys, row, strict=True)}


def _stats_sql(table: str, key: str, where: str) -> str:
    nulls = ", ".join(f"SUM(CASE WHEN {c} IS NULL THEN 1 ELSE 0 END)" for c in KEY_COLUMNS)
    return (
        f"SELECT COUNT(*), {nulls}, SUM(CASE WHEN fare_amount < 0 AND ISNULL(payment_type_id, 0) "
        f"NOT IN ({', '.join(map(str, REVERSAL_PAYMENT_TYPES))}) THEN 1 ELSE 0 END), "
        f"COUNT(*) - COUNT(DISTINCT {key}) FROM {table} WHERE {where}"
    )


def collect_staging_stats(conn, source_file: str) -> dict:
    cur = conn.cursor()
    cur.execute(_stats_sql("staging.yellow_trips", "source_row", "source_file = %s"), (source_file,))
    return _stats_from_row(cur.fetchone())


def collect_fact_stats(conn, month: str) -> dict:
    start, end = month_bounds(month)
    lo, hi = int(start.strftime("%Y%m%d")), int(end.strftime("%Y%m%d"))
    where = "source_system = 'tlc' AND pickup_date_key >= %s AND pickup_date_key < %s"
    cur = conn.cursor()
    cur.execute(_stats_sql("dw.fact_trip", "source_trip_id", where), (lo, hi))
    return _stats_from_row(cur.fetchone())


def collect_ops_age_minutes(conn) -> float | None:
    cur = conn.cursor()
    cur.execute(
        "SELECT DATEDIFF(SECOND, MAX(loaded_at), SYSUTCDATETIME()) / 60.0 FROM dw.fact_trip "
        "WHERE source_system = 'ops'"
    )
    v = cur.fetchone()[0]
    return None if v is None else float(v)


def collect_reconciliation(trino_conn, month: str) -> tuple[int, int, float, float]:
    """(lake_count, dw_count, lake_sum, dw_sum) for one month, both read through Trino."""
    start, end = month_bounds(month)
    year, mm = start.year, start.month
    lo, hi = int(start.strftime("%Y%m%d")), int(end.strftime("%Y%m%d"))
    cur = trino_conn.cursor()
    cur.execute(
        "SELECT count(*), coalesce(sum(total_amount), 0) FROM lake.raw.yellow_trips "
        f"WHERE year = {year} AND month = {mm} "
        f"AND tpep_pickup_datetime >= TIMESTAMP '{start} 00:00:00' "
        f"AND tpep_pickup_datetime < TIMESTAMP '{end} 00:00:00'"
    )
    lake_count, lake_sum = cur.fetchone()
    cur.execute(
        "SELECT count(*), coalesce(sum(total_amount), 0) FROM dw.dw.fact_trip "
        f"WHERE source_system = 'tlc' AND pickup_date_key >= {lo} AND pickup_date_key < {hi}"
    )
    dw_count, dw_sum = cur.fetchone()
    return int(lake_count), int(dw_count), float(lake_sum), float(dw_sum)


def check_curated_reconciliation(
    month: str, curated: tuple[int, float], dw: tuple[int, float], tolerance: float = RECONCILE_TOLERANCE
) -> list[CheckResult]:
    """Spark's curated daily_zone_metrics totals (trips, revenue) against dw.fact_trip.

    A month Spark never wrote has no curated rows: pass with a note, so only months Spark wrote are reconciled
    (the backfill task itself fails when the job fails).
    """
    if curated[0] == 0:
        return [
            CheckResult(
                f"reconcile_curated[{month}]",
                "curated vs dw.fact_trip",
                True,
                None,
                None,
                "no curated partition",
            )
        ]
    return check_reconciliation(
        month, curated[0], dw[0], curated[1], dw[1], tolerance, "reconcile_curated", "curated vs dw.fact_trip"
    )


def collect_curated_reconciliation(trino_conn, month: str) -> tuple[tuple[int, float], tuple[int, float]]:
    """(trips, revenue) in lake.curated.daily_zone_metrics and (trips, total_amount) in dw.fact_trip."""
    start, end = month_bounds(month)
    lo, hi = int(start.strftime("%Y%m%d")), int(end.strftime("%Y%m%d"))
    cur = trino_conn.cursor()
    cur.execute(
        "SELECT c.trips, c.revenue, d.trips, d.revenue FROM "
        "(SELECT coalesce(sum(trips), 0) AS trips, coalesce(sum(revenue), 0) AS revenue "
        f"FROM lake.curated.daily_zone_metrics WHERE year = {start.year} AND month = {start.month}) c, "
        "(SELECT count(*) AS trips, coalesce(sum(total_amount), 0) AS revenue FROM dw.dw.fact_trip "
        f"WHERE source_system = 'tlc' AND pickup_date_key >= {lo} AND pickup_date_key < {hi}) d"
    )
    c_trips, c_rev, d_trips, d_rev = cur.fetchone()
    return (int(c_trips), float(c_rev)), (int(d_trips), float(d_rev))


def loaded_months(conn) -> list[str]:
    cur = conn.cursor()
    cur.execute(
        "SELECT DISTINCT source_file FROM staging.yellow_trips WHERE source_file LIKE 'yellow_tripdata_%'"
    )
    found = (re.search(r"(\d{4}-\d{2})", r[0]) for r in cur.fetchall())
    return sorted(m.group(1) for m in found if m)


def record_results(conn, results: list[CheckResult]) -> None:
    cur = conn.cursor()
    for r in results:
        cur.execute(
            "INSERT INTO ops.dq_results (check_name, table_name, status, observed, threshold, details) "
            "VALUES (%s, %s, %s, %s, %s, %s)",
            (r.check_name, r.table_name, "pass" if r.passed else "fail", r.observed, r.threshold, r.details),
        )
    conn.commit()


def month_checks(dw_conn, trino_conn, month: str) -> list[CheckResult]:
    """Row-level checks on staging and dw.fact_trip, then lake-vs-warehouse reconciliations, for a month."""
    results = evaluate_stats("staging.yellow_trips", month, collect_staging_stats(dw_conn, month_file(month)))
    results += evaluate_stats("dw.fact_trip", month, collect_fact_stats(dw_conn, month))
    results += check_reconciliation(month, *collect_reconciliation(trino_conn, month))
    results += check_curated_reconciliation(month, *collect_curated_reconciliation(trino_conn, month))
    return results


def run_checks(dw_conn, trino_conn, months: list[str] | None = None, freshness_minutes: float | None = None):
    """Run every check, record each result, raise DataQualityError if any failed."""
    months = months or loaded_months(dw_conn)
    if not months:
        raise DataQualityError("no loaded months found in staging")
    results: list[CheckResult] = []
    for month in months:
        results += month_checks(dw_conn, trino_conn, month)
    if freshness_minutes is not None:
        results.append(check_freshness("dw.fact_trip", collect_ops_age_minutes(dw_conn), freshness_minutes))
    record_results(dw_conn, results)
    failed = [r for r in results if not r.passed]
    if failed:
        lines = "; ".join(f"{r.check_name} observed={r.observed} limit={r.threshold}" for r in failed)
        raise DataQualityError(f"{len(failed)} of {len(results)} checks failed: {lines}")
    return results
