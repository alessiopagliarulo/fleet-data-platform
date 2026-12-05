# ruff: noqa: E501, S311  (long SQL strings; seeded RNG is not security related)
"""Data quality report: checks on the clean data, then 4 seeded defects, each attributed to the check that caught it.

Needs the stack up with 2024-01 backfilled. Defects:
- duplicate_rows, null_pickups, negative_fares: one small staging batch each (own source_file), plus a clean
  control batch. Row-level checks must catch them. The batches are deleted at the end.
- double_loaded_day: dw.fact_trip gets 2024-01-15 loaded a second time (new source_trip_ids, so no duplicate
  keys and no other row-level symptom). Only lake-vs-warehouse reconciliation can catch it. The copied rows are
  marked by batch_id, committed (Trino reads SQL Server over its own connection), then deleted; the month's
  row count and revenue are checked to match the pre-seed values, else the script fails.
  CDC (trips_cdc) only merges source_system 'ops' and the TLC backfill MERGE matches positive source_trip_ids,
  so neither touches the marked rows (negative source_trip_ids). While the defect is live (a few minutes),
  other warehouse readers (API, agent, a manual data_quality DAG run) see the doubled day, so run this with
  nothing else reading 2024-01. A hard kill in that window leaves the marked rows until the next run, which
  deletes them first.
Writes results/dq_report.json.
"""

import random
from collections.abc import Iterator
from contextlib import closing, contextmanager
from datetime import datetime, timedelta

from fleet.config import get_settings
from fleet.db import mssql_connect, trino_connect
from fleet.pipelines import dq
from fleet.pipelines.bulk import insert_rows
from fleet.pipelines.fact import month_bounds
from fleet.pipelines.results import write_results
from fleet.pipelines.staging import STAGING_COLUMNS

ROWS = 1000
# defect -> the row-level checks that must catch it
STAGING_DEFECTS = {
    "duplicate_rows": {"duplicate_keys"},
    "null_pickups": {"null_rate.pickup_at"},
    "negative_fares": {"negative_fare_rate"},
}
STAGING_SEEDED = {
    "duplicate_rows": "50 of 1000 staged rows repeat an earlier source_row",
    "null_pickups": "100 of 1000 staged rows have no pickup_at",
    "negative_fares": "100 of 1000 staged rows have a negative fare on a non-refund payment type",
}
SEED_MONTH, SEED_DAY = "2024-01", 20240115
RECONCILE_EXPECTED = {"reconcile_count", "reconcile_amount"}
MARKER = "dq-seed-double-load"

FACT_COLUMNS = (
    "source_system, trip_status, vendor_id, payment_type_id, pickup_date_key, pickup_at, dropoff_at, "
    "pu_zone_sk, do_zone_sk, passenger_count, trip_distance_mi, duration_min, fare_amount, tip_amount, "
    "tolls_amount, total_amount, is_deleted"
)
DOUBLE_LOAD_SQL = f"""
INSERT INTO dw.fact_trip (source_trip_id, batch_id, {FACT_COLUMNS})
SELECT -source_trip_id, %(marker)s, {FACT_COLUMNS}
FROM dw.fact_trip
WHERE source_system = 'tlc' AND pickup_date_key = %(day)s AND source_trip_id > 0 AND batch_id <> %(marker)s
"""
UNDO_SQL = (
    "DELETE FROM dw.fact_trip WHERE source_system = 'tlc' AND batch_id = %(marker)s AND source_trip_id < 0"
)
MONTH_SIZE_SQL = (
    "SELECT COUNT(*), SUM(total_amount) FROM dw.fact_trip "
    "WHERE source_system = 'tlc' AND pickup_date_key >= %(lo)s AND pickup_date_key < %(hi)s"
)


class RestoreError(RuntimeError):
    pass


def seed_file(defect: str | None) -> str:
    return f"dq_seed_{defect or 'control'}.parquet"


def defect_batch(defect: str | None) -> list[tuple]:
    """1000 staging rows with exactly one defect (None: a clean control batch)."""
    rng, base = random.Random(42), datetime(2024, 1, 15, 8, 0, 0)
    rows = []
    for i in range(ROWS):
        pickup = None if defect == "null_pickups" and 100 <= i < 200 else base + timedelta(minutes=i)
        fare = rng.uniform(5, 50) * (-1 if defect == "negative_fares" and 200 <= i < 300 else 1)
        source_row = (
            i - (ROWS - 50) if defect == "duplicate_rows" and i >= ROWS - 50 else i
        )  # repeat rows 0..49
        named = dict.fromkeys(STAGING_COLUMNS)
        named.update(
            batch_id="dq-seed", source_file=seed_file(defect), source_row=source_row, vendor_id=1, pickup_at=pickup,
            dropoff_at=base + timedelta(minutes=i + 15), passenger_count=1, trip_distance_mi=2.0, pu_zone_id=100,
            do_zone_id=200, payment_type_id=1, fare_amount=round(fare, 2), total_amount=round(fare + 3, 2),
        )  # fmt: skip
        rows.append(tuple(named[c] for c in STAGING_COLUMNS))
    return rows


def _label(r: dq.CheckResult) -> str:
    return f"{r.check_name.split('[')[0]} on {r.table_name}"


def attribute(
    defect: str, expected: set[str], results: list[dq.CheckResult], failed_before: set[str]
) -> dict:
    """Which checks caught the defect: those that fail with it and did not fail without it (failed_before)."""
    caught = {_label(r): r.check_name.split("[")[0] for r in results if not r.passed}
    caught = {lab: base for lab, base in caught.items() if base not in failed_before}
    missed = {_label(r) for r in results} - set(caught)
    return {
        "defect": defect,
        "expected_caught_by": sorted(expected),
        "caught": expected <= set(caught.values()),
        "caught_by": sorted(caught),
        "not_caught_by": sorted(missed),
    }


def summary(rows: list[dict]) -> dict:
    return {"caught": sum(r["caught"] for r in rows), "of": len(rows), "defects": rows}


def _failed(results: list[dq.CheckResult]) -> set[str]:
    return {r.check_name.split("[")[0] for r in results if not r.passed}


def clean_run(dw, trino) -> dict:
    months = dq.loaded_months(dw)
    try:
        results = dq.run_checks(dw, trino, months, freshness_minutes=None)
    except dq.DataQualityError as exc:
        return {"months": months, "error": str(exc)}
    return {
        "months": months,
        "checks_run": len(results),
        "passed": sum(r.passed for r in results),
        "failed": [],
    }


def staging_defects(dw) -> list[dict]:
    files = [seed_file(d) for d in (None, *STAGING_DEFECTS)]
    marks = ", ".join(["%s"] * len(files))
    cur = dw.cursor()
    cur.execute(f"DELETE FROM staging.yellow_trips WHERE source_file IN ({marks})", tuple(files))
    for defect in (None, *STAGING_DEFECTS):
        insert_rows(cur, "staging.yellow_trips", STAGING_COLUMNS, defect_batch(defect))
    dw.commit()
    try:

        def checks(defect):
            stats = dq.collect_staging_stats(dw, seed_file(defect))
            return dq.evaluate_stats("staging.yellow_trips", "seeded", stats)

        control = _failed(checks(None))
        rows = [
            {**attribute(d, expected, checks(d), control), "seeded": STAGING_SEEDED[d]}
            for d, expected in STAGING_DEFECTS.items()
        ]
    finally:
        cur.execute(f"DELETE FROM staging.yellow_trips WHERE source_file IN ({marks})", tuple(files))
        dw.commit()
    return rows


def _month_size(cur, lo: int, hi: int) -> tuple[int, object]:
    cur.execute(MONTH_SIZE_SQL, {"lo": lo, "hi": hi})
    rows, total = cur.fetchone()
    return int(rows), total


@contextmanager
def double_loaded_day(dw, month: str, day: int) -> Iterator[int]:
    """Load one day of a month into dw.fact_trip a second time (committed), yield the rows added, then undo.

    The month's (row count, revenue sum) is recorded before and must match after the undo, else RestoreError.
    """
    start, end = month_bounds(month)
    lo, hi = int(start.strftime("%Y%m%d")), int(end.strftime("%Y%m%d"))
    if not lo <= day < hi:
        raise ValueError(f"day {day} is outside {month}")
    params = {"marker": MARKER, "day": day}
    cur = dw.cursor()
    cur.execute(UNDO_SQL, params)  # leftovers of a run that died before its undo
    dw.commit()
    before = _month_size(cur, lo, hi)
    try:
        cur.execute(DOUBLE_LOAD_SQL, params)
        added = cur.rowcount
        dw.commit()
        yield added
    finally:
        dw.rollback()
        cur.execute(UNDO_SQL, params)
        dw.commit()
        after = _month_size(cur, lo, hi)
        if after != before:
            raise RestoreError(f"dw.fact_trip {month} not restored: before={before} after={after}")


def reconcile_defect(dw, trino) -> dict:
    if SEED_MONTH not in dq.loaded_months(dw):
        raise SystemExit(f"{SEED_MONTH} is not loaded: backfill it first")
    failed_before = _failed(dq.month_checks(dw, trino, SEED_MONTH))
    with double_loaded_day(dw, SEED_MONTH, SEED_DAY) as added:
        results = dq.month_checks(dw, trino, SEED_MONTH)
    if added == 0:
        raise SystemExit(f"no dw.fact_trip rows on {SEED_DAY}: nothing was seeded")
    seeded = f"dw.fact_trip loads {SEED_DAY} a second time ({added} rows, new source_trip_ids)"
    return {**attribute("double_loaded_day", RECONCILE_EXPECTED, results, failed_before), "seeded": seeded}


def main() -> None:
    s = get_settings()
    with closing(mssql_connect(s.mssql_dw_db, "etl")) as dw, closing(trino_connect()) as trino:
        clean = clean_run(dw, trino)
        defects = [*staging_defects(dw), reconcile_defect(dw, trino)]
    numbers = {"clean_data": clean, "seeded_defects": summary(defects)}
    path = write_results(
        "dq_report", "no checks (the seeded defects would load unnoticed without them)", numbers
    )
    print(f"wrote {path}; defects caught: {numbers['seeded_defects']['caught']} of {len(defects)}")


if __name__ == "__main__":
    main()
