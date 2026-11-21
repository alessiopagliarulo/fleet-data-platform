# ruff: noqa: E501, S311  (long SQL strings; seeded RNG is not security related)
"""Data quality report: checks on the clean data, then a seeded bad batch that the checks must catch.

Needs the stack up with at least one backfilled month. The bad batch lives in staging under its own
source_file and is deleted at the end. Writes results/dq_report.json.
"""

import random
from contextlib import closing
from datetime import datetime, timedelta

from fleet.config import get_settings
from fleet.db import mssql_connect, trino_connect
from fleet.pipelines import dq
from fleet.pipelines.bulk import insert_rows
from fleet.pipelines.results import write_results
from fleet.pipelines.staging import STAGING_COLUMNS

SEED_FILE = "dq_seed.parquet"
ROWS = 1000
EXPECTED = {"duplicate_keys", "negative_fare_rate", "null_rate.pickup_at"}


def bad_batch() -> list[tuple]:
    """1000 rows: 50 repeat an earlier source_row (duplicates), 100 lack pickup_at, 100 have negative fares."""
    rng, base = random.Random(42), datetime(2024, 1, 15, 8, 0, 0)
    rows = []
    for i in range(ROWS):
        pickup = None if 100 <= i < 200 else base + timedelta(minutes=i)
        fare = -rng.uniform(5, 50) if 200 <= i < 300 else rng.uniform(5, 50)
        source_row = i - (ROWS - 50) if i >= ROWS - 50 else i  # the last 50 repeat rows 0..49
        named = dict.fromkeys(STAGING_COLUMNS)
        named.update(
            batch_id="dq-seed", source_file=SEED_FILE, source_row=source_row, vendor_id=1, pickup_at=pickup,
            dropoff_at=base + timedelta(minutes=i + 15), passenger_count=1, trip_distance_mi=2.0, pu_zone_id=100,
            do_zone_id=200, payment_type_id=1, fare_amount=round(fare, 2), total_amount=round(fare + 3, 2),
        )  # fmt: skip
        rows.append(tuple(named[c] for c in STAGING_COLUMNS))
    return rows


def summarize(results: list[dq.CheckResult]) -> dict:
    return {
        "checks_run": len(results),
        "passed": sum(r.passed for r in results),
        "failed": [
            {"check": r.check_name, "observed": r.observed, "threshold": r.threshold}
            for r in results
            if not r.passed
        ],
    }


def clean_run(dw, trino) -> dict:
    months = dq.loaded_months(dw)
    try:
        results = dq.run_checks(dw, trino, months, freshness_minutes=None)
    except dq.DataQualityError as exc:
        return {"months": months, "error": str(exc)}
    return {"months": months, **summarize(results)}


def seeded_run(dw) -> dict:
    cur = dw.cursor()
    cur.execute("DELETE FROM staging.yellow_trips WHERE source_file = %s", (SEED_FILE,))
    insert_rows(cur, "staging.yellow_trips", STAGING_COLUMNS, bad_batch())
    dw.commit()
    try:
        results = dq.evaluate_stats("staging.yellow_trips", "seeded", dq.collect_staging_stats(dw, SEED_FILE))
    finally:
        cur.execute("DELETE FROM staging.yellow_trips WHERE source_file = %s", (SEED_FILE,))
        dw.commit()
    caught = {r.check_name.split("[")[0] for r in results if not r.passed}
    return {
        "seeded_defects": {
            "duplicate_rows": 50,
            "null_pickup_rows": 100,
            "negative_fare_rows": 100,
            "rows": ROWS,
        },
        **summarize(results),
        "caught": sorted(caught),
        "all_expected_caught": EXPECTED <= caught,
    }


def main() -> None:
    s = get_settings()
    with closing(mssql_connect(s.mssql_dw_db, "etl")) as dw, closing(trino_connect()) as trino:
        numbers = {"clean_data": clean_run(dw, trino), "seeded_bad_batch": seeded_run(dw)}
    path = write_results(
        "dq_report", "no checks (the seeded batch would load unnoticed without them)", numbers
    )
    print(f"wrote {path}; bad batch caught: {numbers['seeded_bad_batch']['all_expected_caught']}")


if __name__ == "__main__":
    main()
