"""Needs the docker compose stack (SQL Server with CDC and the capture job). Run by `make e2e`."""

import time
from contextlib import closing
from datetime import timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest

from fleet.config import get_settings
from fleet.db import mssql_connect
from fleet.pipelines import cdc, dims, fact, staging
from fleet.pipelines.extract import month_file

pytestmark = pytest.mark.docker

FIXTURES = Path(__file__).parent.parent / "fixtures"


@pytest.fixture
def dw():
    with closing(mssql_connect(get_settings().mssql_dw_db, "etl")) as conn:
        yield conn


@pytest.fixture
def ops():
    with closing(mssql_connect(get_settings().mssql_ops_db, "etl")) as conn:
        yield conn


def scalar(conn, sql, params=None):
    cur = conn.cursor()
    cur.execute(sql, params)
    value = cur.fetchone()[0]
    conn.commit()
    return value


# The stack's warehouse holds the real 2024-01 backfill, so these tests must leave it as they found it:
# the sample is shifted into 2023-12 (a month the backfill never loads) and deleted afterwards.
TEST_MONTH = "2023-12"
TEST_TRIP_IDS = "source_system = 'tlc' AND source_trip_id / 100000000 = 202312"


def shifted_sample(path: Path) -> None:
    table = pq.read_table(FIXTURES / "yellow_sample.parquet")
    for col in ("tpep_pickup_datetime", "tpep_dropoff_datetime"):
        i = table.schema.get_field_index(col)
        shifted = pc.subtract(table[col], pa.scalar(timedelta(days=31), pa.duration("us")))
        table = table.set_column(i, col, shifted.cast(table.schema.field(col).type))
    pq.write_table(table, path)


def test_backfill_fixture_loads_and_rerun_is_idempotent(dw, tmp_path):
    dims.build_dim_date(dw)
    path = tmp_path / month_file(TEST_MONTH)
    shifted_sample(path)

    def run():
        staging.load_staging(dw, path, TEST_MONTH, "itest")
        return fact.load_fact_month(dw, TEST_MONTH)

    try:
        first = run()
        count = scalar(dw, f"SELECT COUNT(*) FROM dw.fact_trip WHERE {TEST_TRIP_IDS}")
        second = run()
        assert first == second
        assert count == first["rows_merged"] <= 10000
        staged = "SELECT COUNT(*) FROM staging.yellow_trips WHERE source_file = %s"
        assert scalar(dw, staged, (path.name,)) == 10000
        dup = (
            "SELECT COUNT(*) FROM (SELECT 1 x FROM dw.fact_trip "
            "GROUP BY source_system, source_trip_id HAVING COUNT(*) > 1) d"
        )
        assert scalar(dw, dup) == 0
    finally:
        cur = dw.cursor()
        cur.execute(f"DELETE FROM dw.fact_trip WHERE {TEST_TRIP_IDS}")
        cur.execute("DELETE FROM staging.yellow_trips WHERE source_file = %s", (path.name,))
        dw.commit()


def test_scd2_rename_closes_old_version(dw):
    dims.load_zones_staging(dw, FIXTURES / "taxi_zone_lookup.csv")
    dims.merge_zones_scd2(dw)
    name = f"Renamed {int(time.time())}"
    try:
        assert dims.apply_zone_changes(dw, {161: name})["changed_zones"] == 1
        assert dims.apply_zone_changes(dw, {161: name})["changed_zones"] == 0
        versions = scalar(dw, "SELECT COUNT(*) FROM dw.dim_zone WHERE zone_id = 161")
        current = scalar(dw, "SELECT COUNT(*) FROM dw.dim_zone WHERE zone_id = 161 AND is_current = 1")
        assert versions >= 2 and current == 1
    finally:  # put the real name back as the current version
        dims.load_zones_staging(dw, FIXTURES / "taxi_zone_lookup.csv")
        dims.merge_zones_scd2(dw)


def wait_for_capture(ops, trip_ids, timeout=120):
    marks = ",".join(str(i) for i in trip_ids)
    sql = f"SELECT COUNT(DISTINCT trip_id) FROM cdc.dbo_trips_CT WHERE trip_id IN ({marks})"
    deadline = time.monotonic() + timeout
    while scalar(ops, sql) < len(trip_ids):
        assert time.monotonic() < deadline, "CDC capture job did not pick up the changes"
        time.sleep(2)


def test_cdc_picks_up_insert_update_delete(ops, dw):
    cdc.run_cdc(ops, dw, "itest-catchup")
    cur = ops.cursor()
    ids = []
    for _ in range(3):
        cur.execute(
            "INSERT INTO dbo.trips (vendor_id, status, requested_at, pu_zone_id) OUTPUT INSERTED.trip_id "
            "VALUES (1, 'requested', SYSUTCDATETIME(), 100)"
        )
        ids.append(cur.fetchone()[0])
    ops.commit()
    wait_for_capture(ops, ids)
    result = cdc.run_cdc(ops, dw, "itest-1")
    assert result.status == "ok" and result.rows_written >= 3

    cur.execute(
        "UPDATE dbo.trips SET status = 'cancelled', updated_at = SYSUTCDATETIME() WHERE trip_id = %s",
        (ids[0],),
    )
    cur.execute("DELETE FROM dbo.trips WHERE trip_id = %s", (ids[1],))
    ops.commit()
    deadline = time.monotonic() + 120
    while (
        scalar(
            ops, "SELECT COUNT(*) FROM cdc.dbo_trips_CT WHERE trip_id = %s AND __$operation = 1", (ids[1],)
        )
        < 1
    ):
        assert time.monotonic() < deadline, "CDC capture job did not pick up the delete"
        time.sleep(2)
    cdc.run_cdc(ops, dw, "itest-2")

    q = "SELECT {} FROM dw.fact_trip WHERE source_system = 'ops' AND source_trip_id = %s"
    assert scalar(dw, q.format("trip_status"), (ids[0],)) == "cancelled"
    assert scalar(dw, q.format("is_deleted"), (ids[1],)) == 1
    assert scalar(dw, q.format("is_deleted"), (ids[2],)) == 0
    assert cdc.run_cdc(ops, dw, "itest-3").status == "no_changes"
