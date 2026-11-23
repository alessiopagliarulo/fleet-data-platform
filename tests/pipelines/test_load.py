"""Staging column mapping, month filter, source_trip_id inputs and SCD2 plumbing."""

from datetime import date, datetime
from pathlib import Path

import pytest

from fleet.pipelines import dims, fact, staging
from fleet.pipelines.extract import lake_key, month_file
from tests.pipelines.fakes import FakeConn

FIXTURES = Path(__file__).parent.parent / "fixtures"


def test_column_mapping_uses_ddl_names():
    rows = next(
        staging.iter_batches(FIXTURES / "yellow_sample.parquet", "2024-01-r1", "yellow_sample.parquet")
    )
    assert len(rows) == min(staging.READ_BATCH_ROWS, 10_000)  # the fixture has 10k rows
    named = dict(zip(staging.STAGING_COLUMNS, rows[0], strict=True))
    assert named["batch_id"] == "2024-01-r1"
    assert named["source_row"] == 0
    assert isinstance(named["pickup_at"], datetime)
    assert named["pu_zone_id"] is not None and named["payment_type_id"] is not None
    assert len(staging.STAGING_COLUMNS) == 3 + len(staging.COLUMN_MAP)


def test_bulk_copy_column_ids_follow_ddl_order():
    ddl = (FIXTURES.parents[1] / "sql" / "ddl" / "02_dw.sql").read_text()
    body = ddl.split("CREATE TABLE staging.yellow_trips (")[1].split(");")[0]
    ddl_columns = [line.split()[0] for line in body.strip().splitlines()]
    ids = staging.STAGING_COLUMN_IDS
    assert [ddl_columns[i - 1] for i in ids] == staging.STAGING_COLUMNS


def test_source_row_is_file_row_index_across_batches():
    batches = list(staging.iter_batches(FIXTURES / "yellow_sample.parquet", "b", "f"))
    assert sum(len(b) for b in batches) == 10000
    assert [r[2] for b in batches for r in b] == list(range(10000))


def test_map_batch_cleans_nan_overflow_and_case():
    nan = float("nan")
    cols = {
        "VendorID": [1, None], "PULocationID": [5, 6], "Airport_fee": [1.25, nan],
        "trip_distance": [3.14159, 99999999.0], "store_and_fwd_flag": ["N", None],
        "tpep_pickup_datetime": [datetime(2024, 1, 1), None],
    }  # fmt: skip
    rows = [
        dict(zip(staging.STAGING_COLUMNS, r, strict=True)) for r in staging.map_batch(cols, 100, "b", "f")
    ]
    assert rows[0]["vendor_id"] == 1 and rows[1]["vendor_id"] is None
    assert rows[0]["pu_zone_id"] == 5
    assert rows[0]["airport_fee"] == 1.25 and rows[1]["airport_fee"] is None
    assert (
        rows[0]["trip_distance_mi"] == 3.14 and rows[1]["trip_distance_mi"] is None
    )  # does not fit DECIMAL(9,2)
    assert rows[1]["source_row"] == 101
    assert rows[0]["do_zone_id"] is None  # column absent from the file


def test_lake_paths():
    assert month_file("2024-01") == "yellow_tripdata_2024-01.parquet"
    assert lake_key("2024-03") == "raw/yellow/year=2024/month=03/yellow_tripdata_2024-03.parquet"


def test_month_bounds_handle_december():
    assert fact.month_bounds("2024-12") == (date(2024, 12, 1), date(2025, 1, 1))
    assert fact.month_bounds("2024-02") == (date(2024, 2, 1), date(2024, 3, 1))


def test_fact_load_counts_dropped_stray_rows_and_passes_month_key():
    conn = FakeConn([("COUNT(*)", [(1000, 990)]), ("MERGE dw.fact_trip", [(0,)] * 990)])
    result = fact.load_fact_month(conn, "2024-01")
    assert result == {"rows_staged": 1000, "rows_merged": 990, "rows_dropped_month": 10}
    merge_params = conn.log[-1][1]
    assert merge_params["yyyymm"] == 202401 and merge_params["file"] == "yellow_tripdata_2024-01.parquet"
    assert conn.commits == 1
    assert "100000000" in fact.MERGE_SQL and "s.source_row" in fact.MERGE_SQL


def test_fact_load_refuses_unstaged_month_and_rolls_back():
    conn = FakeConn([("COUNT(*)", [(0, None)])])
    with pytest.raises(ValueError, match="load_staging"):
        fact.load_fact_month(conn, "2024-01")
    assert conn.rollbacks == 1 and not conn.statements("MERGE")


def test_zone_csv_and_scd2_counts():
    zones = dims.read_zones_csv(FIXTURES / "taxi_zone_lookup.csv")
    assert len(zones) >= 263 and zones[0][0] == 1
    # 263 zones before; 2 renamed -> 2 new versions, so 265 rows after and 0 brand-new zones.
    counts = iter([[(263,)], [(265,)]])
    conn = FakeConn([("INSERT INTO dw.dim_zone", [(0,)] * 2), ("SELECT COUNT(*) FROM dw.dim_zone", counts)])
    assert dims.merge_zones_scd2(conn) == {"new_zones": 0, "changed_zones": 2}
    assert conn.commits == 1


def test_scd2_sql_hashes_the_three_attributes_and_closes_old_rows():
    sql = dims.ZONE_SCD2_SQL
    assert "SHA2_256" in sql and "'|'" in sql
    assert "valid_to = %(now)s, is_current = 0" in sql
    assert "m.action = 'UPDATE'" in sql


def test_trino_statements_are_single_statements_without_comments():
    from fleet.pipelines import tasks

    statements = tasks.trino_statements()
    assert len(statements) == 6
    assert statements[0].startswith("CREATE SCHEMA") and statements[2].startswith("CALL")
    assert "lake.curated.daily_zone_metrics" in statements[4] and statements[5].startswith("CALL")
    assert all(";" not in s and "--" not in s for s in statements)
