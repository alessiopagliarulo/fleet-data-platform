import importlib.util
import json
from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest

script = Path(__file__).parents[2] / "scripts/bench_spark.py"
spec = importlib.util.spec_from_file_location("bench_spark", script)
bench = importlib.util.module_from_spec(spec)
spec.loader.exec_module(bench)


def test_expand_range_crosses_years():
    assert bench.expand("2024-01") == ["2024-01"]
    assert bench.expand("2023-11:2024-02") == ["2023-11", "2023-12", "2024-01", "2024-02"]


def test_sql_covers_the_range_and_windows_by_month():
    months = bench.expand("2024-11:2024-12")
    raw, dw = bench.raw_sql(months), bench.dw_sql(months)
    assert "year = 2024 AND month = 12" in raw and "TIMESTAMP '2025-01-01 00:00:00'" in raw
    assert "f.pickup_date_key >= 20241101 AND f.pickup_date_key < 20250101" in dw
    assert "PARTITION BY zone, date_trunc('month', pickup_date)" in raw
    assert "PARTITION BY zone, pickup_date / 100" in dw


def test_warehouse_sql_keys_by_location_id_and_skips_soft_deletes():
    dw = bench.dw_sql(["2024-01"])
    assert "JOIN dw.dw.dim_zone z ON z.zone_sk = f.pu_zone_sk" in dw
    assert "z.zone_id AS zone" in dw
    assert "f.is_deleted = false" in dw


# Per zone-day rows (day, pickup location, trips, revenue). Spark and the raw lake key by a DATE and sum
# doubles; the warehouse keys by an int yyyymmdd date key and sums DECIMAL(10,2).
_D1, _D2 = date(2024, 1, 5), date(2024, 1, 6)
_DOUBLE = [(_D1, 132, 3, 0.1 + 0.2), (_D2, 161, 2, 1145855820.88 - 1145855800.0)]
_DECIMAL = [(20240105, 132, 3, Decimal("0.30")), (20240106, 161, 2, Decimal("20.88"))]


def _sides(spark_rows, raw_rows, dw_rows):
    return {
        "spark_job": bench.zone_days(spark_rows),
        "trino_over_raw_lake": bench.zone_days(raw_rows),
        "trino_over_warehouse": bench.zone_days(dw_rows),
    }


def test_exact_equality_passes_across_double_and_decimal():
    sides = _sides(_DOUBLE, _DOUBLE, _DECIMAL)
    assert sides["spark_job"] == {(20240105, 132): (3, 30), (20240106, 161): (2, 2088)}
    assert bench.mismatches(sides) == []
    assert bench.totals(sides["spark_job"]) == {
        "rows": 2,
        "trips": 5,
        "revenue_cents": 2118,
        "revenue": "21.18",
    }


def test_one_cent_revenue_difference_fails():
    off = [(20240105, 132, 3, Decimal("0.30")), (20240106, 161, 2, Decimal("20.89"))]
    assert bench.mismatches(_sides(_DOUBLE, _DOUBLE, off)) == [
        "20240106 zone 161: spark_job=(2, 2088) trino_over_raw_lake=(2, 2088) trino_over_warehouse=(2, 2089)"
    ]


def test_one_trip_difference_fails():
    off = [(_D1, 132, 4, 0.1 + 0.2), (_D2, 161, 2, 20.88)]
    assert bench.mismatches(_sides(_DOUBLE, off, _DECIMAL)) == [
        "20240105 zone 132: spark_job=(3, 30) trino_over_raw_lake=(4, 30) trino_over_warehouse=(3, 30)"
    ]


def test_errors_that_cancel_in_the_totals_still_fail():
    # one cent moved between two zone-days: totals agree, the zone-days do not
    shifted = [(20240105, 132, 3, Decimal("0.31")), (20240106, 161, 2, Decimal("20.87"))]
    sides = _sides(_DOUBLE, _DOUBLE, shifted)
    assert bench.totals(sides["spark_job"]) == bench.totals(sides["trino_over_warehouse"])
    assert len(bench.mismatches(sides)) == 2


def test_a_zone_day_missing_on_one_side_fails():
    extra = [*_DOUBLE, (_D2, 7, 1, 5.0)]
    assert bench.mismatches(_sides(extra, _DOUBLE, _DECIMAL)) == [
        "20240106 zone 7: spark_job=(1, 500) trino_over_raw_lake=missing trino_over_warehouse=missing"
    ]


def test_duplicate_zone_day_is_an_error():
    with pytest.raises(ValueError, match="duplicate zone-day"):
        bench.zone_days([*_DOUBLE, _DOUBLE[0]])


_SECONDS = {"spark_job": 20.0, "trino_over_raw_lake": 2.0, "trino_over_warehouse": 30.0}
_EXTRA = {"months": ["2024-01"], "raw_rows_in_partitions": 6, "raw_fares_not_whole_cents": 0}


def test_finish_exits_nonzero_and_writes_nothing_on_mismatch(tmp_path):
    off = [(20240105, 132, 3, Decimal("0.30")), (20240106, 161, 2, Decimal("20.89"))]
    with pytest.raises(SystemExit) as exc:
        bench.finish(_sides(_DOUBLE, _DOUBLE, off), _SECONDS, _EXTRA, directory=tmp_path)
    assert exc.value.code != 0 and "20240106 zone 161" in str(exc.value.code)
    assert list(tmp_path.iterdir()) == []


def test_finish_writes_the_exact_comparison(tmp_path):
    path = bench.finish(_sides(_DOUBLE, _DOUBLE, _DECIMAL), _SECONDS, _EXTRA, directory=tmp_path)
    numbers = json.loads(path.read_text())["numbers"]
    assert numbers["zone_days_compared"] == 2
    assert numbers["zone_days_mismatched"] == 0
    assert numbers["totals_match_exactly"] is True
    assert numbers["raw_fares_not_whole_cents"] == 0
    assert numbers["spark_job"] == {
        "seconds": 20.0,
        "rows": 2,
        "trips": 5,
        "revenue_cents": 2118,
        "revenue": "21.18",
    }
    assert numbers["trino_over_warehouse"]["revenue_cents"] == 2118
    assert "is_deleted" in numbers["method"]
    assert "tolerance" not in json.dumps(numbers)
