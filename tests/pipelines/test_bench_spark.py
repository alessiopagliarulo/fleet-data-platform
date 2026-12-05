import importlib.util
from decimal import Decimal
from pathlib import Path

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
    assert "pickup_date_key >= 20241101 AND pickup_date_key < 20250101" in dw
    assert "PARTITION BY zone, date_trunc('month', pickup_date)" in raw
    assert "PARTITION BY zone, pickup_date / 100" in dw


def _sides(spark_rows, raw_rows, dw_rows):
    return {
        "spark_job": bench.totals(spark_rows),
        "trino_over_raw_lake": bench.totals(raw_rows),
        "trino_over_warehouse": bench.totals(dw_rows),
    }


# Per zone-day (trips, revenue): Spark and the raw lake sum doubles, the warehouse sums DECIMAL(10,2).
_DOUBLE = [(3, 0.1 + 0.2), (2, 1145855820.88 - 1145855800.0)]
_DECIMAL = [(3, Decimal("0.30")), (2, Decimal("20.88"))]


def test_exact_equality_passes_across_double_and_decimal():
    sides = _sides(_DOUBLE, _DOUBLE, _DECIMAL)
    assert bench.mismatches(sides) == []
    assert sides["spark_job"] == {"rows": 2, "trips": 5, "revenue_cents": 2118, "revenue": "21.18"}


def test_one_cent_revenue_difference_fails():
    off = [(3, Decimal("0.30")), (2, Decimal("20.89"))]
    assert bench.mismatches(_sides(_DOUBLE, _DOUBLE, off)) == [
        "revenue_cents: trino_over_warehouse=2119 != spark_job=2118"
    ]


def test_one_trip_difference_fails():
    off = [(4, 0.1 + 0.2), (2, 20.88)]
    assert bench.mismatches(_sides(_DOUBLE, off, _DECIMAL)) == ["trips: trino_over_raw_lake=6 != spark_job=5"]


def test_row_count_difference_fails():
    assert bench.mismatches(_sides(_DOUBLE + [(0, 0.0)], _DOUBLE, _DECIMAL)) == [
        "rows: trino_over_raw_lake=2 != spark_job=3",
        "rows: trino_over_warehouse=2 != spark_job=3",
    ]
