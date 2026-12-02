import importlib.util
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
