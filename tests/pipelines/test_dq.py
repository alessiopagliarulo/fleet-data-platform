import pytest

from fleet.pipelines import dq
from tests.pipelines.fakes import FakeConn

CLEAN = {
    "rows": 1000, "null_pickup_at": 0, "null_dropoff_at": 2, "null_total_amount": 0,
    "null_trip_distance_mi": 0, "negative_fares": 1, "duplicate_keys": 0,
}  # fmt: skip


def failed(results):
    return {r.check_name.split("[")[0] for r in results if not r.passed}


def test_clean_stats_pass_every_check():
    assert failed(dq.evaluate_stats("t", "2024-01", CLEAN)) == set()


def test_empty_table_fails_row_count():
    assert "row_count" in failed(dq.evaluate_stats("t", "2024-01", {**CLEAN, "rows": 0}))


def test_null_rate_threshold_is_per_column():
    bad = {**CLEAN, "null_pickup_at": 50}  # 5% > 1%
    assert failed(dq.evaluate_stats("t", "m", bad)) == {"null_rate.pickup_at"}


def test_duplicates_and_negative_fares_are_caught():
    bad = {**CLEAN, "duplicate_keys": 3, "negative_fares": 100}
    assert failed(dq.evaluate_stats("t", "m", bad)) == {"duplicate_keys", "negative_fare_rate"}


def test_freshness():
    assert dq.check_freshness("t", 4.0, 30).passed
    assert not dq.check_freshness("t", 45.0, 30).passed
    assert not dq.check_freshness("t", None, 30).passed  # no ops rows at all


def test_reconciliation_within_and_outside_tolerance():
    ok = dq.check_reconciliation("2024-01", 1_000_000, 1_000_500, 5e7, 5.0001e7)
    assert all(r.passed for r in ok)
    bad = dq.check_reconciliation("2024-01", 1_000_000, 990_000, 5e7, 5e7)
    assert [r.passed for r in bad] == [False, True]
    assert not dq.check_reconciliation("m", 0, 5, 0.0, 10.0)[0].passed


def test_curated_reconciliation_names_and_tolerance():
    ok = dq.check_curated_reconciliation("2024-01", (1000, 5e4), (1000, 5.00001e4))
    assert [r.check_name for r in ok] == [
        "reconcile_curated_count[2024-01]",
        "reconcile_curated_amount[2024-01]",
    ]
    assert all(r.passed for r in ok)
    assert not dq.check_curated_reconciliation("2024-01", (990, 5e4), (1000, 5e4))[0].passed
    (skipped,) = dq.check_curated_reconciliation(
        "2024-01", (0, 0.0), (1000, 5e4)
    )  # Spark never wrote the month
    assert skipped.passed and skipped.details == "no curated partition"


def test_run_checks_records_results_then_raises_on_failure(monkeypatch):
    monkeypatch.setattr(dq, "collect_staging_stats", lambda c, f: CLEAN)
    monkeypatch.setattr(dq, "collect_fact_stats", lambda c, m: {**CLEAN, "duplicate_keys": 1})
    monkeypatch.setattr(dq, "collect_reconciliation", lambda t, m: (100, 100, 5.0, 5.0))
    monkeypatch.setattr(dq, "collect_curated_reconciliation", lambda t, m: ((100, 5.0), (100, 5.0)))
    conn = FakeConn()
    with pytest.raises(dq.DataQualityError, match="duplicate_keys"):
        dq.run_checks(conn, None, ["2024-01"])
    assert len(conn.statements("INSERT INTO ops.dq_results")) == 18  # every result recorded, pass or fail
    assert conn.commits == 1


def test_run_checks_passes_and_adds_freshness(monkeypatch):
    monkeypatch.setattr(dq, "collect_staging_stats", lambda c, f: CLEAN)
    monkeypatch.setattr(dq, "collect_fact_stats", lambda c, m: CLEAN)
    monkeypatch.setattr(dq, "collect_reconciliation", lambda t, m: (100, 100, 5.0, 5.0))
    monkeypatch.setattr(dq, "collect_curated_reconciliation", lambda t, m: ((100, 5.0), (100, 5.0)))
    monkeypatch.setattr(dq, "collect_ops_age_minutes", lambda c: 1.0)
    results = dq.run_checks(FakeConn(), None, ["2024-01"], freshness_minutes=30)
    assert len(results) == 2 * 7 + 2 + 2 + 1 and all(r.passed for r in results)


def test_loaded_months_parses_file_names():
    conn = FakeConn(
        [
            (
                "DISTINCT source_file",
                [("yellow_tripdata_2024-02.parquet",), ("yellow_tripdata_2024-01.parquet",)],
            )
        ]
    )
    assert dq.loaded_months(conn) == ["2024-01", "2024-02"]


def test_negative_fare_count_skips_refund_payment_types():
    from fleet.pipelines import dq

    sql = dq._stats_sql("staging.yellow_trips", "source_row", "1 = 1")
    assert "fare_amount < 0 AND ISNULL(payment_type_id, 0) NOT IN (3, 4, 6)" in sql
