"""scripts/dq_report.py: each seeded defect is attributed to the check that caught it (no Docker)."""

import importlib.util
from decimal import Decimal
from pathlib import Path

import pytest

from fleet.pipelines import dq
from tests.pipelines.fakes import FakeConn

script = Path(__file__).parents[2] / "scripts/dq_report.py"
spec = importlib.util.spec_from_file_location("dq_report", script)
report = importlib.util.module_from_spec(spec)
spec.loader.exec_module(report)

# 2024-01 as loaded: lake and warehouse agree. Then 2024-01-15 (~3.2% of the month) is loaded twice.
LAKE_ROWS, LAKE_SUM = 2_964_624, 79_442_123.45
DAY_ROWS, DAY_SUM = 95_000, 2_540_000.00
FACT_MONTH = {
    "rows": LAKE_ROWS, "null_pickup_at": 0, "null_dropoff_at": 0, "null_total_amount": 0,
    "null_trip_distance_mi": 0, "negative_fares": 10_000, "duplicate_keys": 0,
}  # fmt: skip
# The re-loaded day got fresh source_trip_ids, so its rows look like any other rows.
DOUBLE_LOADED = {**FACT_MONTH, "rows": LAKE_ROWS + DAY_ROWS, "negative_fares": 10_320}


def failed(results):
    return {r.check_name.split("[")[0] for r in results if not r.passed}


def double_loaded_checks():
    return dq.evaluate_stats("dw.fact_trip", "2024-01", DOUBLE_LOADED) + dq.check_reconciliation(
        "2024-01", LAKE_ROWS, LAKE_ROWS + DAY_ROWS, LAKE_SUM, LAKE_SUM + DAY_SUM
    )


def test_reconciliation_fails_on_one_day_count_gap():
    recon = dq.check_reconciliation("2024-01", LAKE_ROWS, LAKE_ROWS + DAY_ROWS, LAKE_SUM, LAKE_SUM + DAY_SUM)
    assert [r.passed for r in recon] == [False, False]
    lost = dq.check_reconciliation("2024-01", LAKE_ROWS, LAKE_ROWS - DAY_ROWS, LAKE_SUM, LAKE_SUM - DAY_SUM)
    assert [r.passed for r in lost] == [False, False]


def test_row_level_checks_pass_on_the_same_data():
    assert failed(dq.evaluate_stats("dw.fact_trip", "2024-01", DOUBLE_LOADED)) == set()
    assert failed(double_loaded_checks()) == {"reconcile_count", "reconcile_amount"}


def test_attribute_names_the_catching_check_and_the_ones_that_missed():
    a = report.attribute("double_loaded_day", {"reconcile_count"}, double_loaded_checks(), set())
    assert a["caught"] is True
    assert a["caught_by"] == [
        "reconcile_amount on lake vs dw.fact_trip",
        "reconcile_count on lake vs dw.fact_trip",
    ]
    assert "duplicate_keys on dw.fact_trip" in a["not_caught_by"]
    assert "null_rate.pickup_at on dw.fact_trip" in a["not_caught_by"]


def test_attribute_ignores_checks_that_already_failed_without_the_defect():
    checks = double_loaded_checks()
    a = report.attribute("double_loaded_day", {"reconcile_count"}, checks, {"reconcile_count"})
    assert a["caught"] is False and a["caught_by"] == ["reconcile_amount on lake vs dw.fact_trip"]


def test_each_staging_batch_has_exactly_its_own_defect():
    def stats_of(rows):
        cols = report.STAGING_COLUMNS
        named = [dict(zip(cols, r, strict=True)) for r in rows]
        return {
            "rows": len(named),
            **{f"null_{c}": sum(r[c] is None for r in named) for c in dq.KEY_COLUMNS},
            "negative_fares": sum(r["fare_amount"] < 0 for r in named),
            "duplicate_keys": len(named) - len({r["source_row"] for r in named}),
        }

    assert failed(dq.evaluate_stats("s", "seeded", stats_of(report.defect_batch(None)))) == set()
    for defect, expected in report.STAGING_DEFECTS.items():
        assert failed(dq.evaluate_stats("s", "seeded", stats_of(report.defect_batch(defect)))) == expected


def test_summary_counts_caught_defects():
    rows = [
        {"defect": "a", "caught": True},
        {"defect": "b", "caught": True},
        {"defect": "c", "caught": False},
    ]
    assert report.summary(rows) == {"caught": 2, "of": 3, "defects": rows}


def snapshot(rows, total):
    return ("COUNT(*), SUM(total_amount) FROM dw.fact_trip", [(rows, Decimal(total))])


def test_double_load_is_undone_and_verified():
    conn = FakeConn([snapshot(100, "500.00")])  # same before and after
    with report.double_loaded_day(conn, "2024-01", 20240115):
        pass
    assert len(conn.statements("INSERT INTO dw.fact_trip")) == 1
    # one cleanup before seeding (leftovers of a crashed run), one restore after
    assert len(conn.statements("DELETE FROM dw.fact_trip")) == 2
    assert all(report.MARKER == p["marker"] for s, p in conn.log if "DELETE FROM dw.fact_trip" in s)


def test_double_load_restores_even_when_the_checks_raise():
    conn = FakeConn([snapshot(100, "500.00")])
    with pytest.raises(RuntimeError, match="boom"), report.double_loaded_day(conn, "2024-01", 20240115):
        raise RuntimeError("boom")
    assert len(conn.statements("DELETE FROM dw.fact_trip")) == 2


def test_double_load_fails_loudly_when_restore_does_not_match():
    sizes = iter([[(100, Decimal("500.00"))], [(101, Decimal("503.00"))]])
    conn = FakeConn([("COUNT(*), SUM(total_amount) FROM dw.fact_trip", sizes)])
    with pytest.raises(report.RestoreError, match="100"), report.double_loaded_day(conn, "2024-01", 20240115):
        pass


def test_double_load_refuses_a_day_outside_the_month():
    with pytest.raises(ValueError), report.double_loaded_day(FakeConn(), "2024-01", 20240215):
        pass
