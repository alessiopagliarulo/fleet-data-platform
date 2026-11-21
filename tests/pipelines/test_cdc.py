"""CDC operation mapping, watermark logic and failure safety, with fake connections."""

import pytest

from fleet.pipelines import cdc
from tests.pipelines.fakes import FakeConn, ops_row

MIN, OLD, NEW = (n.to_bytes(10, "big") for n in (10, 50, 100))
CHANGE_COLS = [*ops_row().keys(), "__$operation"]


def change(row: dict, op: int) -> tuple:
    return (*row.values(), op)


def ops_conn(changes, min_lsn=MIN, max_lsn=NEW, increment=None):
    script = [
        ("fn_cdc_get_min_lsn", [(min_lsn, max_lsn)]),
        ("fn_cdc_increment_lsn", [(increment,)]),
        ("fn_cdc_get_net_changes", (CHANGE_COLS, changes)),
    ]
    return FakeConn(script)


def dw_conn(last=None):
    return FakeConn([("FROM ops.watermarks", [(last,)] if last else [])])


def watermark_writes(conn):
    return [p for s, p in conn.log if "MERGE ops.watermarks" in s]


def test_map_change_upsert_and_delete():
    upsert = cdc.map_change(ops_row(), 4)
    assert upsert[-1] == 0
    assert upsert[CHANGE_COLS.index("pickup_at")] == ops_row()["pickup_at"]
    named = dict(zip(cdc.CHANGE_COLUMNS, upsert, strict=True))
    assert named["event_at"] == ops_row()["pickup_at"] and named["duration_min"] == 30.0
    assert cdc.map_change(ops_row(), 1)[-1] == 1  # __$operation 1 = delete -> is_deleted


def test_map_change_unpicked_trip_uses_requested_date():
    named = dict(
        zip(
            cdc.CHANGE_COLUMNS,
            cdc.map_change(ops_row(status="requested", pickup_at=None, dropoff_at=None), 2),
            strict=True,
        )
    )
    assert named["event_at"] == ops_row()["requested_at"]
    assert named["duration_min"] is None


def test_first_run_starts_at_min_lsn_and_moves_watermark_with_the_merge():
    ops, dw = ops_conn([change(ops_row(1), 2), change(ops_row(2), 1)]), dw_conn(last=None)
    result = cdc.run_cdc(ops, dw, "b1")
    assert (result.status, result.rows_read, result.rows_written, result.deletes) == ("ok", 2, 2, 1)
    assert ops.log[-1][1][0] == MIN  # from_lsn = min lsn when no watermark
    assert watermark_writes(dw)[0]["lsn"] == NEW
    assert dw.commits == 1  # merge and watermark in one transaction
    assert dw.statements("MERGE dw.fact_trip")


def test_next_run_starts_after_the_watermark():
    ops, dw = ops_conn([change(ops_row(), 4)], increment=(OLD[:-1] + b"\x33")), dw_conn(last=OLD)
    cdc.run_cdc(ops, dw, "b2")
    assert ops.log[-1][1][0] == OLD[:-1] + b"\x33"


def test_dw_failure_does_not_move_the_watermark():
    ops = ops_conn([change(ops_row(), 4)])
    dw = dw_conn()
    dw.script.insert(0, ("MERGE dw.fact_trip", RuntimeError("deadlock")))
    with pytest.raises(RuntimeError):
        cdc.run_cdc(ops, dw, "b3")
    assert dw.commits == 0 and dw.rollbacks == 1
    assert not watermark_writes(dw)


def test_no_new_changes_since_watermark():
    ops, dw = ops_conn([], increment=(NEW[:-1] + b"\xff")), dw_conn(last=NEW)
    result = cdc.run_cdc(ops, dw, "b4")
    assert result.status == "no_changes" and not dw.statements("#changes")
    assert dw.commits == 0


def test_empty_change_window_still_advances_watermark():
    ops, dw = ops_conn([], increment=OLD), dw_conn(last=MIN)
    result = cdc.run_cdc(ops, dw, "b5")
    assert result.status == "no_changes" and watermark_writes(dw)[0]["lsn"] == NEW


def test_cdc_has_nothing_captured_yet():
    ops = ops_conn([], min_lsn=None, max_lsn=None)
    assert cdc.run_cdc(ops, dw_conn(), "b6").status == "no_changes"


def test_lsn_before_cdc_window_triggers_full_resync_and_moves_watermark():
    ops = ops_conn([], min_lsn=OLD, increment=MIN)  # watermark is older than what CDC still holds
    ops.script.append(("FROM dbo.trips", (CHANGE_COLS[:-1], [tuple(ops_row(i).values()) for i in (1, 2, 3)])))
    dw = dw_conn(last=MIN)
    result = cdc.run_cdc(ops, dw, "b7")
    assert result.status == "resync" and result.rows_written == 3
    assert watermark_writes(dw)[0]["lsn"] == NEW
    assert dw.statements("SET is_deleted = 1")  # vanished ops rows are soft-deleted
    assert dw.commits == 1
