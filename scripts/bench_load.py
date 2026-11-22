# ruff: noqa: E501, S311  (long SQL strings; seeded RNG is not security related)
"""Load benchmark: the same change set loaded by a full reload vs an incremental CDC run.

Needs the stack up (SQL Server with CDC and the capture job running) and no other writer or CDC run:
`make bench` pauses the simulator and the trips_cdc DAG. Steps:
1. seed BASE_ROWS marker trips into fleet_ops and sync them to the DW with CDC;
2. apply one change set of N changes (inserts, updates, deletes) to those trips;
3. time a full reload of every ops row into the fact (rolled back, so the DW is unchanged);
4. time the CDC run for the same change set (committed);
5. remove the marker trips and let CDC mark them deleted;
6. add backfill rows and rows/sec from ops.pipeline_runs.
Writes results/load_bench.json. Baseline: full reload of all ops rows into dw.fact_trip.
"""

import argparse
import random
import time
from contextlib import closing

from fleet.config import get_settings
from fleet.db import mssql_connect
from fleet.pipelines import cdc
from fleet.pipelines.results import write_results

MARK = "requested_at >= '2001-01-01' AND requested_at < '2001-02-01'"  # marks benchmark trips
CAPTURE_TIMEOUT_S = 300


def seed(cur, rows: int) -> int:
    cur.execute(
        "INSERT INTO dbo.trips (vendor_id, status, requested_at, pickup_at, dropoff_at, pu_zone_id, do_zone_id, "
        "passenger_count, trip_distance_mi, fare_amount, tip_amount, tolls_amount, total_amount, payment_type_id) "
        f"SELECT TOP ({int(rows)}) 2, 'completed', d, d, DATEADD(minute, 15, d), 1 + ABS(CHECKSUM(NEWID())) % 263, "
        "1 + ABS(CHECKSUM(NEWID())) % 263, 1, 3.0, 20.0, 3.0, 0, 23.0, 1 "
        "FROM (SELECT DATEADD(second, ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), '2001-01-01') AS d "
        "FROM sys.all_objects a CROSS JOIN sys.all_objects b) x"
    )
    return rows


def captured(cur) -> int:
    """Change rows for benchmark trips only. NOLOCK: a locking count deadlocks with the capture job."""
    cur.execute(f"SELECT COUNT(*) FROM cdc.dbo_trips_CT WITH (NOLOCK) WHERE {MARK}")
    return cur.fetchone()[0]


def wait_for_capture(ops_conn, target: int) -> None:
    """The CDC capture job is asynchronous: wait until the change table holds `target` rows."""
    cur, deadline = ops_conn.cursor(), time.monotonic() + CAPTURE_TIMEOUT_S
    while captured(cur) < target:
        if time.monotonic() > deadline:
            raise TimeoutError(f"CDC capture job did not reach {target} rows (is SQL Server Agent running?)")
        ops_conn.commit()  # end the snapshot so the next count sees new rows
        time.sleep(1)


def chunks(items, n=1000):
    for i in range(0, len(items), n):
        yield items[i : i + n]


def apply_changes(ops_conn, total: int) -> dict:
    """25% inserts, 70% updates, 5% deletes. Returns the counts and how many CT rows they create."""
    inserts, deletes = total // 4, total // 20
    updates = total - inserts - deletes
    cur = ops_conn.cursor()
    cur.execute(f"SELECT trip_id FROM dbo.trips WHERE {MARK}")
    ids = [r[0] for r in cur.fetchall()]
    picked = random.Random(42).sample(ids, updates + deletes)
    for part in chunks(picked[:updates]):
        cur.execute(
            "UPDATE dbo.trips SET fare_amount = fare_amount * 1.1, total_amount = total_amount + 2.0, "
            f"updated_at = SYSUTCDATETIME() WHERE trip_id IN ({','.join(['%s'] * len(part))})",
            tuple(part),
        )
    for part in chunks(picked[updates:]):
        cur.execute(f"DELETE FROM dbo.trips WHERE trip_id IN ({','.join(['%s'] * len(part))})", tuple(part))
    seed(cur, inserts)
    ops_conn.commit()
    # an update writes 2 change rows (before and after image), an insert or delete writes 1
    return {
        "inserts": inserts,
        "updates": updates,
        "deletes": deletes,
        "ct_rows": inserts + 2 * updates + deletes,
    }


def backfill_numbers(dw_conn) -> dict:
    cur = dw_conn.cursor()
    cur.execute(
        "SELECT task_id, rows_written, DATEDIFF_BIG(MILLISECOND, started_at, ended_at) FROM ("
        "SELECT *, ROW_NUMBER() OVER (PARTITION BY task_id ORDER BY run_id DESC) AS rn FROM ops.pipeline_runs "
        "WHERE dag_id = 'tlc_backfill' AND status = 'success' AND (task_id LIKE 'load_staging[[]%' "
        "OR task_id LIKE 'build_fact[[]%')) r WHERE rn = 1 ORDER BY task_id"
    )
    out = {}
    for task_id, rows, ms in cur.fetchall():
        seconds = (ms or 0) / 1000
        out[task_id] = {
            "rows": rows,
            "seconds": round(seconds, 2),
            "rows_per_sec": round(rows / seconds) if seconds else None,
        }
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--changes", type=int, default=20000)
    ap.add_argument("--base-rows", type=int, default=100000)
    args = ap.parse_args()
    s = get_settings()

    with (
        closing(mssql_connect(s.mssql_ops_db, "etl", timeout=1800)) as ops,
        closing(mssql_connect(s.mssql_dw_db, "etl", timeout=1800)) as dw,
    ):
        cur = ops.cursor()
        start = captured(cur)
        cur.execute(f"DELETE FROM dbo.trips WHERE {MARK}")  # leftovers from an interrupted run
        start += cur.rowcount
        ops.commit()
        wait_for_capture(ops, start)
        seed(cur, args.base_rows)
        ops.commit()
        wait_for_capture(ops, start + args.base_rows)
        cdc.run_cdc(ops, dw, "bench-seed")  # DW and watermark now match ops

        change_set = apply_changes(ops, args.changes)
        wait_for_capture(ops, start + args.base_rows + change_set["ct_rows"])
        cur.execute("SELECT COUNT(*) FROM dbo.trips")
        ops_rows = cur.fetchone()[0]

        t0 = time.monotonic()
        full = cdc.full_reload_ops(ops, dw, "bench-full", commit=False)
        full_s = time.monotonic() - t0

        t0 = time.monotonic()
        inc = cdc.run_cdc(ops, dw, "bench-cdc")
        inc_s = time.monotonic() - t0

        cur.execute(f"DELETE FROM dbo.trips WHERE {MARK}")
        cleanup = cur.rowcount
        ops.commit()
        wait_for_capture(ops, start + args.base_rows + change_set["ct_rows"] + cleanup)
        cdc.run_cdc(ops, dw, "bench-cleanup")
        backfill = backfill_numbers(dw)

    numbers = {
        "changes_applied": args.changes,
        "change_set": change_set,
        "ops_rows_at_load": ops_rows,
        "full_reload": {"seconds": round(full_s, 2), "rows_loaded": full.rows_written},
        "incremental_cdc": {
            "seconds": round(inc_s, 2),
            "rows_read": inc.rows_read,
            "rows_written": inc.rows_written,
        },
        "speedup_x": round(full_s / inc_s, 1) if inc_s else None,
        "backfill": backfill or "no tlc_backfill run found in ops.pipeline_runs",
    }
    path = write_results(
        "load_bench",
        "full reload of every ops.trips row into dw.fact_trip (timed before commit, then rolled back)",
        numbers,
    )
    print(f"wrote {path}: full {full_s:.1f}s vs CDC {inc_s:.1f}s, speedup {numbers['speedup_x']}x")


if __name__ == "__main__":
    main()
