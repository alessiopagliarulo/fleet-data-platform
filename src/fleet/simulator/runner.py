"""Drive the Simulator against fleet_ops.dbo.trips at SIM_TRIPS_PER_MIN until SIGTERM or SIM_MINUTES."""

import logging
import os
import signal
import threading
import time
from datetime import UTC, datetime

from fleet.config import get_settings
from fleet.db import mssql_connect
from fleet.simulator.model import Action, Simulator, load_profiles

log = logging.getLogger("fleet.simulator")

TICK_SECONDS = 1.0
ALLOWED_COLUMNS = {
    "vendor_id", "status", "requested_at", "pickup_at", "dropoff_at", "pu_zone_id", "do_zone_id",
    "passenger_count", "trip_distance_mi", "fare_amount", "tip_amount", "tolls_amount", "total_amount",
    "payment_type_id",
}  # fmt: skip


def apply(cur, action: Action) -> None:
    """Run one Action. Column names come from model.py only; values are always parameters."""
    cols = list(action.values)
    assert set(cols) <= ALLOWED_COLUMNS  # noqa: S101
    if action.kind == "insert":
        cur.execute(
            f"INSERT INTO dbo.trips ({','.join(cols)}) OUTPUT INSERTED.trip_id "
            f"VALUES ({','.join(['%s'] * len(cols))})",
            tuple(action.values.values()),
        )
        action.trip.trip_id = int(cur.fetchone()[0])
    elif action.kind == "update":
        sets = ", ".join(f"{c} = %s" for c in cols)
        cur.execute(
            f"UPDATE dbo.trips SET {sets}, updated_at = SYSUTCDATETIME() WHERE trip_id = %s",
            (*action.values.values(), action.trip.trip_id),
        )
    else:
        cur.execute("DELETE FROM dbo.trips WHERE trip_id = %s", (action.trip.trip_id,))


def run(trips_per_min: float, minutes: float | None, stop: threading.Event) -> int:
    sim = Simulator(load_profiles())
    conn = mssql_connect(get_settings().mssql_ops_db, "etl")
    cur = conn.cursor()
    deadline = time.monotonic() + minutes * 60 if minutes else None
    owed, changes, last = 0.0, 0, time.monotonic()
    log.info("simulator started: %s trips/min", trips_per_min)
    while not stop.is_set() and (deadline is None or time.monotonic() < deadline):
        now_mono = time.monotonic()
        owed += trips_per_min / 60 * (now_mono - last)
        last = now_mono
        now = datetime.now(UTC).replace(tzinfo=None)
        try:
            # Updates first: a trip inserted this tick is not due yet anyway.
            actions = sim.due_actions(now)
            actions += [sim.new_trip(now) for _ in range(int(owed))]
            owed -= int(owed)
            for a in actions:
                apply(cur, a)
            conn.commit()
            changes += len(actions)
        except Exception:
            conn.rollback()
            raise
        stop.wait(TICK_SECONDS)
    conn.close()
    log.info("simulator stopped after %d changes", changes)
    return changes


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    minutes = os.environ.get("SIM_MINUTES")
    run(float(os.environ.get("SIM_TRIPS_PER_MIN", "60")), float(minutes) if minutes else None, stop)
