"""Trip lifecycle state machine. Pure: no database, no clock, so tests can drive it.

requested -> picked_up -> completed (-> fare adjustment, rarely -> delete)
requested -> cancelled                                  (about 5%)
"""

import random
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path

import pyarrow.parquet as pq

from fleet.config import REPO_ROOT

CANCEL_RATE = 0.05
ADJUST_RATE = 0.02
DELETE_RATE = 0.002
ZONE_IDS = range(1, 264)
STAGE_SECONDS = (5, 30)  # time spent in each state; short so a 5 minute run sees whole lifecycles
FIXTURE = REPO_ROOT / "tests" / "fixtures" / "yellow_sample.parquet"


@dataclass
class Profile:
    """One sampled real trip: the money and distance a simulated trip will end with."""

    vendor_id: int
    passenger_count: int
    distance: float
    fare: float
    tip: float
    tolls: float
    payment_type_id: int
    duration_min: float


def load_profiles(path: Path = FIXTURE) -> list[Profile]:
    cols = [
        "VendorID", "passenger_count", "trip_distance", "fare_amount", "tip_amount", "tolls_amount",
        "payment_type", "tpep_pickup_datetime", "tpep_dropoff_datetime",
    ]  # fmt: skip
    rows = pq.read_table(path, columns=cols).to_pylist()
    out = []
    for r in rows:
        minutes = (r["tpep_dropoff_datetime"] - r["tpep_pickup_datetime"]).total_seconds() / 60
        if (r["trip_distance"] or 0) > 0 and (r["fare_amount"] or 0) > 0 and 1 <= minutes <= 180:
            out.append(
                Profile(
                    r["VendorID"],
                    int(r["passenger_count"] or 1),
                    r["trip_distance"],
                    r["fare_amount"],
                    r["tip_amount"] or 0.0,
                    r["tolls_amount"] or 0.0,
                    int(r["payment_type"] or 1),
                    minutes,
                )  # fmt: skip
            )
    if not out:
        raise ValueError(f"no usable trips in {path}")
    return out


@dataclass
class Action:
    kind: str  # 'insert', 'update' or 'delete'
    trip: "Trip"
    values: dict = field(default_factory=dict)


@dataclass
class Trip:
    state: str
    due: datetime  # when the next transition happens
    profile: Profile
    will_cancel: bool
    will_adjust: bool
    will_delete: bool
    pu_zone_id: int
    do_zone_id: int
    trip_id: int | None = None  # set by the runner after the INSERT


class Simulator:
    def __init__(self, profiles: list[Profile], rng: random.Random | None = None):
        self.profiles = profiles
        self.rng = rng or random.Random()  # noqa: S311
        self.active: list[Trip] = []

    def _after(self, now: datetime) -> datetime:
        return now + timedelta(seconds=self.rng.uniform(*STAGE_SECONDS))

    def new_trip(self, now: datetime) -> Action:
        r = self.rng
        trip = Trip(
            "requested", self._after(now), r.choice(self.profiles), r.random() < CANCEL_RATE,
            r.random() < ADJUST_RATE, r.random() < DELETE_RATE, r.choice(ZONE_IDS), r.choice(ZONE_IDS),
        )  # fmt: skip
        self.active.append(trip)
        p = trip.profile
        return Action(
            "insert", trip,
            {
                "vendor_id": p.vendor_id, "status": "requested", "requested_at": now,
                "pu_zone_id": trip.pu_zone_id,
            },
        )  # fmt: skip

    def advance(self, trip: Trip, now: datetime) -> Action | None:
        """Move one trip whose time is due to its next state. Returns the DB change, if any."""
        p = trip.profile
        if trip.state == "requested":
            if trip.will_cancel:
                self._finish(trip)
                return Action("update", trip, {"status": "cancelled"})
            trip.state, trip.due = "picked_up", self._after(now)
            return Action(
                "update",
                trip,
                {"status": "picked_up", "pickup_at": now, "passenger_count": p.passenger_count},
            )
        if trip.state == "picked_up":
            total = round(p.fare + p.tip + p.tolls, 2)
            trip.state, trip.due = "completed", self._after(now)
            if not (trip.will_adjust or trip.will_delete):
                self._finish(trip)
            return Action(
                "update", trip,
                {
                    "status": "completed", "dropoff_at": now, "do_zone_id": trip.do_zone_id,
                    "trip_distance_mi": p.distance, "fare_amount": p.fare, "tip_amount": p.tip,
                    "tolls_amount": p.tolls, "total_amount": total, "payment_type_id": p.payment_type_id,
                },
            )  # fmt: skip
        # completed, waiting for a late adjustment or a delete
        self._finish(trip)
        if trip.will_delete:
            return Action("delete", trip)
        fare = round(p.fare * self.rng.uniform(0.85, 1.25), 2)
        return Action("update", trip, {"fare_amount": fare, "total_amount": round(fare + p.tip + p.tolls, 2)})

    def _finish(self, trip: Trip) -> None:
        self.active.remove(trip)

    def due_actions(self, now: datetime) -> list[Action]:
        actions = [self.advance(t, now) for t in list(self.active) if t.due <= now and t.trip_id is not None]
        return [a for a in actions if a]
