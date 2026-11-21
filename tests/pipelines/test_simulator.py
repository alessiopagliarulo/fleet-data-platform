import random
from datetime import datetime, timedelta

import pytest

from fleet.simulator import model
from fleet.simulator.model import Simulator, load_profiles

T0 = datetime(2026, 1, 1, 12, 0, 0)


@pytest.fixture(scope="module")
def profiles():
    return load_profiles()


def drive(sim: Simulator, n: int):
    """Create n trips, then step a fake clock until every trip has finished. Returns all actions."""
    actions, now, next_id = [], T0, 1
    for _ in range(n):
        a = sim.new_trip(now)
        a.trip.trip_id, next_id = next_id, next_id + 1
        actions.append(a)
    while sim.active:
        now += timedelta(seconds=10)
        actions += sim.due_actions(now)
    return actions


def test_profiles_come_from_real_fixture_trips(profiles):
    assert len(profiles) > 5000 and all(p.distance > 0 and p.fare > 0 for p in profiles)


def test_lifecycle_order_and_rates(profiles):
    sim = Simulator(profiles, random.Random(7))
    actions = drive(sim, 4000)
    by_trip: dict[int, list] = {}
    for a in actions:
        by_trip.setdefault(a.trip.trip_id, []).append(a)

    cancelled = completed = adjusted = deleted = 0
    for acts in by_trip.values():
        assert acts[0].kind == "insert" and acts[0].values["status"] == "requested"
        statuses = [a.values.get("status") for a in acts[1:] if a.kind == "update"]
        if statuses[0] == "cancelled":
            cancelled += 1
            assert len(acts) == 2
            continue
        assert statuses[:2] == ["picked_up", "completed"]
        completed += 1
        tail = acts[3:]
        if tail:
            assert len(tail) == 1
            if tail[0].kind == "delete":
                deleted += 1
            else:
                adjusted += 1
                assert set(tail[0].values) == {"fare_amount", "total_amount"}
    assert 0.03 < cancelled / 4000 < 0.07
    assert 0.01 < adjusted / completed < 0.035
    assert 0 < deleted < 30
    assert not sim.active


def test_zones_in_range_and_completed_values_filled(profiles):
    actions = drive(Simulator(profiles, random.Random(1)), 200)
    for a in actions:
        if a.kind == "insert":
            assert 1 <= a.values["pu_zone_id"] <= 263
        elif a.values.get("status") == "completed":
            v = a.values
            assert 1 <= v["do_zone_id"] <= 263
            assert v["total_amount"] == round(v["fare_amount"] + v["tip_amount"] + v["tolls_amount"], 2)


def test_trip_not_advanced_before_it_is_due_or_has_an_id(profiles):
    sim = Simulator(profiles, random.Random(3))
    a = sim.new_trip(T0)
    assert sim.due_actions(T0 + timedelta(hours=1)) == []  # no trip_id yet: insert not applied
    a.trip.trip_id = 1
    assert sim.due_actions(T0) == []
    assert len(sim.due_actions(T0 + timedelta(seconds=model.STAGE_SECONDS[1] + 1))) == 1
