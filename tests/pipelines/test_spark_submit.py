import json

import httpx
import pytest

from fleet.pipelines import spark_submit as ss


def client(states, create=None):
    """A MockTransport master: create answers once, status walks through `states`."""
    states = iter(states)
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append((request.method, request.url.path))
        if request.url.path == "/v1/submissions/create":
            calls.append(("BODY", json.loads(request.content)))
            return httpx.Response(200, json=create or {"success": True, "submissionId": "driver-1"})
        if request.url.path.startswith("/v1/submissions/status/"):
            return httpx.Response(200, json={"driverState": next(states), "message": "boom"})
        return httpx.Response(200, json={"success": True})

    return httpx.Client(base_url="http://spark", transport=httpx.MockTransport(handler)), calls


def test_polls_until_finished_and_sends_the_month():
    c, calls = client(["SUBMITTED", "RUNNING", "FINISHED"])
    assert ss.submit_and_wait("2024-01", c, sleep=lambda s: None) == "driver-1"
    body = next(b for m, b in calls if m == "BODY")
    assert body["appArgs"] == ["2024-01"] and body["mainClass"] == ss.MAIN_CLASS
    assert [p for m, p in calls if m == "GET"] == ["/v1/submissions/status/driver-1"] * 3


def test_range_is_sent_as_one_app():
    c, calls = client(["FINISHED"])
    ss.submit_and_wait("2024-01:2024-12", c, sleep=lambda s: None)
    body = next(b for m, b in calls if m == "BODY")
    assert body["appArgs"] == ["2024-01:2024-12"]
    assert body["sparkProperties"]["spark.app.name"] == "daily_zone_metrics[2024-01:2024-12]"


@pytest.mark.parametrize("state", ["FAILED", "ERROR", "KILLED"])
def test_terminal_failure_raises(state):
    c, _ = client(["RUNNING", state])
    with pytest.raises(ss.SparkJobError, match=state):
        ss.submit_and_wait("2024-01", c, sleep=lambda s: None)


def test_rejected_submission_raises():
    c, _ = client([], create={"success": False, "message": "bad version"})
    with pytest.raises(ss.SparkJobError, match="bad version"):
        ss.submit_and_wait("2024-01", c)


def test_timeout_kills_the_job():
    c, calls = client(["RUNNING"] * 10)
    with pytest.raises(ss.SparkJobError, match="still RUNNING"):
        ss.submit_and_wait("2024-01", c, poll_seconds=0, timeout_seconds=0, sleep=lambda s: None)
    assert ("POST", "/v1/submissions/kill/driver-1") in calls


def flaky_client(first_errors, states):
    """Status replays first_errors (raise or return), then `states`."""
    calls = []
    errors = iter(first_errors)
    states = iter(states)

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.path)
        if request.url.path == "/v1/submissions/create":
            return httpx.Response(200, json={"success": True, "submissionId": "driver-1"})
        if "/status/" in request.url.path:
            err = next(errors, None)
            if isinstance(err, Exception):
                raise err
            if err is not None:
                return err
            return httpx.Response(200, json={"driverState": next(states)})
        return httpx.Response(200, json={"success": True})

    return httpx.Client(base_url="http://spark", transport=httpx.MockTransport(handler)), calls


def test_one_transient_poll_failure_is_tolerated():
    c, calls = flaky_client([httpx.Response(503)], ["RUNNING", "FINISHED"])
    assert ss.submit_and_wait("2024-01", c, sleep=lambda s: None) == "driver-1"
    assert "/v1/submissions/kill/driver-1" not in calls


@pytest.mark.parametrize(
    "bad", [httpx.Response(503), httpx.ReadTimeout("slow"), httpx.Response(200, text="<html>")]
)
def test_repeated_poll_failures_kill_the_driver(bad):
    c, calls = flaky_client([bad] * 3, [])
    with pytest.raises(ss.SparkJobError, match="polling failed"):
        ss.submit_and_wait("2024-01", c, sleep=lambda s: None)
    assert "/v1/submissions/kill/driver-1" in calls


def test_create_without_submission_id_raises():
    c, _ = client([], create={"success": True})
    with pytest.raises(ss.SparkJobError, match="rejected"):
        ss.submit_and_wait("2024-01", c)


def test_status_success_false_raises_and_kills():
    c, calls = flaky_client([httpx.Response(200, json={"success": False, "message": "no such driver"})], [])
    with pytest.raises(ss.SparkJobError, match="no such driver"):
        ss.submit_and_wait("2024-01", c, sleep=lambda s: None)
    assert "/v1/submissions/kill/driver-1" in calls
