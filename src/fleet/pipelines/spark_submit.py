"""Submit the Scala job to the Spark standalone master through its REST submission server and wait for it."""

import contextlib
import os
import time
from collections.abc import Callable
from typing import Any

import httpx

SPARK_VERSION = "3.5.3"
JAR = "file:/opt/spark/app/fleet-spark.jar"  # baked into the image, so the worker finds it locally
MAIN_CLASS = "fleet.DailyZoneMetrics"
DONE_STATES = {"FINISHED", "FAILED", "ERROR", "KILLED"}
POLL_SECONDS = 5
TIMEOUT_SECONDS = 1800
MAX_POLL_FAILURES = 3  # consecutive; a master restart or network blip should not orphan the driver


class SparkJobError(Exception):
    pass


def rest_url() -> str:
    return os.environ.get("SPARK_REST_URL", "http://localhost:6066")  # compose sets the in-network host


def _create_request(months: str) -> dict[str, Any]:
    return {
        "action": "CreateSubmissionRequest",
        "appArgs": [months],
        "appResource": JAR,
        "clientSparkVersion": SPARK_VERSION,
        "environmentVariables": {"SPARK_ENV_LOADED": "1"},
        "mainClass": MAIN_CLASS,
        "sparkProperties": {
            "spark.app.name": f"daily_zone_metrics[{months}]",
            "spark.master": os.environ.get("SPARK_MASTER_URL", "spark://spark-master:7077"),
            "spark.submit.deployMode": "cluster",
            "spark.jars": JAR,
            "spark.driver.memory": "512m",
            "spark.executor.memory": "512m",
            "spark.executor.cores": "1",
        },
    }


def _kill(client: httpx.Client, sid: str) -> None:
    with contextlib.suppress(Exception):  # best effort: never mask the real error
        client.post(f"/v1/submissions/kill/{sid}")


def _poll(client: httpx.Client, sid: str) -> dict[str, Any]:
    """One status call. Raises SparkJobError if the master no longer knows the submission."""
    status = client.get(f"/v1/submissions/status/{sid}")
    status.raise_for_status()
    payload = status.json()
    if payload.get("success") is False:
        raise SparkJobError(f"{sid} unknown to the master: {payload.get('message', payload)}")
    return payload


def submit_and_wait(
    months: str,
    client: httpx.Client | None = None,
    poll_seconds: float = POLL_SECONDS,
    timeout_seconds: float = TIMEOUT_SECONDS,
    sleep: Callable[[float], None] = time.sleep,
) -> str:
    """Submit the job for YYYY-MM or a range YYYY-MM:YYYY-MM (one Spark app) and poll until it ends.

    Returns the submission id, raises on failure.

    Any non-normal exit after the submit kills the driver, so a retry never runs a duplicate.
    """
    client = client or httpx.Client(base_url=rest_url(), timeout=30)
    created = client.post("/v1/submissions/create", json=_create_request(months))
    created.raise_for_status()
    body = created.json()
    sid = body.get("submissionId")
    if not body.get("success") or not sid:
        raise SparkJobError(f"submit rejected: {body.get('message', body)}")
    deadline = time.monotonic() + timeout_seconds
    failures = 0
    try:
        while True:
            try:
                payload = _poll(client, sid)
                failures = 0
            except (httpx.HTTPError, ValueError) as exc:  # transient: 5xx, timeout, non-JSON body
                failures += 1
                if failures >= MAX_POLL_FAILURES:
                    raise SparkJobError(f"{sid}: status polling failed {failures} times: {exc!r}") from exc
                payload = {}
            state = payload.get("driverState", "UNKNOWN")
            if state in DONE_STATES:
                break
            if time.monotonic() >= deadline:
                raise SparkJobError(f"{sid} still {state} after {timeout_seconds:.0f}s")
            sleep(poll_seconds)
    except BaseException:
        _kill(client, sid)
        raise
    if state != "FINISHED":
        raise SparkJobError(f"{sid} ended {state}: {payload.get('message', '')}")
    return sid
