"""Submit the Scala job to the Spark standalone master through its REST submission server and wait for it."""

import os
import time

import httpx

SPARK_VERSION = "3.5.3"
JAR = "file:/opt/spark/app/fleet-spark.jar"  # baked into the image, so the worker finds it locally
MAIN_CLASS = "fleet.DailyZoneMetrics"
DONE_STATES = {"FINISHED", "FAILED", "ERROR", "KILLED"}
POLL_SECONDS = 5
TIMEOUT_SECONDS = 1800


class SparkJobError(Exception):
    pass


def rest_url() -> str:
    return os.environ.get("SPARK_REST_URL", "http://localhost:6066")  # compose sets the in-network host


def _create_request(month: str) -> dict:
    return {
        "action": "CreateSubmissionRequest",
        "appArgs": [month],
        "appResource": JAR,
        "clientSparkVersion": SPARK_VERSION,
        "environmentVariables": {"SPARK_ENV_LOADED": "1"},
        "mainClass": MAIN_CLASS,
        "sparkProperties": {
            "spark.app.name": f"daily_zone_metrics[{month}]",
            "spark.master": os.environ.get("SPARK_MASTER_URL", "spark://spark-master:7077"),
            "spark.submit.deployMode": "cluster",
            "spark.jars": JAR,
            "spark.driver.memory": "512m",
            "spark.executor.memory": "512m",
            "spark.executor.cores": "1",
        },
    }


def submit_and_wait(
    month: str,
    client: httpx.Client | None = None,
    poll_seconds: float = POLL_SECONDS,
    timeout_seconds: float = TIMEOUT_SECONDS,
    sleep=time.sleep,
) -> str:
    """Submit the job for one month and poll until it ends. Returns the submission id, raises on failure."""
    client = client or httpx.Client(base_url=rest_url(), timeout=30)
    created = client.post("/v1/submissions/create", json=_create_request(month))
    created.raise_for_status()
    body = created.json()
    if not body.get("success"):
        raise SparkJobError(f"submit rejected: {body.get('message', body)}")
    sid = body["submissionId"]
    waited = 0.0
    while True:
        status = client.get(f"/v1/submissions/status/{sid}")
        status.raise_for_status()
        payload = status.json()
        state = payload.get("driverState", "UNKNOWN")
        if state in DONE_STATES:
            break
        if waited >= timeout_seconds:
            client.post(f"/v1/submissions/kill/{sid}")
            raise SparkJobError(f"{sid} still {state} after {timeout_seconds:.0f}s, kill requested")
        sleep(poll_seconds)
        waited += poll_seconds
    if state != "FINISHED":
        raise SparkJobError(f"{sid} ended {state}: {payload.get('message', '')}")
    return sid
