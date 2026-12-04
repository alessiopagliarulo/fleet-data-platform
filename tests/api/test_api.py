import sys
import types

import pytest
from fastapi.testclient import TestClient

from fleet.api.main import create_app
from fleet.api.pipeline import overall_status
from fleet.config import Settings
from fleet.contracts import AgentAnswer

RANGE = {"start": "2024-01-01", "end": "2024-01-31"}


def test_auth(client):
    url = "/metrics"
    assert client.get(url, headers={"X-API-Key": ""}).status_code == 401
    assert client.get(url, headers={"X-API-Key": "wrong"}).status_code == 401
    assert client.get(url).status_code == 200
    assert client.get("/health", headers={"X-API-Key": "wrong"}).status_code == 200
    assert client.get("/docs", headers={"X-API-Key": "wrong"}).status_code == 200


def test_refuses_to_start_without_key():
    with pytest.raises(RuntimeError), TestClient(create_app(settings=Settings(api_key=""))):
        pass


def test_list_metrics(client):
    body = client.get("/metrics").json()
    assert "revenue_per_mile" in {m["name"] for m in body["metrics"]}
    assert "pickup_borough" in {d["name"] for d in body["dimensions"]}


def test_metric_happy_path(client, pool):
    r = client.get("/metrics/revenue_per_mile", params={**RANGE, "grain": "day"})
    body = r.json()
    assert r.status_code == 200
    assert body["unit"] == "usd_per_mile" and body["rows"] == pool.rows and body["cached"] is False
    assert body["definition"] and "dw.fact_trip" in body["sql"]


def test_values_are_bound_not_inlined(client, pool):
    marker = "Robert'); DROP TABLE x;--"
    r = client.get("/metrics/revenue_per_mile", params={**RANGE, "filter": f"pickup_borough:{marker}"})
    assert r.status_code == 200
    sql, params = pool.calls[-1]
    assert marker not in sql and marker in params.values()
    assert params["start_key"] == 20240101 and params["end_key"] == 20240131


@pytest.mark.parametrize(
    "path, params",
    [
        ("/metrics/nope", RANGE),
        ("/metrics/revenue_per_mile", {**RANGE, "group_by": "nope"}),
        ("/metrics/revenue_per_mile", {**RANGE, "filter": "nope:1"}),
        ("/metrics/revenue_per_mile", {**RANGE, "filter": "no-colon"}),
        ("/metrics/revenue_per_mile", {**RANGE, "grain": "decade"}),
        ("/metrics/revenue_per_mile", {"start": "2024-02-01", "end": "2024-01-01"}),
        ("/metrics/revenue_per_mile", {"start": "2023-01-01", "end": "2024-02-05"}),
    ],
)
def test_bad_requests_are_400(client, pool, path, params):
    assert client.get(path, params=params).status_code == 400
    assert pool.calls == []


def test_second_call_is_cached(client, pool):
    first = client.get("/metrics/revenue_per_mile", params=RANGE).json()
    second = client.get("/metrics/revenue_per_mile", params=RANGE).json()
    assert (first["cached"], second["cached"]) == (False, True)
    assert len(pool.calls) == 1
    assert client.get("/cache/stats").json() == {"available": True, "hits": 1, "misses": 1, "hit_rate": 0.5}


def test_redis_down_still_serves(client, server, pool):
    server.connected = False
    r = client.get("/metrics/revenue_per_mile", params=RANGE)
    assert r.status_code == 200 and r.json()["cached"] is False
    assert client.get("/health").json() == {
        "status": "degraded",
        "sqlserver": "up",
        "redis": "down",
        "trino": "up",
    }
    assert client.get("/cache/stats").json()["available"] is False


def test_ask_503_without_key_or_agent(client):
    assert client.post("/ask", json={"question": "hi"}).status_code == 503


@pytest.mark.parametrize("q", ["", "   ", "x" * 501])
def test_ask_422(client, q):
    assert client.post("/ask", json={"question": q}).status_code == 422


def test_ask_with_agent(server, pool, trino, monkeypatch):
    import fakeredis.aioredis

    fake = types.ModuleType("fleet.agent")
    fake.answer = lambda q: AgentAnswer(
        question=q, answer="7.5 usd", sql="SELECT 1", columns=["v"], rows=[[7.5]], model="fake"
    )
    monkeypatch.setitem(sys.modules, "fleet.agent", fake)
    app = create_app(
        settings=Settings(api_key="k", anthropic_api_key="sk-test"),
        pool=pool,
        trino=trino,
        redis=fakeredis.aioredis.FakeRedis(server=server),
    )
    with TestClient(app, headers={"X-API-Key": "k"}) as c:
        r = c.post("/ask", json={"question": "revenue per mile?"})
    assert r.status_code == 200 and r.json()["answer"] == "7.5 usd"


def test_demo_page_needs_no_key(client):
    r = client.get("/demo", headers={"X-API-Key": ""})
    assert r.status_code == 200
    assert r.headers["content-type"].startswith("text/html")
    assert "/ask" in r.text


def test_reconciliation(client, trino):
    r = client.get("/reconciliation", params={"month": "2024-02"})
    body = r.json()
    assert body["trips_diff_pct"] == -1.0 and body["revenue_diff_pct"] == -1.0
    assert trino.calls[-1][1] == [2024, 2, 20240201, 20240229]
    assert client.get("/reconciliation", params={"month": "2024-13"}).status_code == 422


RUN_OK = {"dag_id": "d", "task_id": "t", "status": "success"}
RUN_BAD = {**RUN_OK, "status": "failed"}
DQ_OK = {"status": "pass"}


@pytest.mark.parametrize(
    "latest, failures, dq, expected",
    [
        ([RUN_OK], [], [DQ_OK], "ok"),
        ([RUN_OK], [RUN_BAD], [DQ_OK], "degraded"),
        ([RUN_BAD], [RUN_BAD], [DQ_OK], "failing"),
        ([RUN_OK], [], [{"status": "fail"}], "failing"),
    ],
)
def test_overall_status(latest, failures, dq, expected):
    assert overall_status(latest, failures, dq) == expected


def test_pipeline_health_endpoint(server, trino):
    import fakeredis.aioredis

    from tests.api.conftest import FakePool

    pool = FakePool(
        responses={
            "FROM ops.pipeline_runs\n) r": [{**RUN_OK, "started_at": "2024-01-01T00:00:00"}],
            "status = 'failed'": [],
            "MAX(loaded_at)": [{"source_system": "tlc", "last_loaded_at": "2024-01-01T00:00:00"}],
            "ops.dq_results": [
                {"check_name": "c", "table_name": "t", "status": "fail", "run_at": "2024-01-01T00:00:00"}
            ],
        }
    )
    app = create_app(
        settings=Settings(api_key="k"),
        pool=pool,
        trino=trino,
        redis=fakeredis.aioredis.FakeRedis(server=server),
    )
    with TestClient(app, headers={"X-API-Key": "k"}) as c:
        body = c.get("/pipeline/health").json()
    assert body["status"] == "failing"
    assert body["freshness"][0]["source_system"] == "tlc" and body["freshness"][0]["age_seconds"] > 0


@pytest.mark.docker
def test_live_api():
    import httpx

    s = Settings()
    r = httpx.get("http://localhost:8000/metrics", headers={"X-API-Key": s.api_key}, timeout=10)
    assert r.status_code == 200
    assert httpx.get("http://localhost:8000/health", timeout=10).json()["sqlserver"] == "up"
