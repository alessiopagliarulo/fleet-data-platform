import fakeredis
import fakeredis.aioredis
import pytest
from fastapi.testclient import TestClient

from fleet.api.main import create_app
from fleet.config import Settings

KEY = "test-key"


class FakePool:
    """Records every (sql, params) and returns canned rows; `responses` maps a SQL substring to rows."""

    def __init__(self, rows=None, responses=None):
        self.calls: list[tuple[str, dict | None]] = []
        self.rows = rows if rows is not None else [{"period": "2024-01-01", "value": 7.5}]
        self.responses = responses or {}

    async def fetch(self, sql, params=None):
        self.calls.append((sql, params))
        for needle, rows in self.responses.items():
            if needle in sql:
                return rows
        return self.rows

    def close(self):
        pass


class FakeTrino:
    def __init__(self, rows=None):
        self.calls = []
        self.rows = rows or [{"lake_trips": 100, "lake_revenue": 1000.0, "dw_trips": 99, "dw_revenue": 990.0}]

    async def fetch(self, sql, params=None, timeout=None):
        self.calls.append((sql, params))
        return self.rows


@pytest.fixture
def server():
    return fakeredis.FakeServer()


@pytest.fixture
def pool():
    return FakePool()


@pytest.fixture
def trino():
    return FakeTrino()


@pytest.fixture
def client(server, pool, trino):
    app = create_app(
        settings=Settings(api_key=KEY, anthropic_api_key=""),
        pool=pool,
        trino=trino,
        redis=fakeredis.aioredis.FakeRedis(server=server),
    )
    with TestClient(app, headers={"X-API-Key": KEY}) as c:
        yield c
