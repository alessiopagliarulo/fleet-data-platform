"""HTTP routes. Dependencies (pool, trino, cache) live on app.state so tests can swap them."""

import asyncio
import calendar
import time
from datetime import date
from pathlib import Path
from typing import Annotated

import anyio
from fastapi import APIRouter, Depends, HTTPException, Query, Request
from fastapi.responses import FileResponse

from fleet.api.auth import require_key
from fleet.api.cache import cache_key
from fleet.api.pipeline import pipeline_health
from fleet.api.schemas import (
    AskRequest,
    CacheStats,
    DimensionInfo,
    Health,
    MetricCatalog,
    MetricInfo,
    MetricResult,
    PipelineHealth,
    Reconciliation,
)
from fleet.contracts import AgentAnswer, MetricRequest
from fleet.semantic import compile_request, load_model

MAX_RANGE_DAYS = 400

public = APIRouter()
private = APIRouter(dependencies=[Depends(require_key)])


async def _is_up(probe) -> bool:
    try:
        await probe()
        return True
    except Exception:  # noqa: BLE001 - any failure means "not reachable"
        return False


@public.get("/health", response_model=Health, tags=["ops"])
async def health(request: Request) -> Health:
    """Reachability of SQL Server, Redis and Trino. Always 200; `status` says if anything is down."""
    s = request.app.state
    sql, redis, trino = await asyncio.gather(
        _is_up(lambda: s.pool.fetch("SELECT 1 AS ok")),
        s.cache.ping(),
        _is_up(lambda: s.trino.fetch("SELECT 1", timeout=5)),
    )
    up = lambda ok: "up" if ok else "down"  # noqa: E731
    return Health(
        status="ok" if sql and redis and trino else "degraded",
        sqlserver=up(sql),
        redis=up(redis),
        trino=up(trino),
    )


@public.get("/demo", tags=["demo"], response_class=FileResponse)
async def demo() -> FileResponse:
    """One-page demo UI for the agent. Loads without a key; the page sends the key on /ask."""
    return FileResponse(Path(__file__).parent / "static" / "demo.html")


@private.get("/metrics", response_model=MetricCatalog, tags=["metrics"])
async def list_metrics() -> MetricCatalog:
    """Every metric and dimension in the semantic layer."""
    m = load_model()
    return MetricCatalog(
        metrics=[MetricInfo(**x.model_dump(include=set(MetricInfo.model_fields))) for x in m.metrics],
        dimensions=[DimensionInfo(name=d.name, description=d.description) for d in m.dimensions],
        grains=list(m.grains),
    )


def _build_request(
    name: str, start: date, end: date, grain: str | None, group_by: str | None, filters: list[str]
) -> MetricRequest:
    if end < start:
        raise HTTPException(400, "end must not be before start")
    if (end - start).days + 1 > MAX_RANGE_DAYS:
        raise HTTPException(400, f"range is limited to {MAX_RANGE_DAYS} days")
    parsed: dict[str, str] = {}
    for f in filters:
        dim, sep, value = f.partition(":")
        if not sep or not value:
            raise HTTPException(400, f"filter must look like dimension:value, got {f!r}")
        parsed[dim] = value
    if grain and grain not in load_model().grains:
        raise HTTPException(400, f"unknown grain: {grain}")
    return MetricRequest(
        metric=name,
        start=start,
        end=end,
        grain=grain or None,
        group_by=[g for g in (group_by or "").split(",") if g],
        filters=parsed,
    )


@private.get(
    "/metrics/{name}",
    response_model=MetricResult,
    tags=["metrics"],
    responses={400: {"description": "Unknown metric, dimension or grain; bad range"}},
)
async def get_metric(
    request: Request,
    name: str,
    start: Annotated[date, Query(description="First day, YYYY-MM-DD", examples=["2024-01-01"])],
    end: Annotated[date, Query(description="Last day, inclusive", examples=["2024-01-31"])],
    grain: Annotated[str | None, Query(description="day, week or month", examples=["day"])] = None,
    group_by: Annotated[
        str | None, Query(description="Comma-separated dimensions", examples=["pickup_borough"])
    ] = None,
    filter: Annotated[  # noqa: A002 - the query parameter is named `filter`
        list[str] | None,
        Query(description="dimension:value, repeatable", examples=["payment_type:Credit card"]),
    ] = None,
) -> MetricResult:
    """Run one metric from the semantic layer, with optional grain, grouping and filters."""
    t0 = time.perf_counter()
    req = _build_request(name, start, end, grain, group_by, filter or [])
    model = load_model()
    try:
        sql, params = compile_request(model, req)
        metric = model.metric(name)
    except (KeyError, ValueError) as e:
        raise HTTPException(400, str(e.args[0])) from e
    s = request.app.state
    rows, cached = await s.cache.get_or_compute(cache_key(sql, params), lambda: s.pool.fetch(sql, params))
    request.state.cached = cached
    return MetricResult(
        metric=metric.name,
        unit=metric.unit,
        definition=metric.description,
        sql=sql,
        rows=rows,
        cached=cached,
        elapsed_ms=round((time.perf_counter() - t0) * 1000, 2),
    )


@private.get("/cache/stats", response_model=CacheStats, tags=["ops"])
async def cache_stats(request: Request) -> CacheStats:
    """Cache hit and miss counters (kept in Redis)."""
    return CacheStats(**await request.app.state.cache.stats())


@private.get("/pipeline/health", response_model=PipelineHealth, tags=["ops"])
async def get_pipeline_health(request: Request) -> PipelineHealth:
    """Latest run per task, failures in the last 24 h, data freshness and the latest DQ results."""
    return PipelineHealth(**await pipeline_health(request.app.state.pool))


RECON_SQL = """
SELECT l.trips AS lake_trips, l.revenue AS lake_revenue, w.trips AS dw_trips, w.revenue AS dw_revenue
FROM (SELECT count(*) AS trips, coalesce(sum(total_amount), 0) AS revenue
      FROM lake.raw.yellow_trips WHERE year = ? AND month = ?) l
CROSS JOIN (SELECT count(*) AS trips, coalesce(sum(total_amount), 0) AS revenue
            FROM dw.dw.fact_trip
            WHERE source_system = 'tlc' AND is_deleted = false AND pickup_date_key BETWEEN ? AND ?) w"""


def _pct(new: float, base: float) -> float | None:
    return round((new - base) / base * 100, 4) if base else None


@private.get("/reconciliation", response_model=Reconciliation, tags=["ops"])
async def reconciliation(
    request: Request,
    month: Annotated[str, Query(pattern=r"^\d{4}-(0[1-9]|1[0-2])$", examples=["2024-01"])],
) -> Reconciliation:
    """Lake vs warehouse trip count and revenue for one month (TLC rows), via a Trino federated query."""
    year, mon = int(month[:4]), int(month[5:])
    key = year * 10000 + mon * 100
    last = calendar.monthrange(year, mon)[1]
    (row,) = await request.app.state.trino.fetch(RECON_SQL, [year, mon, key + 1, key + last])
    lake = {"trips": int(row["lake_trips"]), "revenue": float(row["lake_revenue"])}
    dw = {"trips": int(row["dw_trips"]), "revenue": float(row["dw_revenue"])}
    return Reconciliation(
        month=month,
        lake=lake,
        warehouse=dw,
        trips_diff_pct=_pct(dw["trips"], lake["trips"]),
        revenue_diff_pct=_pct(dw["revenue"], lake["revenue"]),
    )


@private.post(
    "/ask",
    response_model=AgentAnswer,
    tags=["agent"],
    responses={503: {"description": "Agent not available (no ANTHROPIC_API_KEY or agent module missing)"}},
)
async def ask(request: Request, body: AskRequest) -> AgentAnswer:
    """Answer a plain-English metric question with the LLM agent (checked, read-only SQL)."""
    if not request.app.state.settings.anthropic_api_key:
        raise HTTPException(503, "agent unavailable: ANTHROPIC_API_KEY is not set")
    try:
        from fleet.agent import answer  # owned by another lane; imported lazily
    except ImportError as e:
        raise HTTPException(503, "agent unavailable: fleet.agent is not installed") from e
    return await anyio.to_thread.run_sync(answer, body.question)
