"""Response models. Examples show up in the OpenAPI docs."""

from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, StringConstraints

Up = Literal["up", "down"]


class Health(BaseModel):
    status: Literal["ok", "degraded"]
    sqlserver: Up
    redis: Up
    trino: Up
    model_config = ConfigDict(
        json_schema_extra={"example": {"status": "ok", "sqlserver": "up", "redis": "up", "trino": "up"}}
    )


class MetricInfo(BaseModel):
    name: str
    description: str
    unit: str
    owner: str


class DimensionInfo(BaseModel):
    name: str
    description: str


class MetricCatalog(BaseModel):
    metrics: list[MetricInfo]
    dimensions: list[DimensionInfo]
    grains: list[str]


class MetricResult(BaseModel):
    metric: str
    unit: str
    definition: str = Field(description="Business definition from semantic/metrics.yaml")
    sql: str = Field(description="Compiled T-SQL; values are bound parameters, not inlined")
    rows: list[dict]
    cached: bool
    elapsed_ms: float
    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "metric": "revenue_per_mile",
                "unit": "usd_per_mile",
                "definition": "Total revenue divided by total trip distance.",
                "sql": "SELECT TOP (1000) ... AS period, ... AS value FROM dw.fact_trip f ...",
                "rows": [{"period": "2024-01-01", "value": 7.42}],
                "cached": False,
                "elapsed_ms": 41.3,
            }
        }
    )


class TaskRun(BaseModel):
    dag_id: str
    task_id: str
    status: str
    started_at: str
    ended_at: str | None = None
    rows_written: int | None = None
    error: str | None = None


class Freshness(BaseModel):
    source_system: str
    last_loaded_at: str
    age_seconds: float


class DQCheck(BaseModel):
    check_name: str
    table_name: str
    status: Literal["pass", "fail"]
    run_at: str
    observed: float | None = None
    threshold: float | None = None


class PipelineHealth(BaseModel):
    status: Literal["ok", "degraded", "failing"] = Field(
        description="failing: a task's latest run failed or a DQ check fails. "
        "degraded: a failure in the last 24 h that later recovered. ok otherwise."
    )
    latest_runs: list[TaskRun]
    failures_24h: list[TaskRun]
    freshness: list[Freshness]
    dq_checks: list[DQCheck]


class Side(BaseModel):
    trips: int
    revenue: float


class Reconciliation(BaseModel):
    month: str
    lake: Side
    warehouse: Side
    trips_diff_pct: float | None = Field(description="(warehouse - lake) / lake * 100")
    revenue_diff_pct: float | None
    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "month": "2024-01",
                "lake": {"trips": 2964624, "revenue": 79437000.5},
                "warehouse": {"trips": 2964624, "revenue": 79437000.5},
                "trips_diff_pct": 0.0,
                "revenue_diff_pct": 0.0,
            }
        }
    )


class AskRequest(BaseModel):
    question: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=500)]
    model_config = ConfigDict(
        json_schema_extra={"example": {"question": "Revenue per mile in Manhattan last week?"}}
    )


class CacheStats(BaseModel):
    available: bool
    hits: int
    misses: int
    hit_rate: float | None
