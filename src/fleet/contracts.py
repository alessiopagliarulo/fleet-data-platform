"""Shared data contracts between lanes. Change only via the orchestrator."""

from datetime import date
from typing import Literal

from pydantic import BaseModel, Field

Grain = Literal["day", "week", "month"]


class MetricRequest(BaseModel):
    """A structured metric query. The API builds one from query params; the agent emits one."""

    metric: str
    start: date
    end: date  # inclusive
    grain: Grain | None = None
    group_by: list[str] = Field(default_factory=list)  # dimension names from metrics.yaml
    filters: dict[str, str | int] = Field(default_factory=dict)  # dimension name -> equals value
    limit: int = Field(default=1000, ge=1, le=10000)
    order: Literal["value_desc", "value_asc"] | None = None  # sort by the metric value; with limit = top-N


class AgentAnswer(BaseModel):
    """What fleet.agent.answer(question) returns and POST /ask serves."""

    question: str
    answer: str  # one plain sentence with the number
    request: MetricRequest | None = None  # set when the question mapped to a semantic-layer metric
    sql: str  # the exact SQL that ran (T-SQL)
    columns: list[str]
    rows: list[list]
    model: str
    input_tokens: int = 0
    output_tokens: int = 0
    latency_ms: int = 0
    error: str | None = None
