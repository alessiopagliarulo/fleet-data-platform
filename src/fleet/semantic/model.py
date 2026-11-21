from functools import lru_cache
from pathlib import Path

import yaml
from pydantic import BaseModel, Field, model_validator


class Metric(BaseModel):
    name: str
    description: str
    sql: str
    filters: list[str] = Field(default_factory=list)
    unit: str
    owner: str


class Dimension(BaseModel):
    name: str
    description: str
    sql: str
    join: str | None = None


class SemanticModel(BaseModel):
    version: int
    base_table: str
    base_alias: str
    date_join: str
    base_filters: list[str]
    joins: dict[str, str]
    dimensions: list[Dimension]
    grains: dict[str, str]
    metrics: list[Metric]

    @model_validator(mode="after")
    def _check_refs(self) -> "SemanticModel":
        for d in self.dimensions:
            if d.join and d.join not in self.joins:
                raise ValueError(f"dimension {d.name} uses unknown join {d.join}")
        names = [m.name for m in self.metrics] + [d.name for d in self.dimensions]
        if len(names) != len(set(names)):
            raise ValueError("metric and dimension names must be unique")
        return self

    def metric(self, name: str) -> Metric:
        for m in self.metrics:
            if m.name == name:
                return m
        raise KeyError(f"unknown metric: {name}")

    def dimension(self, name: str) -> Dimension:
        for d in self.dimensions:
            if d.name == name:
                return d
        raise KeyError(f"unknown dimension: {name}")


@lru_cache
def load_model(path: Path | None = None) -> SemanticModel:
    from fleet.config import get_settings

    p = path or get_settings().metrics_path
    return SemanticModel.model_validate(yaml.safe_load(Path(p).read_text()))
