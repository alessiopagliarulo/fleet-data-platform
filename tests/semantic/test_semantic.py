from datetime import date

import pytest
import sqlglot

from fleet.contracts import MetricRequest
from fleet.semantic import compile_request, load_model
from fleet.semantic.docs import render


@pytest.fixture(scope="module")
def model():
    return load_model()


def test_every_metric_compiles_to_valid_tsql(model):
    for m in model.metrics:
        sql, params = compile_request(
            model, MetricRequest(metric=m.name, start=date(2024, 1, 1), end=date(2024, 1, 31), grain="day")
        )
        sqlglot.parse_one(sql.replace("%(", "@").replace(")s", ""), read="tsql")
        assert params == {"start_key": 20240101, "end_key": 20240131}


def test_filters_are_bound_not_inlined(model):
    req = MetricRequest(
        metric="revenue_per_mile",
        start=date(2024, 1, 1),
        end=date(2024, 1, 7),
        group_by=["pickup_zone"],
        filters={"pickup_borough": "Manhattan'; DROP TABLE x--"},
    )
    sql, params = compile_request(model, req)
    assert "DROP" not in sql
    assert params["f0"] == "Manhattan'; DROP TABLE x--"
    assert sql.count("JOIN dw.dim_zone pz") == 1  # group_by and filter share one join


def test_unknown_names_rejected(model):
    with pytest.raises(KeyError):
        compile_request(model, MetricRequest(metric="nope", start=date(2024, 1, 1), end=date(2024, 1, 2)))
    with pytest.raises(KeyError):
        compile_request(
            model,
            MetricRequest(metric="avg_fare", start=date(2024, 1, 1), end=date(2024, 1, 2), group_by=["nope"]),
        )


def test_docs_list_every_metric(model):
    text = render()
    assert all(f"`{m.name}`" in text for m in model.metrics)


def test_order_by_value_gives_top_n(model):
    req = MetricRequest(
        metric="completed_trips",
        start=date(2024, 1, 1),
        end=date(2024, 1, 31),
        grain="day",
        limit=1,
        order="value_desc",
    )
    sql, _ = compile_request(model, req)
    assert sql.startswith("SELECT TOP (1) ") and sql.rstrip().endswith("ORDER BY value DESC")
    sqlglot.parse_one(sql.replace("%(", "@").replace(")s", ""), read="tsql")
