from fleet.contracts import MetricRequest
from fleet.semantic.model import SemanticModel


def compile_request(model: SemanticModel, req: MetricRequest) -> tuple[str, dict]:
    """Return (T-SQL, params) for pymssql. Values are always bound as %(name)s params, never inlined.

    Output columns: [period] (if grain), each group_by dimension (by name), then `value`.
    """
    metric = model.metric(req.metric)
    if req.grain and req.grain not in model.grains:
        raise ValueError(f"unknown grain: {req.grain}")
    dims = [model.dimension(n) for n in req.group_by]
    filter_dims = [(model.dimension(n), v) for n, v in req.filters.items()]

    select: list[str] = []
    group: list[str] = []
    if req.grain:
        g = model.grains[req.grain]
        select.append(f"{g} AS period")
        group.append(g)
    for d in dims:
        select.append(f"{d.sql} AS {d.name}")
        group.append(d.sql)
    select.append(f"{metric.sql} AS value")

    joins = [model.date_join]
    for d in dims + [fd for fd, _ in filter_dims]:
        if d.join and model.joins[d.join] not in joins:
            joins.append(model.joins[d.join])

    params: dict = {
        "start_key": int(req.start.strftime("%Y%m%d")),
        "end_key": int(req.end.strftime("%Y%m%d")),
    }
    where = [*model.base_filters, *metric.filters, "f.pickup_date_key BETWEEN %(start_key)s AND %(end_key)s"]
    for i, (d, v) in enumerate(filter_dims):
        params[f"f{i}"] = v
        where.append(f"{d.sql} = %(f{i})s")

    sql = f"SELECT TOP ({int(req.limit)}) " + ", ".join(select)
    sql += f"\nFROM {model.base_table} {model.base_alias}\n" + "\n".join(joins)
    sql += "\nWHERE " + "\n  AND ".join(where)
    if group:
        sql += "\nGROUP BY " + ", ".join(group)
    if req.order:
        sql += "\nORDER BY value " + ("DESC" if req.order == "value_desc" else "ASC")
    elif group:
        sql += "\nORDER BY " + ", ".join(group)
    return sql, params
