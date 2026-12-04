"""Agent tools: metadata lookups and read-only query execution on the warehouse."""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal

from fleet.agent.guard import MAX_ROWS, check_sql
from fleet.agent.schema_doc import table_docs
from fleet.config import get_settings
from fleet.contracts import MetricRequest
from fleet.db import mssql_connect
from fleet.semantic import compile_request, load_model

ROWS_TO_MODEL = 50  # the model sees a sample; the full capped result goes back to the caller

Executor = Callable[[str, dict | None], tuple[list[str], list[list]]]


def json_safe(v):
    if isinstance(v, Decimal):
        return float(v)
    if isinstance(v, date | datetime):
        return v.isoformat()
    if isinstance(v, bytes | bytearray):
        return bytes(v).hex()
    return v


def execute(sql: str, params: dict | None = None) -> tuple[list[str], list[list]]:
    """Run one query as the read-only login (30 s timeout) and return at most MAX_ROWS JSON-safe rows."""
    conn = mssql_connect(get_settings().mssql_dw_db, role="reader", timeout=30)
    try:
        cur = conn.cursor()
        cur.execute(sql, params) if params else cur.execute(sql)
        columns = [c[0] for c in cur.description]
        return columns, [[json_safe(v) for v in r] for r in cur.fetchmany(MAX_ROWS)]
    finally:
        conn.close()


def render_sql(sql: str, params: dict) -> str:
    """Inline bound params for display only. Execution always uses bound parameters."""
    for k, v in params.items():
        lit = str(v) if isinstance(v, int) else "N'" + str(v).replace("'", "''") + "'"
        sql = sql.replace(f"%({k})s", lit)
    return sql


METRIC_REQUEST_SCHEMA = {
    "type": "object",
    "properties": {
        "metric": {"type": "string", "description": "metric name from list_metrics"},
        "start": {"type": "string", "description": "first date, YYYY-MM-DD"},
        "end": {"type": "string", "description": "last date inclusive, YYYY-MM-DD"},
        "grain": {"type": "string", "enum": ["day", "week", "month"]},
        "group_by": {"type": "array", "items": {"type": "string"}, "description": "dimension names"},
        "filters": {"type": "object", "description": "dimension name -> exact value"},
        "limit": {"type": "integer", "description": "max rows; with order, gives the top or bottom N"},
        "order": {
            "type": "string",
            "enum": ["value_desc", "value_asc"],
            "description": "sort rows by the metric value, e.g. value_desc + limit 5 for the top 5",
        },
    },
    "required": ["metric", "start", "end"],
}

TOOL_SPECS = {
    "list_metrics": {
        "description": "List the governed metrics, dimensions and grains of the semantic layer.",
        "input_schema": {"type": "object", "properties": {}},
    },
    "describe_table": {
        "description": "Columns and notes for one allowed warehouse table or view, e.g. dw.fact_trip.",
        "input_schema": {
            "type": "object",
            "properties": {"name": {"type": "string"}},
            "required": ["name"],
        },
    },
    "query_metric": {
        "description": "Run a governed metric through the semantic layer. Preferred for any metric question.",
        "input_schema": METRIC_REQUEST_SCHEMA,
    },
    "run_sql": {
        "description": "Run one read-only T-SQL SELECT on the allowed dw tables. Rows are capped at 1000.",
        "input_schema": {
            "type": "object",
            "properties": {"sql": {"type": "string"}},
            "required": ["sql"],
        },
    },
}
MODE_TOOLS = {
    "semantic": ["list_metrics", "describe_table", "query_metric", "run_sql"],
    "baseline": ["describe_table", "run_sql"],
    "baseline_defs": ["describe_table", "run_sql"],  # eval ablation: definitions in the prompt, no tool
}


@dataclass
class Executed:
    sql: str
    columns: list[str]
    rows: list[list]
    request: MetricRequest | None = None


class Toolbox:
    """The tools one agent run may use. `last` holds the most recent successful query."""

    def __init__(self, mode: str, executor: Executor = execute):
        if mode not in MODE_TOOLS:
            raise ValueError(f"unknown mode: {mode}")
        self.names = MODE_TOOLS[mode]
        self.executor = executor
        self.last: Executed | None = None

    def specs(self) -> list[dict]:
        return [{"name": n, **TOOL_SPECS[n]} for n in self.names]

    def call(self, name: str, args: dict) -> dict:
        """Run a tool. Failures come back as {"error": ...} so the model can retry."""
        if name not in self.names:
            return {"error": f"unknown tool {name}; available: {', '.join(self.names)}"}
        try:
            return getattr(self, f"_{name}")(**args)
        except Exception as e:  # noqa: BLE001 - every failure goes back to the model
            return {"error": f"{type(e).__name__}: {e}"}

    def _list_metrics(self) -> dict:
        m = load_model()
        return {
            "metrics": [{"name": x.name, "description": x.description, "unit": x.unit} for x in m.metrics],
            "dimensions": [{"name": d.name, "description": d.description} for d in m.dimensions],
            "grains": list(m.grains),
        }

    def _describe_table(self, name: str) -> dict:
        docs = table_docs()
        key = name.lower().strip("[]")
        if key not in docs:
            return {"error": f"unknown table {name}; allowed: {', '.join(docs)}"}
        return {"description": docs[key]}

    def _query_metric(self, **fields) -> dict:
        req = MetricRequest(**fields)
        sql, params = compile_request(load_model(), req)
        return self._run(render_sql(sql, params), params=params, sql_to_run=sql, request=req)

    def _run_sql(self, sql: str) -> dict:
        safe = check_sql(sql)
        return self._run(safe, params=None, sql_to_run=safe)

    def _run(self, shown_sql, params, sql_to_run, request=None) -> dict:
        columns, rows = self.executor(sql_to_run, params)
        self.last = Executed(shown_sql, columns, rows, request)
        return {
            "sql": shown_sql,
            "columns": columns,
            "rows": rows[:ROWS_TO_MODEL],
            "row_count": len(rows),
            "truncated": len(rows) > ROWS_TO_MODEL,
        }
