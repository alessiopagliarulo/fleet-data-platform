"""SQL guard: parse with sqlglot (T-SQL) and allow only one read-only SELECT on allowlisted tables."""

import sqlglot
from sqlglot import exp
from sqlglot.errors import SqlglotError

MAX_ROWS = 1000

ALLOWED_TABLES = frozenset(
    {
        "dw.fact_trip",
        "dw.dim_date",
        "dw.dim_zone",
        "dw.dim_vendor",
        "dw.dim_payment_type",
        "dw.vw_daily_zone_metrics",
        "dw.vw_fleet_kpis",
    }
)
_BANNED_FUNCTIONS = ("openrowset", "openquery", "opendatasource", "openxml")


class GuardError(ValueError):
    """The SQL was rejected. The message is safe to show to the model."""


def check_sql(sql: str) -> str:
    """Return the normalized, row-capped T-SQL, or raise GuardError."""
    try:
        statements = [s for s in sqlglot.parse(sql, read="tsql") if s is not None]
    except SqlglotError as e:
        raise GuardError(f"SQL does not parse: {str(e).splitlines()[0]}") from e
    if len(statements) != 1:
        raise GuardError("exactly one statement is allowed")
    tree = statements[0]
    if not isinstance(tree, exp.Select):
        raise GuardError("only a SELECT statement is allowed (use CTEs instead of UNION at the top level)")
    if tree.find(exp.Into):
        raise GuardError("SELECT INTO is not allowed")
    if tree.args.get("offset") or tree.args.get("fetch"):
        raise GuardError("OFFSET/FETCH is not allowed; use TOP")

    for fn in tree.find_all(exp.Func):
        name = (fn.name if isinstance(fn, exp.Anonymous) else fn.sql_name()).lower()
        if name.startswith(("xp_", "sp_")) or name in _BANNED_FUNCTIONS:
            raise GuardError(f"function {name} is not allowed")

    ctes = {c.alias_or_name.lower() for c in tree.find_all(exp.CTE)}
    for table in tree.find_all(exp.Table):
        if not isinstance(table.this, exp.Identifier):
            raise GuardError("table-valued functions are not allowed")
        if table.args.get("catalog"):
            raise GuardError("three-part names are not allowed; use schema.table")
        if not table.db:
            if table.name.lower() not in ctes:
                raise GuardError(f"table {table.name} must be schema-qualified (e.g. dw.fact_trip)")
            continue
        full = f"{table.db}.{table.name}".lower()
        if full not in ALLOWED_TABLES:
            raise GuardError(f"table {full} is not allowed; allowed: {', '.join(sorted(ALLOWED_TABLES))}")

    limit = tree.args.get("limit")
    options = limit.args.get("limit_options") if limit else None
    is_percent = bool(options and options.args.get("percent"))
    literal = limit.expression if limit else None
    if is_percent or not (isinstance(literal, exp.Literal) and int(literal.this) <= MAX_ROWS):
        tree.set("limit", exp.Limit(expression=exp.Literal.number(MAX_ROWS)))
    return tree.sql("tsql", comments=False)


def transpile(sql: str, from_dialect: str, to_dialect: str) -> str:
    """Translate one statement between dialects, e.g. tsql <-> trino."""
    return sqlglot.transpile(sql, read=from_dialect, write=to_dialect)[0]
