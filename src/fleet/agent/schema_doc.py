"""Compact schema description for the prompt, built from the warehouse DDL files."""

import re
from functools import lru_cache

import sqlglot
from sqlglot import exp

from fleet.agent.guard import ALLOWED_TABLES
from fleet.config import REPO_ROOT

DDL_DIR = REPO_ROOT / "sql" / "ddl"

NOTES = {
    "dw.fact_trip": (
        "Grain: one trip. Business key (source_system, source_trip_id). source_system 'tlc' = NYC taxi "
        "history (2024, always completed); 'ops' = live simulated trips (completed or cancelled). "
        "trip_status values: requested, picked_up, completed, cancelled. is_deleted = 1 marks soft-deleted "
        "rows: filter is_deleted = 0. pu_zone_sk/do_zone_sk join dw.dim_zone.zone_sk; pickup_date_key "
        "joins dw.dim_date.date_key; vendor_id and payment_type_id join their dims."
    ),
    "dw.dim_zone": (
        "SCD type 2. For trip questions join f.pu_zone_sk/f.do_zone_sk = zone_sk (the version valid at trip "
        "time) and do not filter is_current; use is_current = 1 only when asking about zones themselves."
    ),
    "dw.dim_date": "date_key is yyyymmdd; day_of_week 1 = Monday; week_start is the Monday of the week.",
}

_TABLE_RE = re.compile(r"CREATE TABLE (dw\.\w+) \(\n(.*?)\n\);", re.S)
_COLUMN_RE = re.compile(r"^\s*\[?(\w+)\]?\s+([A-Za-z0-9_]+(?:\([^)]*\))?)(.*)$")


def _tables_from_ddl(text: str) -> dict[str, list[str]]:
    out: dict[str, list[str]] = {}
    for name, body in _TABLE_RE.findall(text):
        cols = []
        for line in body.splitlines():
            m = _COLUMN_RE.match(line)
            if not m or m.group(1).upper() == "CONSTRAINT":
                continue
            comment = line.split("--", 1)[1].strip() if "--" in line else ""
            cols.append(f"{m.group(1)} {m.group(2)}" + (f"  -- {comment}" if comment else ""))
        out[name] = cols
    return out


def _views_from_ddl(text: str) -> dict[str, list[str]]:
    out: dict[str, list[str]] = {}
    for stmt in re.split(r"^GO\s*$", text, flags=re.M):
        if "CREATE OR ALTER VIEW" not in stmt:
            continue
        tree = sqlglot.parse_one(stmt[stmt.index("CREATE OR ALTER VIEW") :], read="tsql")
        select = tree.expression
        cte_cols = {c.alias_or_name: c.this.named_selects for c in select.find_all(exp.CTE)}
        cols: list[str] = []
        for item in select.expressions:
            star_of = item.table if isinstance(item, exp.Column) and isinstance(item.this, exp.Star) else None
            cols += cte_cols[star_of] if star_of else [item.alias_or_name]
        out[f"{tree.this.db}.{tree.this.name}"] = cols
    return out


@lru_cache
def table_docs() -> dict[str, str]:
    """One description string per allowed table or view, keyed by schema.name."""
    tables = _tables_from_ddl((DDL_DIR / "02_dw.sql").read_text())
    views = _views_from_ddl((DDL_DIR / "03_views.sql").read_text())
    docs = {}
    for name in sorted(ALLOWED_TABLES):
        if name in tables:
            body = "\n".join(f"  {c}" for c in tables[name])
            kind = "table"
        else:
            body = "  " + ", ".join(views[name])
            kind = "view (completed non-deleted trips unless the column says otherwise)"
        docs[name] = f"{name} [{kind}]\n{body}" + (f"\n  Note: {NOTES[name]}" if name in NOTES else "")
    return docs


def schema_prompt() -> str:
    return "\n\n".join(table_docs().values())
