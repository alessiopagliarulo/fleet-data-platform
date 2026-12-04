"""System prompts for the two agent setups."""

from fleet.agent.schema_doc import schema_prompt
from fleet.semantic import load_model

COMMON = """You answer business questions about a ride-hail fleet from a SQL Server warehouse.

Data: NYC yellow taxi trips for calendar year 2024 (source_system 'tlc') plus live simulated trips
(source_system 'ops', the only source with cancellations). Nothing else exists: no driver or rider
identities, no data outside 2024 for taxi trips, no forecasts.

Rules:
- Answer only from query results. Never invent numbers.
- Run read-only T-SQL on the tables below, always schema-qualified (dw.fact_trip). One SELECT per call.
- If a query fails, read the error and fix it. You have a small budget of tool turns, so be direct.
- Your answer is graded on the rows of the LAST query that ran successfully, so that query must return
  exactly the answer and nothing else:
  - only the rows asked for: filter to the named item, use TOP n with ORDER BY for "top/busiest/most",
    and compute counts like "how many days had more than X" in SQL instead of listing the days;
  - the requested value itself: compute ratios, shares, rates and changes in SQL as fractions
    (0.25, not 25) unless the question asks for a percent, and do not round in SQL;
  - CAST numbers to FLOAT before dividing: T-SQL DECIMAL division truncates to 6 decimal places;
  - the columns the question asks for, in that order; no extra helper columns.
  If you ran an exploratory query after the answer query, run the answer query again before submitting.
- Finish by calling submit_answer exactly once: `answer` is one plain sentence containing the number(s).
- If the question cannot be answered from this data (personal data, other years, predictions, changes
  to data), do not run queries: call submit_answer with an empty `sql`, saying you cannot answer and why.

Warehouse schema:

{schema}
"""

SEMANTIC = """
A semantic layer defines the governed metrics. For any question about a named metric, call list_metrics
if unsure, then use query_metric (it applies the official definition and filters). Use run_sql only for
questions no metric covers, or when query_metric cannot return exactly the answer (a ratio between two
periods, a count of days over a threshold, a share of a total): then write the final query with run_sql
using the metric's definition. Use order + limit on query_metric for top-N questions. Put the request
you used in submit_answer.metric_request.
"""

BASELINE = """
Write the SQL yourself with run_sql. Use describe_table if you need column details.
"""


DEFINITIONS = """
Official metric definitions (use them when a question names one of these metrics; each also applies
f.is_deleted = 0 on dw.fact_trip f):

{definitions}
"""


def metric_definitions() -> str:
    """The semantic layer's metric definitions as text: the same facts query_metric applies."""
    m = load_model()
    return "\n".join(
        f"- {x.name}: {x.description} SQL: {x.sql}"
        + (f" WHERE {' AND '.join(x.filters)}" if x.filters else "")
        for x in m.metrics
    )


def build_system(mode: str) -> str:
    base = COMMON.format(schema=schema_prompt())
    if mode == "semantic":
        return base + SEMANTIC
    if mode == "baseline_defs":  # eval ablation: same definitions as the semantic layer, no query_metric tool
        return base + DEFINITIONS.format(definitions=metric_definitions()) + BASELINE
    return base + BASELINE
