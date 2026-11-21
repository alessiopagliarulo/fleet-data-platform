# Agent eval

60 business questions with gold SQL, used by `scripts/eval_agent.py` (`make bench` runs it).

## How scoring works

For each question the script runs the gold SQL and the agent, then compares result sets.

- Execution accuracy: the agent's result has the same rows as the gold result.
- Column names are ignored. Rows are compared as a set, unless the gold SQL has an ORDER BY, then order matters.
- Numbers match within a relative tolerance of 1e-4. Text is compared after trimming spaces.
- `refuse` rows have no gold SQL. They pass if the agent declines (empty SQL, no error).
- Two setups run: `baseline` (schema-only prompt, tools describe_table and run_sql) and `semantic`
  (adds the semantic layer tools list_metrics and query_metric).
- Reported numbers: accuracy with a bootstrap 95% CI (10000 resamples, fixed seed), the paired
  difference semantic minus baseline with its CI, mean latency, total tokens and cost per 100 questions.
- Headline numbers use only rows with `reviewed: true`. All rows (including drafts) are reported
  separately and labelled draft.

Run it: `uv run python scripts/eval_agent.py --mode both` (needs ANTHROPIC_API_KEY and the stack up with
data loaded). Useful flags: `--reviewed-only`, `--tag full_year`, `--limit 10`.

## How to review a row

Every row starts as `reviewed: false`. The gold SQL was written by Claude, so a wrong gold answer
would hide a wrong agent answer. For each row:

1. Read the question. Is there exactly one sensible answer? If not, reword the question.
2. Read `gold_sql`. Check it against the schema in `sql/ddl/02_dw.sql` and the metric definitions in
   `semantic/metrics.yaml` (completed trips only, `is_deleted = 0`, and so on).
3. Run it against the warehouse (for example in Azure Data Studio, or `uv run python -c` with
   `fleet.agent.tools.execute`). Look at the numbers: do they make sense?
4. Fix the SQL or question if needed, then set `reviewed: true`.

Questions tagged `full_year` need the full 2024 load. Questions tagged `ops` read the live simulated
trips, so their gold values change as the simulator runs: review the SQL, not the number.
`refuse` rows should stay as they are unless you want a different unanswerable question.
