# Agent eval

Two question sets, scored by `scripts/eval_agent.py` (`make eval`, also part of `make bench`):

- free-form: `questions.yaml`, 60 hand-written business questions with gold SQL reviewed by Alessio,
  split once into 31 dev (used to tune the prompt) and 29 test (scored, never tuned on).
- generated: `generated_questions.yaml`, 150 questions built by `scripts/gen_eval_questions.py` from
  `semantic/metrics.yaml` (metric x dates x filters x group-by / top-N / time grain), with varied wording.
  Gold SQL is the semantic compiler's output for the question's `request`, so it is right by construction
  (a unit test checks every row). What can still be wrong is the wording, so Alessio audits a random 20
  in `generated_audit.yaml`. Known bias: these questions map one-to-one onto `query_metric`, so they
  favor the semantic setup. Report the two sets separately and never pool them.

Both sets run on Claude Sonnet 5.5 and Claude Haiku 5.5.

## How scoring works

For each question the script runs the gold SQL and the agent, then compares result sets.

- Execution accuracy: the agent's result has the same rows as the gold result.
- Column names are ignored. Rows are compared as a set, unless the gold SQL has an ORDER BY, then order matters.
- Numbers match within a relative tolerance of 1e-4. Text is compared after trimming spaces.
- `refuse` rows have no gold SQL. They pass if the agent declines (empty SQL, no error).
- Two setups run: `baseline` (schema-only prompt, tools describe_table and run_sql) and `semantic`
  (adds the semantic layer tools list_metrics and query_metric).
- Reported numbers, per set and model: accuracy with a bootstrap 95% CI (10000 resamples, fixed seed),
  the paired difference semantic minus baseline (and Haiku minus Sonnet) with its CI and a `significant`
  flag (CI excludes zero), mean latency, tokens per question and cost per 100 questions.
- Free-form numbers use only rows with `reviewed: true`.

Run it: `make eval` (pauses the simulator and CDC so live answers hold still; needs ANTHROPIC_API_KEY and
all of 2024 loaded). Flags: `--models`, `--modes`, `--sets`, `--limit 3` (smoke run), `--rescore`
(re-judge saved answers without API calls). Regenerate the generated set: `uv run python
scripts/gen_eval_questions.py` (refuses to overwrite a started audit).

## How to audit a generated question

Open `generated_audit.yaml`. For each of the 20 rows, read `question` and `means`. If the question asks
for exactly what `means` says, set `reviewed: true`. If not, leave it false and say why in `note`.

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
