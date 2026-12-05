# Fleet Data Platform

Airflow ELT and CDC into a SQL Server star schema, Trino federated queries over a MinIO lake,
a FastAPI metrics API and an LLM agent that answers fleet metric questions with checked, read-only SQL.
Built on NYC TLC 2024 Yellow Taxi trips as a stand-in for ride-hail fleet data.

![Architecture: TLC Parquet and a live trip simulator feed Airflow 3 pipelines (backfill, CDC, SCD2, Spark, data quality) into a SQL Server star schema, served by a semantic layer, FastAPI with Redis and an LLM SQL agent, next to the demo UI and headline results](docs/architecture.png)

```
TLC Parquet -> MinIO lake (raw/) --Trino (hive)--+
                   |                             +-- Trino federated reconciliation
                   +--Airflow ELT--> SQL Server DW
Simulator -> SQL Server OLTP (CDC on) --Airflow CDC (LSN watermark, MERGE)--> DW
DW -> FastAPI (async, pooled, Redis cache) -> /metrics, /pipeline/health, /ask (LLM agent)
```

Details: [docs/architecture.md](docs/architecture.md), [docs/runbook.md](docs/runbook.md),
[docs/query-plans.md](docs/query-plans.md), metric definitions in [docs/metrics.md](docs/metrics.md)
(generated from `semantic/metrics.yaml`).

![Demo: the /demo page takes a question, then shows the agent's answer, a chart, the result table and the SQL it ran](docs/demo.gif)

The answer in this GIF is replayed from a recorded eval run (Claude Sonnet 5.5, question q31), not a live call;
the rows come from running the recorded SQL again, read-only, against the warehouse. Re-record with
`uv run --with playwright --with pillow python scripts/capture_demo.py` (stack up).

## Run it

Needs Docker Desktop with 12 GB memory (on Apple Silicon, turn on Rosetta for x86/amd64 emulation:
SQL Server has no ARM image).

- `make check`: lint and unit tests, no Docker
- `make e2e`: starts the stack, backfills 2024-01, runs the simulator 5 minutes, CDC, data quality,
  the API checks and the Docker tests
- `make spark-test`: the Scala unit tests, run in Docker (no JVM or sbt on the host)
- `make bench`: writes the numbers below into `results/` (stack must be up). The Spark row needs all of 2024 loaded:
  trigger `tlc_backfill` with conf `{"months": ["2024-02", ..., "2024-12"]}` (one month per run is gentlest)

## Measured numbers

From `results/*.json`, written by `make bench` on one laptop (Apple Silicon, SQL Server under Rosetta).

| What | Result | Baseline |
|---|---|---|
| Incremental CDC load, 20,000 changes | 11.6 s, **9.2x faster** | full reload of all 176,378 ops rows: 106.5 s |
| Backfill 2024-01 | 2,964,624 rows staged at 52,938 rows/s, 2,964,606 merged in 200 s | - |
| API `/metrics/{name}` p50, 40 distinct requests | 0.9 ms cached, **76x faster** | uncached: 68.6 ms (p95 100.4 ms) |
| Data quality on a seeded bad batch | 3 of 3 defect types caught (duplicates, null pickups, negative fares) | no checks: the batch loads unnoticed |
| Data quality on 2024-01 | 16 of 16 checks pass | - |
| Spark (Scala) daily zone metrics, all of 2024 (12 months, one job) | 41,169,300 trips into 84,926 zone-day rows in 20.1 s end to end, totals equal the raw lake and the warehouse | the same aggregation as one Trino query over the raw lake: 1.45 s; over the warehouse: 20.9 s (on one laptop, Trino is faster at this size) |
| LLM SQL agent (Claude Sonnet 5.5), 29 held-out hand-written questions (primary test, same model in both setups) | semantic layer 97% (28/29, 95% CI 83-99%): **no significant difference** from the baseline (+6.9 points, CI -8.8 to +23.4, exact McNemar p = 0.63); 29 questions cannot detect any gain over this baseline (`results/agent_power.json`) | schema-only prompt, same model: 90% (26/29) |

Agent eval (`results/agent_eval.json`, from `make eval` at commit d8deaf0, one run per question; not
re-run since). Two question sets, reported separately, on Claude Sonnet 5.5 and Claude Haiku 5.5, in
three setups: schema-only baseline, `baseline_defs` (the baseline plus the metric definitions from
`semantic/metrics.yaml` pasted into the prompt) and semantic (adds the `query_metric` tool). Every
comparison below is between setups on the same model and the same questions, except the last bullet,
which compares the two models within one setup. A question passes when the
rows of the agent's last query match the gold rows (extra columns allowed; strict scoring with exact
columns is in the JSON). Accuracy CIs are Wilson; paired differences use a Newcombe CI and an exact
McNemar test, and count as a win only if both agree under both scorings. 8 concurrent workers.

| Set | Setup | Sonnet 5.5 | Haiku 5.5 |
|---|---|---|---|
| Free-form, 29 test questions, gold reviewed by hand | baseline | 90% (26/29) | 86% (25/29) |
| | baseline_defs | 100% (29/29) | 100% (29/29) |
| | semantic | 97% (28/29) | 97% (28/29) |
| Generated, 150 questions, gold from the semantic compiler (wording audit: 0 of 20 done) | baseline | 58% (87/150) | 56% (84/150) |
| | baseline_defs | 95% (143/150) | 96% (144/150) |
| | semantic | 99% (148/150) | 95% (142/150) |
| Cost per 100 questions (generated set) | baseline_defs / semantic | $2.48 / $3.25 | $0.16 / $0.18 |

What holds up:
- Free-form, Sonnet 5.5: semantic 97% vs schema-only baseline 90%, +6.9 points (CI -8.8 to +23.4,
  McNemar p = 0.63; strict scoring 93% vs 90%, p = 1.0). No significant difference. With the definitions
  in the prompt both models reach 29/29 (Sonnet: +10.3 points over baseline, p = 0.25, also not
  significant).
- The free-form set has no power for this question (`scripts/agent_power.py` writes
  `results/agent_power.json`; exact enumeration of the two-sided exact McNemar test, alpha 0.05, 80%
  power, checked by a seeded simulation). With the baseline at 26/29 the largest possible gain is 3
  questions (10.3 points), and even 3 gains with 0 losses give p = 0.25. The minimum detectable effect at
  n = 29 is 25.9 points (about 7.5 questions) in the best case of no losses; with the observed
  discordance (4 of 29 questions) or the observed 3:1 gain:loss ratio, 80% power is never reached. A
  5-point gain would need 157 questions with no losses, 337 at the 3:1 ratio, and 457 at the observed
  discordance.
- Generated set: the schema-only baseline scores 56-58%; with the definitions (`baseline_defs`) or the
  semantic layer it scores 95-99% (semantic vs baseline on Sonnet +41 points, CI 33 to 49; on Haiku +39,
  CI 31 to 46; p < 0.001 under both scorings). Most of that gap (59 of the 61 questions on Sonnet, 53
  of 58 on Haiku) is three metrics whose definitions the
  question wording leaves implicit (trip duration 1-180 min, revenue per mile on trips with distance > 0,
  tip rate on card trips only): the Sonnet baseline gets 0 of 61 of those and 87 of 89 of the rest.
- The definitions, not the query tool, close that gap: semantic vs `baseline_defs` on Sonnet is +3.3
  points lenient (CI 0.4 to 7.6, p = 0.06, not significant) and -6.7 points strict (CI -12.7 to -1.2,
  p = 0.03, in favour of `baseline_defs`).
- With the definitions in the prompt, Haiku 5.5 and Sonnet 5.5 show no significant difference (96% vs
  95% on 150, +0.7 points, CI -1.8 to +3.5; 29/29 each on free-form) at about 1/16 of the cost.

Known bias: the generated questions come from the semantic layer and map one-to-one onto `query_metric`
requests, which favors the semantic setup; they come from a few templates, so they are not independent
questions; and their wording has not been audited (0 of the 20 sampled questions reviewed). Read the
generated-set gains as "the definitions matter", not as a general accuracy gain. Under strict scoring
the semantic setup loses points by adding a `period` column to one-number answers (it passes `grain`
when none was asked for).
