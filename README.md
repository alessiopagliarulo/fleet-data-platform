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
| LLM SQL agent (Claude Sonnet 5.5), 29 held-out hand-written questions (primary test) | semantic layer 97% (28/29, 95% CI 83-99%): **no significant difference** from the baseline (+6.9 points, CI -8.8 to +23.4, McNemar p = 0.63) | schema-only prompt: 90% (26/29) |

Agent eval (`results/agent_eval.json`, from `make eval`). Two question sets, reported separately, on
Claude Sonnet 5.5 and Claude Haiku 5.5, in three setups: schema-only baseline, `baseline_defs` (the
baseline plus the metric definitions from `semantic/metrics.yaml` pasted into the prompt) and semantic
(adds the `query_metric` tool). A question passes when the rows of the agent's last query match the gold
rows (extra columns allowed; strict scoring with exact columns is in the JSON). Accuracy CIs are Wilson;
paired differences use a Newcombe CI and an exact McNemar test, and count as a win only if both agree
under both scorings. One run per question, 8 concurrent workers.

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
- On the generated set the semantic layer beats the schema-only baseline by 41 points (CI 33 to 49,
  p < 0.001). All of that gap is three metrics whose definitions the question wording leaves implicit
  (trip duration 1-180 min, revenue per mile on trips with distance > 0, tip rate on card trips only):
  the baseline gets 0 of 61 of those and almost all of the rest.
- Pasting the same definitions into the prompt (`baseline_defs`) closes the gap: semantic vs
  baseline_defs is +3.3 points on Sonnet (CI 0.4 to 7.6, p = 0.06, not significant). So the value is in
  the governed definitions, not the query tool.
- With the definitions in the prompt, Haiku 5.5 matches Sonnet 5.5 (96% vs 95% on 150, 29/29 each on
  free-form) at about 1/16 of the cost.
- The free-form set is too small to separate any two setups (largest gap: 3 questions).

Known bias: generated questions map one-to-one onto `query_metric` requests, which favors the semantic
setup. Under strict scoring the semantic setup loses points by adding a `period` column to one-number
answers (it passes `grain` when none was asked for).
