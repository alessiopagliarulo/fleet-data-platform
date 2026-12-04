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
| LLM SQL agent (Claude Sonnet 5.5), 29 held-out questions with reviewed answers | **97% correct** (28/29, 95% CI 90-100%) with the semantic layer | schema-only prompt: 86% (25/29); the semantic layer costs 1.9x the input tokens |

Agent eval method: 60 questions split once with a fixed seed into 31 dev (used to tune the prompt) and 29
test (run once, never tuned on). A question passes when the rows of the agent's last executed query match
the gold query's rows; extra columns are allowed (with exact columns: 90% vs 86%). Gold answers were
reviewed by hand. `results/agent_eval.json`, from `scripts/eval_agent.py --split test`.
