# Fleet Data Platform - PRD

2026-11-20. Status: approved for build.

## Why

Built to the skill list of a Data Engineering Intern posting (fleet and robotaxi analytics team):
Airflow, SQL Server (T-SQL), Trino, Python/FastAPI, CDC-style incremental loads, pipeline
monitoring, metric documentation and an LLM analytics agent that turns business questions into SQL.
It also fills a resume gap: nothing on the resume today is data engineering.

## What it is

A local data platform for a ride-hail fleet, built on real NYC taxi trips (a public stand-in for
robotaxi trips). Raw trips land in a data lake, Airflow loads them into a SQL Server star schema
(batch backfill plus CDC from a live operational database), Trino queries across lake and warehouse,
a FastAPI service serves fleet metrics, and an LLM agent answers plain-English metric questions with
checked, read-only SQL.

## Users

- Fleet ops analyst: asks "what was revenue per mile in Midtown last week?" and gets a number, the
  SQL and the metric definition.
- Data engineer on call: sees which job failed, why, and whether data is fresh.
- Recruiter or interviewer: sees every posting keyword backed by working code and measured numbers.

## Data

- NYC TLC Yellow Taxi trip records, 2024 Jan-Dec (monthly Parquet, about 40M rows) plus the taxi
  zone lookup CSV. Source: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
- Dev and CI use one month (2024-01, about 3M rows) or a 10k-row fixture committed in `tests/fixtures/`.
- Live data: a simulator writes trip lifecycle events (requested, picked up, completed, fare
  adjusted, cancelled) into an operational SQL Server database at a set rate.

## Architecture

```
TLC Parquet ──> MinIO lake (raw/) ──Trino (hive)──┐
                    │                              ├── Trino federated queries (reconciliation)
                    └─Airflow ELT──> SQL Server DW ┘
Simulator ──> SQL Server OLTP (CDC on) ──Airflow CDC job (LSN watermark, MERGE)──> DW
DW ──> FastAPI (async, pooled, Redis cache) ──> /metrics, /pipeline/health, /ask (LLM agent)
```

All services run with `docker compose up`: SQL Server 2022, MinIO, Trino, Airflow (Postgres metadata
DB), Redis, the API and the simulator.

## Components

1. **Warehouse (SQL Server, T-SQL)**
   - `staging` schema, `dw` schema with `dim_date`, `dim_zone` (SCD Type 2), `dim_vendor`,
     `dim_payment_type`, `fact_trip`, and reporting views (`vw_daily_zone_metrics`, `vw_fleet_kpis`).
   - Loads use `MERGE` with surrogate keys, idempotent on rerun. Indexes and a clustered
     columnstore on `fact_trip`; query plans for the top 3 reporting queries saved in `docs/`.
   - Window functions and CTEs in the views (rolling 7-day, rank of zones).
2. **Lake and Trino**
   - Raw Parquet in MinIO under `raw/yellow/year=/month=`, registered as a Trino Hive table.
   - Trino catalogs: `lake` (Hive on MinIO) and `dw` (SQL Server connector).
   - A federated reconciliation query compares lake vs warehouse row counts and fare totals per month.
3. **Pipelines (Airflow)**
   - `tlc_backfill`: download month -> lake -> staging -> dims -> fact. Dynamic task mapping per
     month, retries, idempotent.
   - `trips_cdc`: every 5 minutes, read SQL Server CDC changes since the last LSN watermark, MERGE
     into `fact_trip`, store the new watermark. Handles updates and deletes.
   - `zone_scd2`: applies zone lookup changes as SCD Type 2 rows.
   - `data_quality`: row counts, null rates, freshness, duplicate keys, lake-vs-DW reconciliation.
     Failures fail the task.
   - Every task writes start, end, rows and status to `ops.pipeline_runs`; `on_failure_callback`
     records the error.
4. **API (FastAPI)**
   - Async endpoints, pooled database connectors for SQL Server (`aioodbc`) and Trino (client in a
     thread pool), Redis TTL cache with hit/miss counters.
   - `GET /metrics` (list), `GET /metrics/{name}?start&end&zone&grain`, `GET /pipeline/health`
     (last run, freshness, failed jobs), `POST /ask` (agent), `GET /health`.
   - Pydantic models, OpenAPI docs, query timeouts, parameterized SQL only.
5. **Semantic layer and LLM analytics agent**
   - `semantic/metrics.yaml`: each metric's name, description, SQL expression, grain, filters,
     owner. The API, the agent and the docs all read this one file.
   - Agent (Claude API, tool use): tools `list_metrics`, `describe_table`, `run_sql`. Output is a
     structured config (metric, filters, grain), the SQL, the result and a one-line answer.
   - Guardrails: `sqlglot` parses every query; only one SELECT is allowed, on allowed schemas, with a
     row limit and timeout, run as a read-only database user. `sqlglot` also transpiles between
     T-SQL and Trino dialects.
   - Eval: `eval/questions.yaml`, 60 business questions with gold SQL. Execution accuracy (same
     result set) for 2 setups: schema-only prompt (baseline) vs semantic-layer agent. Bootstrap 95%
     CIs, cost and latency per question. **Alessio writes or reviews every gold answer**; each row
     carries `reviewed: true|false` and only reviewed rows count toward reported numbers.
6. **Docs**
   - `docs/metrics.md` generated from `metrics.yaml` (never hand-edited).
   - `docs/architecture.md` (data flow diagram), `docs/runbook.md` (what to do when each DAG fails).

## Measured numbers (all written by scripts into `results/`)

- `results/load_bench.json`: rows loaded, full reload vs incremental CDC run time for the same change set.
- `results/api_latency.json`: p50/p95 for `/metrics/{name}`, cold vs cached, with cache hit rate.
- `results/agent_eval.json`: execution accuracy baseline vs agent on reviewed questions, with CIs and
  cost per 100 questions.
- `results/dq_report.json`: checks run, failures caught (including a seeded bad batch).

## Non-goals

- Cloud deployment, Kubernetes, Spark, Kafka, dbt, Vertica (Trino and SQL Server cover the posting).
- A front-end dashboard. FastAPI's OpenAPI page and a short screen recording are the demo.
- User accounts and auth beyond an API key header.

## Done means

1. `make check` passes: ruff, pytest (unit + fixture-based integration), no Docker needed.
2. `make e2e` passes: `docker compose up`, backfill 2024-01, simulator runs 5 minutes, CDC job picks
   up the changes, data quality is green, `/metrics/revenue_per_mile` and `/ask` return correct answers.
3. The 4 `results/` files exist and are produced by `make bench`.
4. README shows architecture, how to run it and the measured numbers with their baselines.

## Risks

- SQL Server has no native ARM image; it runs under Rosetta in Docker Desktop. Check this first.
- Docker memory: SQL Server + Trino + Airflow need about 10 GB. Set Docker Desktop to 12 GB.
- The agent eval needs an Anthropic API key and Alessio's time to review gold SQL.
- Gold labels written by Claude repeat an old gap; reported numbers use reviewed rows only.
