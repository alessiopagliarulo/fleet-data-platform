# Architecture

```mermaid
flowchart LR
    TLC[TLC Parquet and zone CSV] -->|tlc_backfill| LAKE[(MinIO lake bucket<br/>raw/yellow, raw/zones)]
    LAKE -->|Hive connector| TRINO{{Trino 8080<br/>catalogs: lake, dw}}
    LAKE -->|tlc_backfill: staging, dims, fact| DW[(SQL Server fleet_dw<br/>star schema)]
    SIM[simulator] -->|trip events| OLTP[(SQL Server fleet_ops<br/>CDC on)]
    OLTP -->|trips_cdc every 5 min<br/>LSN watermark, MERGE| DW
    LAKE -->|spark_daily_zone_metrics<br/>Scala job, REST submit| SPARK[Spark master and worker<br/>6066, UI 8082]
    SPARK -->|curated/daily_zone_metrics| LAKE
    ZONES[zone_scd2] --> DW
    DW <-->|SQL Server connector| TRINO
    DQ[data_quality] -.checks.-> DW
    DQ -.reconciles via.-> TRINO
    AF[Airflow 3 on 8081<br/>Postgres metadata] -.runs.-> ZONES
    AF -.runs.-> DQ
    DW --> API[FastAPI 8000]
    REDIS[(Redis cache)] <--> API
    SEM[semantic/metrics.yaml] --> API
    SEM --> AGENT[LLM agent]
    API -->|POST /ask| AGENT
    AGENT -->|read-only SELECT| DW
    API --> USER([analyst, on-call engineer])
```

## Components

**SQL Server (sqlserver, 1433).** One instance, two databases. `fleet_ops` is the operational store the
simulator writes to, with CDC enabled (SQL Agent runs the capture jobs). `fleet_dw` is the warehouse:
`staging`, `dw` (dims, `fact_trip` with a clustered columnstore, reporting views) and `ops` (pipeline run
log and data quality results). The `db-init` one-shot applies `sql/ddl/*.sql` in order and is idempotent.
It runs under Rosetta on Apple Silicon because there is no ARM image.

**MinIO lake (minio, 9000 and console 9001).** Holds the original TLC files untouched under
`raw/yellow/year=YYYY/month=MM/` plus `raw/zones/taxi_zone_lookup.csv`. A one-shot creates the `lake`
bucket. The Trino file metastore also lives in this bucket.

**Trino (trino, 8080).** Two catalogs. `lake` is the Hive connector over MinIO with the file metastore
and native S3 access; `lake.raw.yellow_trips` is an external table partitioned by year and month, and
partitions are registered with `sync_partition_metadata` after each backfill. `dw` is the SQL Server
connector, logging in as the read-only `fleet_reader`. Together they allow federated lake-versus-warehouse
reconciliation.

**Spark (spark-master 6066 and UI 8082, spark-worker).** A standalone cluster of about 2 GB (official
`apache/spark:3.5.3` image plus the hadoop-aws jars). The Scala job `fleet.DailyZoneMetrics` (`spark/`, built by
`docker/spark/Dockerfile`, jar baked into the image) reads one raw month straight from the lake over s3a, filters to
the month, computes daily per-zone metrics with window functions (rolling 7 row trips, daily revenue rank) and
overwrites that month's `year=/month=` partition under `curated/daily_zone_metrics/`. The Airflow task
`spark_daily_zone_metrics` submits it through the master's REST API (`src/fleet/pipelines/spark_submit.py`).
`data_quality` reconciles the curated totals against `dw.fact_trip`. `make bench` compares it with the same
aggregation as one Trino query (`results/spark_bench.json`).

**Airflow (airflow 8081, scheduler, dag-processor, Postgres).** Airflow 3 with LocalExecutor, Postgres for
metadata only. DAGs: `tlc_backfill` (lake, staging, dims, fact, per month), `trips_cdc` (every 5 minutes,
LSN watermark, MERGE), `zone_scd2` and `data_quality`. The `fleet` package is pip-installed in the image
and `dags/` is mounted, so pipeline code reads the same environment variables as everything else.

**Simulator (simulator).** Writes trip lifecycle events into `fleet_ops` at `SIM_TRIPS_PER_MIN`
(default 60), optionally for `SIM_MINUTES`. It is the source of change data for the CDC pipeline.

**API (api, 8000).** FastAPI serving `/metrics`, `/pipeline/health`, `/health` and `/ask`. It reads the
warehouse as `fleet_reader`, caches results in Redis (redis, 6379) and builds SQL from the semantic layer
with bound parameters only.

**Semantic layer and agent.** `semantic/metrics.yaml` is the single definition of every metric. The API,
the agent and `docs/metrics.md` all read it. The agent maps a question to a metric request or runs
guarded, read-only SQL checked by sqlglot.
