# Runbook

What to do when a DAG fails. Every task writes a row to `ops.pipeline_runs` (status, rows, error text), so start there:

```sql
SELECT TOP 20 dag_id, task_id, status, rows_read, rows_written, started_at, error
FROM ops.pipeline_runs ORDER BY run_id DESC;
```

Data quality results are in `ops.dq_results` (check_name, status, observed, threshold).
Airflow retries each task 2 times (30 s apart) before marking it failed. `data_quality` does not retry.

## tlc_backfill

What it does: for each month in the conf, download the TLC Parquet file (cached in `data/`), upload it unchanged to
`s3://lake/raw/yellow/year=YYYY/month=MM/`, load it into `staging.yellow_trips`, build the dimensions once,
MERGE the month into `dw.fact_trip`, then trigger `data_quality`.

Run or rerun: trigger with conf `{"months": ["2024-01", "2024-02"]}`. Without conf it loads 2024-01.
Rerunning a month is safe: staging rows for that file are deleted and reloaded, and the fact MERGE updates rows
in place (key = source_system + source_trip_id).

Common failures:

- extract: "got N bytes, expected M" or an HTTP error. The TLC CDN had a hiccup. Clear the task and rerun; the
  partial file is a `.part` file and is never used.
- extract: MinIO connection refused. MinIO is down or `MINIO_ENDPOINT` is wrong. Start MinIO, rerun the task.
- load_staging: login or timeout error. SQL Server is still starting or out of memory. Check `docker compose ps`,
  then rerun the task. The load runs in one transaction, so a failure leaves the old staging rows in place.
- build_fact: "no staging rows for ...: run load_staging first". Rerun that month's `load_staging` first.
- build_fact reports `rows_dropped_month` in the task result: TLC files contain a few rows dated outside the file's
  month. They are dropped on purpose, and reconciliation applies the same filter.
- data_quality fails right after the backfill: see data_quality below.

### spark_daily_zone_metrics (a tlc_backfill task)

What it does: submits the Scala job (`spark/`) to the Spark master's REST port and polls until it finishes
(30 minute limit). The job reads `s3a://lake/raw/yellow/year=YYYY/month=M/`, keeps pickups inside the month (same filter
as the warehouse load), computes daily per-pickup-zone trips, revenue, miles, revenue per mile, average duration, rolling
7 row trips and a daily revenue rank, and overwrites only that month's partition of
`s3a://lake/curated/daily_zone_metrics/`. Rerunning is safe. `sync_lake` then registers the partition in Trino as
`lake.curated.daily_zone_metrics`. The rolling window starts empty each month (no look-back into the previous one).

Common failures:

- "submit rejected" or connection refused: `spark-master` is down or not healthy. `docker compose up -d spark-master spark-worker`,
  then clear the task.
- Ended FAILED or ERROR: open the master UI (http://localhost:8082), click the driver, read its stderr. Usual causes: the
  raw month is not in the lake (run `extract` first), MinIO keys in `.env` are wrong, or the worker ran out of memory
  (driver and executor are 512m each; the worker has 1 GB).
- Stuck in SUBMITTED or RUNNING until the timeout: the worker is not registered (check the master UI) or another job holds
  its 2 cores. The task kills the driver on timeout; clear it to retry.
- data_quality `reconcile_curated_*` fails: curated totals differ from `dw.fact_trip`. Rerun this task for the month after
  `build_fact` has finished.

## trips_cdc

What it does: every 5 minutes, reads net changes from `fleet_ops.dbo.trips` through SQL Server CDC since the last
LSN in `ops.watermarks` (pipeline `trips_cdc`), MERGEs them into `dw.fact_trip` (`source_system = 'ops'`), and moves the
watermark. The fact MERGE and the watermark update are one transaction in `fleet_dw`: if the write fails, the
watermark does not move and the next run retries the same changes. Deletes set `is_deleted = 1`.

Run or rerun: trigger it manually. It is safe to run any time (upserts are idempotent).

Common failures:

- Task result `no_changes`: normal when the simulator is idle.
- "Login failed" or cannot reach SQL Server: same as above, check the container, then clear the task.
- Nothing ever arrives and `cdc.dbo_trips_CT` is empty: SQL Server Agent is off. The container needs
  `MSSQL_AGENT_ENABLED=true`; CDC capture is an Agent job. Restart the container, then trigger the DAG.
- Watermark older than the CDC retention window (default 3 days; for example after a long outage): the job
  detects it, logs a warning and does a full resync of all `dbo.trips` rows (status `resync`), then moves the
  watermark to the current head. No action needed.
- To force a full resync by hand: `DELETE FROM ops.watermarks WHERE pipeline = 'trips_cdc'` replays everything
  CDC still holds. For a true rebuild, run `cdc.full_reload_ops` from a Python shell.
- Two runs overlapping: not possible, the DAG has `max_active_runs = 1`.

## zone_scd2

What it does: reloads the zone lookup CSV into `staging.taxi_zones` and applies it to `dw.dim_zone` as SCD Type 2.
A changed borough, zone name or service zone closes the current row (`valid_to` = now, `is_current = 0`) and inserts
a new current row. Facts keep pointing at the version that was valid at pickup time.

Run or rerun: trigger manually. With conf `{"demo_rename": true}` it first renames two zones in staging (161 and 237) so
you can watch a new version appear. The next normal run reloads the CSV and renames them back, which is a
second change. Rerunning with no source change inserts nothing.

Common failures:

- "Cannot insert duplicate key ... ux_dim_zone_current": two versions marked current for one zone. Do not edit
  `dim_zone` by hand. Fix: `UPDATE dw.dim_zone SET is_current = 0, valid_to = SYSUTCDATETIME()` for the extra row,
  then rerun.
- Download error for the CSV: rerun the task.

## data_quality

What it does: for each loaded month, checks row count above zero, null rates of key columns (pickup_at,
dropoff_at, total_amount, trip_distance_mi under 1%), duplicate keys, negative fare rate under 1%, on both
`staging.yellow_trips` and `dw.fact_trip`; reconciles lake vs warehouse through Trino (row count and
`sum(total_amount)` within 0.1%), and the Spark curated table (`lake.curated.daily_zone_metrics` trips and revenue) against
`dw.fact_trip` the same way; and, when `freshness_minutes` is set, that the newest `ops` fact row is that
fresh. Each result goes to `ops.dq_results`. Any failed check fails the task, with the list in the error text.

Run or rerun: trigger manually with optional conf `{"months": ["2024-01"], "freshness_minutes": 30}`. It runs
automatically after `tlc_backfill` with freshness switched off.

Common failures:

- reconcile_count or reconcile_amount fails: lake and warehouse disagree for that month. Check that `build_fact` ran
  for the month after the last `load_staging`; rerun both. If they still differ, compare per day through Trino.
- reconcile step errors with a Trino message: Trino is down or the `lake.raw.yellow_trips` table has no partitions
  registered for the month. Run the partition sync (`CALL lake.system.sync_partition_metadata('raw', 'yellow_trips', 'ADD')`).
- freshness_minutes[ops] fails: `trips_cdc` is not running or failing, or the simulator is stopped. Fix `trips_cdc`
  first, then rerun.
- null_rate or negative_fare_rate fails on staging: the source file changed or is damaged. Re-download
  (delete the file in `data/`) and rerun `tlc_backfill` for the month.
- duplicate_keys fails: staging has repeated `source_row` values for one file. Rerun `load_staging` for the month
  (it deletes the file's rows first).

## Simulator

`python -m fleet.simulator` writes trip lifecycles into `fleet_ops.dbo.trips`. Env: `SIM_TRIPS_PER_MIN` (default 60),
`SIM_MINUTES` (stop after N minutes). It stops cleanly on SIGTERM. It samples fares and distances from
`tests/fixtures/yellow_sample.parquet`, so that file must be present where it runs.
