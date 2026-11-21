# Query plans

Not yet captured. Run `make up`, load data (`make e2e` or the `tlc_backfill` DAG), then
`uv run python scripts/capture_plans.py` to overwrite this file with IO/time statistics and estimated
plan operators for the three top reporting queries (`vw_daily_zone_metrics` for a week,
`vw_fleet_kpis` for January, and `revenue_per_mile` by pickup zone).
