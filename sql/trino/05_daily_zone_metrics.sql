-- Written by the Spark job (spark/), one year=/month= folder per run. Column types match its output.
CREATE TABLE IF NOT EXISTS lake.curated.daily_zone_metrics (
    pickup_date DATE,
    pu_zone_id INTEGER,
    trips BIGINT,
    revenue DOUBLE,
    miles DOUBLE,
    avg_duration_min DOUBLE,
    revenue_per_mile DOUBLE,
    trips_rolling_7d BIGINT,
    revenue_rank INTEGER,
    year INTEGER,
    month INTEGER
)
WITH (
    format = 'PARQUET',
    external_location = 's3://lake/curated/daily_zone_metrics/',
    partitioned_by = ARRAY['year', 'month']
);
