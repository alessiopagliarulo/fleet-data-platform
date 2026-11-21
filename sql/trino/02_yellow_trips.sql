-- External table over the original TLC Parquet files (read by column name, so only these are read).
CREATE TABLE IF NOT EXISTS lake.raw.yellow_trips (
    vendorid BIGINT,
    tpep_pickup_datetime TIMESTAMP(3),
    tpep_dropoff_datetime TIMESTAMP(3),
    passenger_count BIGINT,
    trip_distance DOUBLE,
    ratecodeid BIGINT,
    store_and_fwd_flag VARCHAR,
    pulocationid BIGINT,
    dolocationid BIGINT,
    payment_type BIGINT,
    fare_amount DOUBLE,
    extra DOUBLE,
    mta_tax DOUBLE,
    tip_amount DOUBLE,
    tolls_amount DOUBLE,
    improvement_surcharge DOUBLE,
    total_amount DOUBLE,
    congestion_surcharge DOUBLE,
    airport_fee DOUBLE,
    year INTEGER,
    month INTEGER
)
WITH (
    format = 'PARQUET',
    external_location = 's3://lake/raw/yellow/',
    partitioned_by = ARRAY['year', 'month']
);
