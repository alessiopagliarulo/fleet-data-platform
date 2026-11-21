-- Warehouse: staging (raw landing), dw (star schema), ops (pipeline metadata).
USE fleet_dw;
GO
IF SCHEMA_ID('staging') IS NULL EXEC('CREATE SCHEMA staging');
GO
IF SCHEMA_ID('dw') IS NULL EXEC('CREATE SCHEMA dw');
GO
IF SCHEMA_ID('ops') IS NULL EXEC('CREATE SCHEMA ops');
GO

---------------------------------------------------------------- staging
-- One row per TLC Parquet row. source_row is the 0-based row index inside source_file.
IF OBJECT_ID('staging.yellow_trips') IS NULL
CREATE TABLE staging.yellow_trips (
    batch_id              VARCHAR(64)   NOT NULL,
    source_file           VARCHAR(128)  NOT NULL,   -- e.g. yellow_tripdata_2024-01.parquet
    source_row            BIGINT        NOT NULL,
    vendor_id             INT           NULL,
    pickup_at             DATETIME2(0)  NULL,
    dropoff_at            DATETIME2(0)  NULL,
    passenger_count       INT           NULL,
    trip_distance_mi      DECIMAL(9,2)  NULL,
    ratecode_id           INT           NULL,
    store_and_fwd_flag    CHAR(1)       NULL,
    pu_zone_id            INT           NULL,
    do_zone_id            INT           NULL,
    payment_type_id       INT           NULL,
    fare_amount           DECIMAL(10,2) NULL,
    extra                 DECIMAL(10,2) NULL,
    mta_tax               DECIMAL(10,2) NULL,
    tip_amount            DECIMAL(10,2) NULL,
    tolls_amount          DECIMAL(10,2) NULL,
    improvement_surcharge DECIMAL(10,2) NULL,
    total_amount          DECIMAL(10,2) NULL,
    congestion_surcharge  DECIMAL(10,2) NULL,
    airport_fee           DECIMAL(10,2) NULL,
    loaded_at             DATETIME2(3)  NOT NULL CONSTRAINT df_stg_loaded DEFAULT SYSUTCDATETIME()
);
GO
IF OBJECT_ID('staging.taxi_zones') IS NULL
CREATE TABLE staging.taxi_zones (
    zone_id      INT          NOT NULL,
    borough      VARCHAR(64)  NULL,
    zone_name    VARCHAR(128) NULL,
    service_zone VARCHAR(64)  NULL
);
GO

---------------------------------------------------------------- dimensions
IF OBJECT_ID('dw.dim_date') IS NULL
CREATE TABLE dw.dim_date (
    date_key     INT         NOT NULL CONSTRAINT pk_dim_date PRIMARY KEY,  -- yyyymmdd
    [date]       DATE        NOT NULL,
    [year]       SMALLINT    NOT NULL,
    [quarter]    TINYINT     NOT NULL,
    [month]      TINYINT     NOT NULL,
    month_name   VARCHAR(12) NOT NULL,
    [day]        TINYINT     NOT NULL,
    day_of_week  TINYINT     NOT NULL,  -- 1 = Monday ... 7 = Sunday
    day_name     VARCHAR(12) NOT NULL,
    is_weekend   BIT         NOT NULL,
    week_start   DATE        NOT NULL   -- Monday of that week
);
GO
-- SCD Type 2. Exactly one is_current = 1 row per zone_id. Unknown zone uses zone_sk = -1.
IF OBJECT_ID('dw.dim_zone') IS NULL
CREATE TABLE dw.dim_zone (
    zone_sk      INT IDENTITY(1,1) NOT NULL CONSTRAINT pk_dim_zone PRIMARY KEY,
    zone_id      INT          NOT NULL,
    borough      VARCHAR(64)  NOT NULL,
    zone_name    VARCHAR(128) NOT NULL,
    service_zone VARCHAR(64)  NOT NULL,
    row_hash     BINARY(32)   NOT NULL,  -- SHA2_256 of borough|zone_name|service_zone
    valid_from   DATETIME2(0) NOT NULL,
    valid_to     DATETIME2(0) NULL,      -- NULL while current
    is_current   BIT          NOT NULL
);
GO
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'ux_dim_zone_current')
    CREATE UNIQUE INDEX ux_dim_zone_current ON dw.dim_zone (zone_id) WHERE is_current = 1;
GO
IF NOT EXISTS (SELECT 1 FROM dw.dim_zone WHERE zone_sk = -1)
BEGIN
    SET IDENTITY_INSERT dw.dim_zone ON;
    INSERT dw.dim_zone (zone_sk, zone_id, borough, zone_name, service_zone, row_hash, valid_from, valid_to, is_current)
    VALUES (-1, -1, 'Unknown', 'Unknown', 'Unknown', HASHBYTES('SHA2_256', 'Unknown|Unknown|Unknown'),
            '1900-01-01', NULL, 1);
    SET IDENTITY_INSERT dw.dim_zone OFF;
END
GO
IF OBJECT_ID('dw.dim_vendor') IS NULL
CREATE TABLE dw.dim_vendor (
    vendor_id   INT          NOT NULL CONSTRAINT pk_dim_vendor PRIMARY KEY,
    vendor_name VARCHAR(64)  NOT NULL
);
GO
MERGE dw.dim_vendor AS t
USING (VALUES (1, 'Creative Mobile Technologies'), (2, 'Curb Mobility'), (6, 'Myle Technologies'),
              (7, 'Helix'), (-1, 'Unknown')) AS s (vendor_id, vendor_name)
ON t.vendor_id = s.vendor_id
WHEN MATCHED AND t.vendor_name <> s.vendor_name THEN UPDATE SET vendor_name = s.vendor_name
WHEN NOT MATCHED THEN INSERT (vendor_id, vendor_name) VALUES (s.vendor_id, s.vendor_name);
GO
IF OBJECT_ID('dw.dim_payment_type') IS NULL
CREATE TABLE dw.dim_payment_type (
    payment_type_id INT         NOT NULL CONSTRAINT pk_dim_payment_type PRIMARY KEY,
    payment_name    VARCHAR(32) NOT NULL
);
GO
MERGE dw.dim_payment_type AS t
USING (VALUES (0, 'Flex Fare'), (1, 'Credit card'), (2, 'Cash'), (3, 'No charge'), (4, 'Dispute'),
              (5, 'Unknown'), (6, 'Voided trip'), (-1, 'Unknown')) AS s (payment_type_id, payment_name)
ON t.payment_type_id = s.payment_type_id
WHEN MATCHED AND t.payment_name <> s.payment_name THEN UPDATE SET payment_name = s.payment_name
WHEN NOT MATCHED THEN INSERT (payment_type_id, payment_name) VALUES (s.payment_type_id, s.payment_name);
GO

---------------------------------------------------------------- fact
-- Grain: one trip. Business key (source_system, source_trip_id):
--   'tlc': source_trip_id = yyyymm * 100000000 + source_row  (deterministic, so reloads MERGE cleanly)
--   'ops': source_trip_id = fleet_ops.dbo.trips.trip_id
-- TLC rows are always trip_status = 'completed'. Deletes from CDC set is_deleted = 1 (soft delete).
IF OBJECT_ID('dw.fact_trip') IS NULL
CREATE TABLE dw.fact_trip (
    trip_key         BIGINT IDENTITY(1,1) NOT NULL,
    source_system    CHAR(3)       NOT NULL CONSTRAINT ck_fact_src CHECK (source_system IN ('tlc','ops')),
    source_trip_id   BIGINT        NOT NULL,
    trip_status      VARCHAR(16)   NOT NULL,
    vendor_id        INT           NOT NULL,   -- dim_vendor, -1 if unknown
    payment_type_id  INT           NOT NULL,   -- dim_payment_type, -1 if unknown
    pickup_date_key  INT           NOT NULL,   -- dim_date; requested date for trips never picked up
    pickup_at        DATETIME2(0)  NULL,
    dropoff_at       DATETIME2(0)  NULL,
    pu_zone_sk       INT           NOT NULL,   -- dim_zone version current at pickup, -1 if unknown
    do_zone_sk       INT           NOT NULL,
    passenger_count  INT           NULL,
    trip_distance_mi DECIMAL(9,2)  NULL,
    duration_min     DECIMAL(9,2)  NULL,
    fare_amount      DECIMAL(10,2) NULL,
    tip_amount       DECIMAL(10,2) NULL,
    tolls_amount     DECIMAL(10,2) NULL,
    total_amount     DECIMAL(10,2) NULL,
    is_deleted       BIT           NOT NULL CONSTRAINT df_fact_deleted DEFAULT 0,
    batch_id         VARCHAR(64)   NOT NULL,
    loaded_at        DATETIME2(3)  NOT NULL CONSTRAINT df_fact_loaded DEFAULT SYSUTCDATETIME(),
    updated_at       DATETIME2(3)  NOT NULL CONSTRAINT df_fact_updated DEFAULT SYSUTCDATETIME(),
    CONSTRAINT pk_fact_trip PRIMARY KEY NONCLUSTERED (trip_key)
);
GO
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'cci_fact_trip')
    CREATE CLUSTERED COLUMNSTORE INDEX cci_fact_trip ON dw.fact_trip;
GO
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'ux_fact_trip_bk')
    CREATE UNIQUE NONCLUSTERED INDEX ux_fact_trip_bk ON dw.fact_trip (source_system, source_trip_id);
GO

---------------------------------------------------------------- ops metadata
IF OBJECT_ID('ops.pipeline_runs') IS NULL
CREATE TABLE ops.pipeline_runs (
    run_id         BIGINT IDENTITY(1,1) NOT NULL CONSTRAINT pk_pipeline_runs PRIMARY KEY,
    dag_id         VARCHAR(128)  NOT NULL,
    task_id        VARCHAR(128)  NOT NULL,
    airflow_run_id VARCHAR(256)  NULL,
    started_at     DATETIME2(3)  NOT NULL,
    ended_at       DATETIME2(3)  NULL,
    status         VARCHAR(16)   NOT NULL CONSTRAINT ck_runs_status CHECK (status IN ('running','success','failed')),
    rows_read      BIGINT        NULL,
    rows_written   BIGINT        NULL,
    error          NVARCHAR(MAX) NULL
);
GO
-- One row per incremental pipeline. CDC stores the last processed LSN in last_lsn.
IF OBJECT_ID('ops.watermarks') IS NULL
CREATE TABLE ops.watermarks (
    pipeline   VARCHAR(128)  NOT NULL CONSTRAINT pk_watermarks PRIMARY KEY,
    last_lsn   BINARY(10)    NULL,
    last_value NVARCHAR(128) NULL,
    updated_at DATETIME2(3)  NOT NULL CONSTRAINT df_wm_updated DEFAULT SYSUTCDATETIME()
);
GO
IF OBJECT_ID('ops.dq_results') IS NULL
CREATE TABLE ops.dq_results (
    result_id  BIGINT IDENTITY(1,1) NOT NULL CONSTRAINT pk_dq_results PRIMARY KEY,
    run_at     DATETIME2(3)  NOT NULL CONSTRAINT df_dq_run DEFAULT SYSUTCDATETIME(),
    check_name VARCHAR(128)  NOT NULL,
    table_name VARCHAR(128)  NOT NULL,
    status     VARCHAR(8)    NOT NULL CONSTRAINT ck_dq_status CHECK (status IN ('pass','fail')),
    observed   FLOAT         NULL,
    threshold  FLOAT         NULL,
    details    NVARCHAR(MAX) NULL
);
GO
