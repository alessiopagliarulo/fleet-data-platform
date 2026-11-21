-- Operational (OLTP) database: the live trip system the simulator writes to. CDC is the change feed.
-- CDC needs SQL Server Agent running (container env MSSQL_AGENT_ENABLED=true).
USE fleet_ops;
GO
IF OBJECT_ID('dbo.trips') IS NULL
CREATE TABLE dbo.trips (
    trip_id          BIGINT IDENTITY(1,1) NOT NULL CONSTRAINT pk_trips PRIMARY KEY,
    vendor_id        INT           NOT NULL,
    status           VARCHAR(16)   NOT NULL
        CONSTRAINT ck_trips_status CHECK (status IN ('requested','picked_up','completed','cancelled')),
    requested_at     DATETIME2(0)  NOT NULL,
    pickup_at        DATETIME2(0)  NULL,
    dropoff_at       DATETIME2(0)  NULL,
    pu_zone_id       INT           NOT NULL,
    do_zone_id       INT           NULL,
    passenger_count  INT           NULL,
    trip_distance_mi DECIMAL(9,2)  NULL,
    fare_amount      DECIMAL(10,2) NULL,
    tip_amount       DECIMAL(10,2) NULL,
    tolls_amount     DECIMAL(10,2) NULL,
    total_amount     DECIMAL(10,2) NULL,
    payment_type_id  INT           NULL,
    updated_at       DATETIME2(3)  NOT NULL CONSTRAINT df_trips_updated DEFAULT SYSUTCDATETIME()
);
GO
IF NOT EXISTS (SELECT 1 FROM sys.databases WHERE name = 'fleet_ops' AND is_cdc_enabled = 1)
    EXEC sys.sp_cdc_enable_db;
GO
IF NOT EXISTS (SELECT 1 FROM cdc.change_tables WHERE capture_instance = 'dbo_trips')
    EXEC sys.sp_cdc_enable_table
        @source_schema = N'dbo', @source_name = N'trips',
        @role_name = NULL, @capture_instance = N'dbo_trips', @supports_net_changes = 1;
GO
