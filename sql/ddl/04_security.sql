-- Least-privilege logins. Passwords come from sqlcmd variables (-v ETL_PASSWORD=... READER_PASSWORD=...).
USE master;
GO
IF SUSER_ID('fleet_etl') IS NULL CREATE LOGIN fleet_etl WITH PASSWORD = '$(ETL_PASSWORD)', CHECK_POLICY = OFF;
GO
IF SUSER_ID('fleet_reader') IS NULL CREATE LOGIN fleet_reader WITH PASSWORD = '$(READER_PASSWORD)', CHECK_POLICY = OFF;
GO
USE fleet_dw;
GO
IF USER_ID('fleet_etl') IS NULL CREATE USER fleet_etl FOR LOGIN fleet_etl;
GO
IF USER_ID('fleet_reader') IS NULL CREATE USER fleet_reader FOR LOGIN fleet_reader;
GO
ALTER ROLE db_datareader ADD MEMBER fleet_etl;
ALTER ROLE db_datawriter ADD MEMBER fleet_etl;
GRANT EXECUTE, ALTER ON SCHEMA::staging TO fleet_etl;  -- TRUNCATE needs ALTER
GO
-- The API and the LLM agent: read dw only, nothing else.
GRANT SELECT ON SCHEMA::dw TO fleet_reader;
GRANT SELECT ON ops.pipeline_runs TO fleet_reader;
GRANT SELECT ON ops.dq_results TO fleet_reader;
DENY SELECT ON SCHEMA::staging TO fleet_reader;
GO
USE fleet_ops;
GO
IF USER_ID('fleet_etl') IS NULL CREATE USER fleet_etl FOR LOGIN fleet_etl;
GO
ALTER ROLE db_datareader ADD MEMBER fleet_etl;
ALTER ROLE db_datawriter ADD MEMBER fleet_etl;  -- the simulator writes as fleet_etl
GRANT SELECT ON SCHEMA::cdc TO fleet_etl;
GO
