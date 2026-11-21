-- Run as sa. Idempotent. Lane A's init job runs sql/ddl/*.sql in order with sqlcmd (GO-separated batches).
IF DB_ID('fleet_ops') IS NULL CREATE DATABASE fleet_ops;
GO
IF DB_ID('fleet_dw') IS NULL CREATE DATABASE fleet_dw;
GO
-- Columnstore and CDC need a recent compatibility level.
ALTER DATABASE fleet_dw SET RECOVERY SIMPLE;
GO
