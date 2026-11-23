-- Registers year=/month= folders the Spark job wrote.
CALL lake.system.sync_partition_metadata('curated', 'daily_zone_metrics', 'ADD');
