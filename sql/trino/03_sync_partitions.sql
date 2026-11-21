-- Run after every backfill: registers year=/month= folders that appeared in the lake.
CALL lake.system.sync_partition_metadata('raw', 'yellow_trips', 'ADD');
