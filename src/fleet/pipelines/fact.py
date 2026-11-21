"""Staging -> dw.fact_trip for TLC months (T-SQL MERGE, idempotent)."""

from datetime import date

from fleet.pipelines.extract import month_file

# TLC files contain stray dates (other months, even other years). Only rows whose pickup falls in the
# file's month are loaded; the rest are counted and dropped. Reconciliation applies the same filter.
COUNTS_SQL = """
SELECT COUNT(*),
       SUM(CASE WHEN pickup_at >= %(start)s AND pickup_at < %(end)s THEN 1 ELSE 0 END)
FROM staging.yellow_trips WHERE source_file = %(file)s
"""

MERGE_SQL = """
MERGE dw.fact_trip AS t
USING (
    SELECT CAST(%(yyyymm)s AS BIGINT) * 100000000 + s.source_row AS source_trip_id,
           CASE WHEN v.vendor_id IS NULL THEN -1 ELSE s.vendor_id END AS vendor_id,
           CASE WHEN p.payment_type_id IS NULL THEN -1 ELSE s.payment_type_id END AS payment_type_id,
           YEAR(s.pickup_at) * 10000 + MONTH(s.pickup_at) * 100 + DAY(s.pickup_at) AS pickup_date_key,
           s.pickup_at, s.dropoff_at,
           ISNULL(pz.zone_sk, -1) AS pu_zone_sk,
           ISNULL(dz.zone_sk, -1) AS do_zone_sk,
           s.passenger_count, s.trip_distance_mi,
           CASE WHEN s.dropoff_at >= s.pickup_at
                THEN CAST(DATEDIFF(SECOND, s.pickup_at, s.dropoff_at) / 60.0 AS DECIMAL(9,2)) END
               AS duration_min,
           s.fare_amount, s.tip_amount, s.tolls_amount, s.total_amount, s.batch_id
    FROM staging.yellow_trips s
    LEFT JOIN dw.dim_vendor v ON v.vendor_id = s.vendor_id
    LEFT JOIN dw.dim_payment_type p ON p.payment_type_id = s.payment_type_id
    LEFT JOIN dw.dim_zone pz ON pz.zone_id = s.pu_zone_id AND s.pickup_at >= pz.valid_from
         AND (pz.valid_to IS NULL OR s.pickup_at < pz.valid_to)
    LEFT JOIN dw.dim_zone dz ON dz.zone_id = s.do_zone_id AND s.pickup_at >= dz.valid_from
         AND (dz.valid_to IS NULL OR s.pickup_at < dz.valid_to)
    WHERE s.source_file = %(file)s AND s.pickup_at >= %(start)s AND s.pickup_at < %(end)s
) AS s ON t.source_system = 'tlc' AND t.source_trip_id = s.source_trip_id
WHEN MATCHED THEN UPDATE SET
    vendor_id = s.vendor_id, payment_type_id = s.payment_type_id, pickup_date_key = s.pickup_date_key,
    pickup_at = s.pickup_at, dropoff_at = s.dropoff_at, pu_zone_sk = s.pu_zone_sk, do_zone_sk = s.do_zone_sk,
    passenger_count = s.passenger_count, trip_distance_mi = s.trip_distance_mi, duration_min = s.duration_min,
    fare_amount = s.fare_amount, tip_amount = s.tip_amount, tolls_amount = s.tolls_amount,
    total_amount = s.total_amount, is_deleted = 0, batch_id = s.batch_id, updated_at = SYSUTCDATETIME()
WHEN NOT MATCHED THEN INSERT (source_system, source_trip_id, trip_status, vendor_id, payment_type_id,
    pickup_date_key, pickup_at, dropoff_at, pu_zone_sk, do_zone_sk, passenger_count, trip_distance_mi,
    duration_min, fare_amount, tip_amount, tolls_amount, total_amount, is_deleted, batch_id)
VALUES ('tlc', s.source_trip_id, 'completed', s.vendor_id, s.payment_type_id, s.pickup_date_key, s.pickup_at,
    s.dropoff_at, s.pu_zone_sk, s.do_zone_sk, s.passenger_count, s.trip_distance_mi, s.duration_min,
    s.fare_amount, s.tip_amount, s.tolls_amount, s.total_amount, 0, s.batch_id);
"""


def month_bounds(month: str) -> tuple[date, date]:
    year, mm = (int(x) for x in month.split("-"))
    start = date(year, mm, 1)
    return start, date(year + (mm == 12), mm % 12 + 1, 1)


def load_fact_month(conn, month: str) -> dict:
    """Merge one staged month into dw.fact_trip. Returns rows merged and rows dropped by the month filter."""
    start, end = month_bounds(month)
    params = {
        "yyyymm": int(month.replace("-", "")),
        "file": month_file(month),
        "start": start,
        "end": end,
    }
    cur = conn.cursor()
    try:
        cur.execute(COUNTS_SQL, params)
        staged, in_month = cur.fetchone()
        staged, in_month = staged or 0, in_month or 0
        if staged == 0:
            raise ValueError(f"no staging rows for {params['file']}: run load_staging first")
        cur.execute(MERGE_SQL, params)
        merged = cur.rowcount
        conn.commit()
    except BaseException:
        conn.rollback()
        raise
    return {"rows_staged": staged, "rows_merged": merged, "rows_dropped_month": staged - in_month}
