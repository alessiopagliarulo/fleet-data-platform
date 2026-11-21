-- Reporting views. Completed, non-deleted trips only unless the column says otherwise.
USE fleet_dw;
GO
CREATE OR ALTER VIEW dw.vw_daily_zone_metrics AS
WITH daily AS (
    SELECT f.pickup_date_key, z.zone_id, z.borough, z.zone_name,
           COUNT(*)                       AS trips,
           SUM(f.total_amount)            AS revenue,
           SUM(f.trip_distance_mi)        AS miles,
           AVG(CAST(f.fare_amount AS FLOAT)) AS avg_fare
    FROM dw.fact_trip f
    JOIN dw.dim_zone z ON z.zone_sk = f.pu_zone_sk
    WHERE f.is_deleted = 0 AND f.trip_status = 'completed'
    GROUP BY f.pickup_date_key, z.zone_id, z.borough, z.zone_name
)
SELECT d.[date], daily.*,
       daily.revenue / NULLIF(daily.miles, 0) AS revenue_per_mile,
       SUM(daily.trips) OVER (PARTITION BY daily.zone_id ORDER BY daily.pickup_date_key
                              ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) AS trips_rolling_7d,
       RANK() OVER (PARTITION BY daily.pickup_date_key ORDER BY daily.revenue DESC) AS revenue_rank
FROM daily
JOIN dw.dim_date d ON d.date_key = daily.pickup_date_key;
GO
CREATE OR ALTER VIEW dw.vw_fleet_kpis AS
SELECT d.[date],
       COUNT(*)                                                         AS trips_all,
       SUM(CASE WHEN f.trip_status = 'completed' THEN 1 ELSE 0 END)     AS trips_completed,
       SUM(CASE WHEN f.trip_status = 'cancelled' THEN 1 ELSE 0 END) * 1.0
           / NULLIF(COUNT(*), 0)                                        AS cancellation_rate,
       SUM(CASE WHEN f.trip_status = 'completed' THEN f.total_amount END) AS revenue,
       AVG(CASE WHEN f.trip_status = 'completed' THEN CAST(f.duration_min AS FLOAT) END) AS avg_duration_min
FROM dw.fact_trip f
JOIN dw.dim_date d ON d.date_key = f.pickup_date_key
WHERE f.is_deleted = 0
GROUP BY d.[date];
GO
