# Metric definitions

Generated from `semantic/metrics.yaml` by `make docs`. Do not edit.

## Metrics

| Metric | Meaning | Unit | Owner |
|---|---|---|---|
| `completed_trips` | Number of completed trips. | trips | fleet-analytics |
| `total_revenue` | Sum of total_amount (fare, tips, tolls, fees) on completed trips. | usd | fleet-analytics |
| `avg_fare` | Average base fare on completed trips, before tips, tolls and fees. | usd | fleet-analytics |
| `revenue_per_mile` | Total revenue divided by total miles on completed trips with distance above 0. | usd_per_mile | fleet-analytics |
| `avg_trip_distance_mi` | Average trip distance in miles on completed trips. | miles | fleet-analytics |
| `avg_trip_duration_min` | Average minutes from pickup to dropoff on completed trips between 1 and 180 minutes. | minutes | fleet-analytics |
| `tip_rate` | Tips divided by base fare on completed credit-card trips (cash tips are not recorded). | ratio | fleet-analytics |
| `avg_passengers` | Average passengers per completed trip, where passenger count is reported. | passengers | fleet-analytics |
| `cancellation_rate` | Share of requested trips that were cancelled. Live operational trips only (source 'ops'). | ratio | fleet-operations |

## Dimensions

| Dimension | Meaning |
|---|---|
| `pickup_borough` | Borough where the trip started. |
| `pickup_zone` | Taxi zone where the trip started. |
| `dropoff_borough` | Borough where the trip ended. |
| `vendor` | Technology vendor that reported the trip. |
| `payment_type` | How the rider paid. |
| `pickup_hour` | Hour of day (0-23) of pickup. |
| `day_of_week` | Day of week of pickup, 1 = Monday. |

## SQL

### completed_trips

```sql
COUNT(*)
-- WHERE f.is_deleted = 0 AND f.trip_status = 'completed'
```

### total_revenue

```sql
SUM(f.total_amount)
-- WHERE f.is_deleted = 0 AND f.trip_status = 'completed'
```

### avg_fare

```sql
AVG(CAST(f.fare_amount AS FLOAT))
-- WHERE f.is_deleted = 0 AND f.trip_status = 'completed'
```

### revenue_per_mile

```sql
SUM(f.total_amount) / NULLIF(SUM(f.trip_distance_mi), 0)
-- WHERE f.is_deleted = 0 AND f.trip_status = 'completed' AND f.trip_distance_mi > 0
```

### avg_trip_distance_mi

```sql
AVG(CAST(f.trip_distance_mi AS FLOAT))
-- WHERE f.is_deleted = 0 AND f.trip_status = 'completed'
```

### avg_trip_duration_min

```sql
AVG(CAST(f.duration_min AS FLOAT))
-- WHERE f.is_deleted = 0 AND f.trip_status = 'completed' AND f.duration_min BETWEEN 1 AND 180
```

### tip_rate

```sql
SUM(f.tip_amount) / NULLIF(SUM(f.fare_amount), 0)
-- WHERE f.is_deleted = 0 AND f.trip_status = 'completed' AND f.payment_type_id = 1
```

### avg_passengers

```sql
AVG(CAST(f.passenger_count AS FLOAT))
-- WHERE f.is_deleted = 0 AND f.trip_status = 'completed' AND f.passenger_count IS NOT NULL
```

### cancellation_rate

```sql
SUM(CASE WHEN f.trip_status = 'cancelled' THEN 1 ELSE 0 END) * 1.0 / NULLIF(COUNT(*), 0)
-- WHERE f.is_deleted = 0 AND f.source_system = 'ops'
```

