"""Dimensions: dim_date (idempotent MERGE) and dim_zone (SCD Type 2 from the TLC zone CSV)."""

import csv
from datetime import UTC, datetime
from pathlib import Path

from fleet.pipelines.bulk import insert_rows

DATE_START, DATE_END = "2023-12-01", "2025-12-31"

DIM_DATE_SQL = """
WITH d AS (
    SELECT CAST(%(start)s AS DATE) AS dt
    UNION ALL SELECT DATEADD(day, 1, dt) FROM d WHERE dt < %(end)s
)
MERGE dw.dim_date AS t
USING (
    SELECT dt, DATEDIFF(day, '1900-01-01', dt) %% 7 AS dow0 FROM d  -- 1900-01-01 was a Monday
) AS s ON t.date_key = YEAR(s.dt) * 10000 + MONTH(s.dt) * 100 + DAY(s.dt)
WHEN NOT MATCHED THEN INSERT (date_key, [date], [year], [quarter], [month], month_name, [day],
                              day_of_week, day_name, is_weekend, week_start)
VALUES (YEAR(s.dt) * 10000 + MONTH(s.dt) * 100 + DAY(s.dt), s.dt, YEAR(s.dt), DATEPART(quarter, s.dt),
        MONTH(s.dt), DATENAME(month, s.dt), DAY(s.dt), s.dow0 + 1, DATENAME(weekday, s.dt),
        CASE WHEN s.dow0 >= 5 THEN 1 ELSE 0 END, DATEADD(day, -s.dow0, s.dt))
OPTION (MAXRECURSION 0);
"""

# SCD2 in one statement: MERGE closes changed rows and inserts brand-new zones; its OUTPUT feeds an
# INSERT of the new version for each closed row. A zone's first version is valid from 1900 so facts
# from any date find it; later versions start at the change time.
ZONE_SCD2_SQL = """
INSERT INTO dw.dim_zone (zone_id, borough, zone_name, service_zone, row_hash, valid_from, valid_to,
                         is_current)
SELECT m.zone_id, m.borough, m.zone_name, m.service_zone, m.row_hash, %(now)s, NULL, 1
FROM (
    MERGE dw.dim_zone AS t
    USING (
        SELECT zone_id,
               ISNULL(borough, 'Unknown') AS borough,
               ISNULL(zone_name, 'Unknown') AS zone_name,
               ISNULL(service_zone, 'Unknown') AS service_zone,
               HASHBYTES('SHA2_256', CONCAT(ISNULL(borough, 'Unknown'), '|', ISNULL(zone_name, 'Unknown'),
                                            '|', ISNULL(service_zone, 'Unknown'))) AS row_hash
        FROM staging.taxi_zones
    ) AS s ON t.zone_id = s.zone_id AND t.is_current = 1
    WHEN MATCHED AND t.row_hash <> s.row_hash THEN
        UPDATE SET valid_to = %(now)s, is_current = 0
    WHEN NOT MATCHED BY TARGET THEN
        INSERT (zone_id, borough, zone_name, service_zone, row_hash, valid_from, valid_to, is_current)
        VALUES (s.zone_id, s.borough, s.zone_name, s.service_zone, s.row_hash, '1900-01-01', NULL, 1)
    OUTPUT $action AS action, s.zone_id, s.borough, s.zone_name, s.service_zone, s.row_hash
) AS m
WHERE m.action = 'UPDATE';
"""


def build_dim_date(conn, start: str = DATE_START, end: str = DATE_END) -> int:
    cur = conn.cursor()
    cur.execute(DIM_DATE_SQL, {"start": start, "end": end})
    inserted = cur.rowcount
    conn.commit()
    return max(inserted, 0)


def read_zones_csv(path: Path) -> list[tuple]:
    with path.open(newline="", encoding="utf-8") as fh:
        return [
            (int(r["LocationID"]), r["Borough"] or None, r["Zone"] or None, r["service_zone"] or None)
            for r in csv.DictReader(fh)
        ]


def load_zones_staging(conn, path: Path) -> int:
    rows = read_zones_csv(path)
    cur = conn.cursor()
    cur.execute("DELETE FROM staging.taxi_zones")
    insert_rows(cur, "staging.taxi_zones", ["zone_id", "borough", "zone_name", "service_zone"], rows)
    conn.commit()
    return len(rows)


def merge_zones_scd2(conn, now: datetime | None = None) -> dict:
    """Apply staging.taxi_zones to dw.dim_zone. Returns counts of new and changed zones."""
    now = (now or datetime.now(UTC)).replace(tzinfo=None, microsecond=0)
    cur = conn.cursor()
    try:
        cur.execute("SELECT COUNT(*) FROM dw.dim_zone WHERE zone_id > 0")
        before = cur.fetchone()[0]
        cur.execute(ZONE_SCD2_SQL, {"now": now})
        changed = max(cur.rowcount, 0)
        cur.execute("SELECT COUNT(*) FROM dw.dim_zone WHERE zone_id > 0")
        after = cur.fetchone()[0]
        conn.commit()
    except BaseException:
        conn.rollback()
        raise
    # after - before = new zones + new versions; changed = new versions
    return {"new_zones": after - before - changed, "changed_zones": changed}


DEMO_RENAMES = {161: "Midtown Center (renamed)", 237: "Upper East Side South (renamed)"}


def apply_zone_changes(conn, renames: dict[int, str] | None = None) -> dict:
    """Demo of SCD2: rename zones in staging, then merge. Rerunning with the same names changes nothing."""
    cur = conn.cursor()
    for zone_id, name in (renames or DEMO_RENAMES).items():
        cur.execute("UPDATE staging.taxi_zones SET zone_name = %s WHERE zone_id = %s", (name, zone_id))
    conn.commit()
    return merge_zones_scd2(conn)
