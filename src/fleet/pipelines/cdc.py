"""CDC from fleet_ops.dbo.trips into dw.fact_trip, plus the full-reload baseline.

Atomicity: the fact MERGE and the watermark update both live in fleet_dw, so they share one
transaction. If the DW write fails, both roll back and the watermark does not move.
"""

import logging
from dataclasses import dataclass

from fleet.pipelines.bulk import insert_rows

log = logging.getLogger(__name__)

PIPELINE = "trips_cdc"
OP_DELETE = 1  # __$operation: 1 delete, 2 insert, 4 update ('all with merge' reports inserts as 4 too)

CHANGE_COLUMNS = [
    "trip_id", "status", "vendor_id", "payment_type_id", "event_at", "pickup_at", "dropoff_at",
    "pu_zone_id", "do_zone_id", "passenger_count", "trip_distance_mi", "duration_min",
    "fare_amount", "tip_amount", "tolls_amount", "total_amount", "is_deleted",
]  # fmt: skip

CREATE_CHANGES_SQL = """
CREATE TABLE #changes (
    trip_id BIGINT NOT NULL, status VARCHAR(16) NOT NULL, vendor_id INT NULL, payment_type_id INT NULL,
    event_at DATETIME2(0) NOT NULL, pickup_at DATETIME2(0) NULL, dropoff_at DATETIME2(0) NULL,
    pu_zone_id INT NULL, do_zone_id INT NULL, passenger_count INT NULL, trip_distance_mi DECIMAL(9,2) NULL,
    duration_min DECIMAL(9,2) NULL, fare_amount DECIMAL(10,2) NULL, tip_amount DECIMAL(10,2) NULL,
    tolls_amount DECIMAL(10,2) NULL, total_amount DECIMAL(10,2) NULL, is_deleted BIT NOT NULL
)
"""

MERGE_OPS_SQL = """
MERGE dw.fact_trip AS t
USING (
    SELECT c.*, CASE WHEN v.vendor_id IS NULL THEN -1 ELSE c.vendor_id END AS vendor_sk,
           CASE WHEN p.payment_type_id IS NULL THEN -1 ELSE c.payment_type_id END AS payment_sk,
           ISNULL(pz.zone_sk, -1) AS pu_zone_sk, ISNULL(dz.zone_sk, -1) AS do_zone_sk
    FROM #changes c
    LEFT JOIN dw.dim_vendor v ON v.vendor_id = c.vendor_id
    LEFT JOIN dw.dim_payment_type p ON p.payment_type_id = c.payment_type_id
    LEFT JOIN dw.dim_zone pz ON pz.zone_id = c.pu_zone_id AND c.event_at >= pz.valid_from
         AND (pz.valid_to IS NULL OR c.event_at < pz.valid_to)
    LEFT JOIN dw.dim_zone dz ON dz.zone_id = c.do_zone_id AND c.event_at >= dz.valid_from
         AND (dz.valid_to IS NULL OR c.event_at < dz.valid_to)
) AS s ON t.source_system = 'ops' AND t.source_trip_id = s.trip_id
WHEN MATCHED THEN UPDATE SET
    trip_status = s.status, vendor_id = s.vendor_sk, payment_type_id = s.payment_sk,
    pickup_date_key = YEAR(s.event_at) * 10000 + MONTH(s.event_at) * 100 + DAY(s.event_at),
    pickup_at = s.pickup_at, dropoff_at = s.dropoff_at, pu_zone_sk = s.pu_zone_sk, do_zone_sk = s.do_zone_sk,
    passenger_count = s.passenger_count, trip_distance_mi = s.trip_distance_mi, duration_min = s.duration_min,
    fare_amount = s.fare_amount, tip_amount = s.tip_amount, tolls_amount = s.tolls_amount,
    total_amount = s.total_amount, is_deleted = s.is_deleted, batch_id = %(batch)s,
    updated_at = SYSUTCDATETIME()
WHEN NOT MATCHED AND s.is_deleted = 0 THEN INSERT (source_system, source_trip_id, trip_status, vendor_id,
    payment_type_id, pickup_date_key, pickup_at, dropoff_at, pu_zone_sk, do_zone_sk, passenger_count,
    trip_distance_mi, duration_min, fare_amount, tip_amount, tolls_amount, total_amount, is_deleted, batch_id)
VALUES ('ops', s.trip_id, s.status, s.vendor_sk, s.payment_sk,
    YEAR(s.event_at) * 10000 + MONTH(s.event_at) * 100 + DAY(s.event_at), s.pickup_at, s.dropoff_at,
    s.pu_zone_sk, s.do_zone_sk, s.passenger_count, s.trip_distance_mi, s.duration_min, s.fare_amount,
    s.tip_amount, s.tolls_amount, s.total_amount, 0, %(batch)s);
"""

MARK_DELETED_SQL = """
UPDATE f SET is_deleted = 1, updated_at = SYSUTCDATETIME()
FROM dw.fact_trip f
WHERE f.source_system = 'ops' AND f.is_deleted = 0
  AND NOT EXISTS (SELECT 1 FROM #changes c WHERE c.trip_id = f.source_trip_id)
"""

WATERMARK_SQL = """
MERGE ops.watermarks AS t
USING (SELECT %(pipeline)s AS pipeline) AS s ON t.pipeline = s.pipeline
WHEN MATCHED THEN UPDATE SET last_lsn = %(lsn)s, last_value = %(hex)s, updated_at = SYSUTCDATETIME()
WHEN NOT MATCHED THEN INSERT (pipeline, last_lsn, last_value) VALUES (s.pipeline, %(lsn)s, %(hex)s);
"""

OPS_TRIPS_SQL = (
    "SELECT trip_id, status, vendor_id, payment_type_id, requested_at, pickup_at, dropoff_at, pu_zone_id, "
    "do_zone_id, passenger_count, trip_distance_mi, fare_amount, tip_amount, tolls_amount, total_amount"
)


@dataclass
class CdcResult:
    status: str  # 'ok', 'no_changes' or 'resync'
    rows_read: int = 0
    rows_written: int = 0
    deletes: int = 0
    to_lsn: bytes | None = None


def map_change(row: dict, operation: int) -> tuple:
    """One ops.trips row (dict keyed by column) plus its CDC operation -> a #changes tuple.

    event_at is the pickup time, or the request time for a trip never picked up (pickup_date_key,
    zone version).
    """
    pickup, dropoff = row["pickup_at"], row["dropoff_at"]
    duration = None
    if pickup and dropoff and dropoff >= pickup:
        duration = round((dropoff - pickup).total_seconds() / 60, 2)
    payment = row["payment_type_id"]
    return (
        row["trip_id"], row["status"], row["vendor_id"], payment, pickup or row["requested_at"], pickup,
        dropoff, row["pu_zone_id"], row["do_zone_id"], row["passenger_count"], row["trip_distance_mi"],
        duration, row["fare_amount"], row["tip_amount"], row["tolls_amount"], row["total_amount"],
        1 if operation == OP_DELETE else 0,
    )  # fmt: skip


def _dicts(cur) -> list[dict]:
    names = [d[0] for d in cur.description]
    return [dict(zip(names, r, strict=True)) for r in cur.fetchall()]


def _stage_changes(dw_cur, changes: list[tuple]) -> None:
    dw_cur.execute("IF OBJECT_ID('tempdb..#changes') IS NOT NULL DROP TABLE #changes")
    dw_cur.execute(CREATE_CHANGES_SQL)
    insert_rows(dw_cur, "#changes", CHANGE_COLUMNS, changes)


def _write_watermark(dw_cur, lsn: bytes) -> None:
    dw_cur.execute(WATERMARK_SQL, {"pipeline": PIPELINE, "lsn": lsn, "hex": "0x" + lsn.hex()})


def read_watermark(dw_conn) -> bytes | None:
    cur = dw_conn.cursor()
    cur.execute("SELECT last_lsn FROM ops.watermarks WHERE pipeline = %s", (PIPELINE,))
    row = cur.fetchone()
    return bytes(row[0]) if row and row[0] is not None else None


def full_reload_ops(
    ops_conn, dw_conn, batch_id: str, lsn: bytes | None = None, commit: bool = True
) -> CdcResult:
    """Baseline and recovery: copy every ops.trips row into the fact, soft-delete the ones that vanished.

    If lsn is given, the watermark moves to it in the same transaction. commit=False rolls the whole
    reload back at the end (the benchmark times it without keeping its result).
    """
    ocur, dcur = ops_conn.cursor(), dw_conn.cursor()
    try:
        ocur.execute(OPS_TRIPS_SQL + " FROM dbo.trips")
        rows = [map_change(r, 2) for r in _dicts(ocur)]
        _stage_changes(dcur, rows)
        dcur.execute(MERGE_OPS_SQL, {"batch": batch_id})
        dcur.execute(MARK_DELETED_SQL)
        if lsn:
            _write_watermark(dcur, lsn)
        if commit:
            dw_conn.commit()
        else:
            dw_conn.rollback()
    except BaseException:
        dw_conn.rollback()
        raise
    return CdcResult("resync", len(rows), len(rows), to_lsn=lsn)


def run_cdc(ops_conn, dw_conn, batch_id: str) -> CdcResult:
    ocur = ops_conn.cursor()
    ocur.execute("SELECT sys.fn_cdc_get_min_lsn('dbo_trips'), sys.fn_cdc_get_max_lsn()")
    min_lsn, max_lsn = (None if v is None else bytes(v) for v in ocur.fetchone())
    if max_lsn is None or min_lsn is None or max_lsn <= b"\x00" * 10:
        return CdcResult("no_changes")  # CDC has captured nothing yet

    last = read_watermark(dw_conn)
    if last is None:
        from_lsn = min_lsn
    else:
        ocur.execute("SELECT sys.fn_cdc_increment_lsn(%s)", (last,))
        from_lsn = bytes(ocur.fetchone()[0])
        if from_lsn < min_lsn:
            # CDC cleanup removed changes we never read: replay from the table itself.
            log.warning(
                "watermark %s is older than the CDC window (min %s): full resync", last.hex(), min_lsn.hex()
            )
            return full_reload_ops(ops_conn, dw_conn, batch_id, lsn=max_lsn)
    if from_lsn > max_lsn:
        return CdcResult("no_changes", to_lsn=max_lsn)

    ocur.execute(
        "SELECT * FROM cdc.fn_cdc_get_net_changes_dbo_trips(%s, %s, 'all with merge')", (from_lsn, max_lsn)
    )
    raw = _dicts(ocur)
    changes = [map_change(r, r["__$operation"]) for r in raw]
    deletes = sum(c[-1] for c in changes)

    dcur = dw_conn.cursor()
    try:
        if changes:
            _stage_changes(dcur, changes)
            dcur.execute(MERGE_OPS_SQL, {"batch": batch_id})
        _write_watermark(dcur, max_lsn)  # same transaction as the MERGE
        dw_conn.commit()
    except BaseException:
        dw_conn.rollback()
        raise
    return CdcResult("ok" if changes else "no_changes", len(raw), len(changes), deletes, max_lsn)
