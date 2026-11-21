"""Load a TLC Parquet file into staging.yellow_trips (idempotent per source file)."""

import logging
import math
import time
from collections.abc import Callable, Iterator
from datetime import datetime
from pathlib import Path

import pyarrow.parquet as pq

log = logging.getLogger(__name__)

READ_BATCH_ROWS = 50000

# TLC column (lower-cased) -> (staging column, kind). kind: "int", "ts", "str" or ("dec", precision, scale)
COLUMN_MAP: dict[str, tuple[str, object]] = {
    "vendorid": ("vendor_id", "int"),
    "tpep_pickup_datetime": ("pickup_at", "ts"),
    "tpep_dropoff_datetime": ("dropoff_at", "ts"),
    "passenger_count": ("passenger_count", "int"),
    "trip_distance": ("trip_distance_mi", ("dec", 9, 2)),
    "ratecodeid": ("ratecode_id", "int"),
    "store_and_fwd_flag": ("store_and_fwd_flag", "str"),
    "pulocationid": ("pu_zone_id", "int"),
    "dolocationid": ("do_zone_id", "int"),
    "payment_type": ("payment_type_id", "int"),
    "fare_amount": ("fare_amount", ("dec", 10, 2)),
    "extra": ("extra", ("dec", 10, 2)),
    "mta_tax": ("mta_tax", ("dec", 10, 2)),
    "tip_amount": ("tip_amount", ("dec", 10, 2)),
    "tolls_amount": ("tolls_amount", ("dec", 10, 2)),
    "improvement_surcharge": ("improvement_surcharge", ("dec", 10, 2)),
    "total_amount": ("total_amount", ("dec", 10, 2)),
    "congestion_surcharge": ("congestion_surcharge", ("dec", 10, 2)),
    "airport_fee": ("airport_fee", ("dec", 10, 2)),
}
DATA_COLUMNS = [staging for staging, _ in COLUMN_MAP.values()]
STAGING_COLUMNS = ["batch_id", "source_file", "source_row", *DATA_COLUMNS]
# 1-based positions in staging.yellow_trips; the DDL lists these columns first, in this order.
STAGING_COLUMN_IDS = list(range(1, len(STAGING_COLUMNS) + 1))


def _is_missing(v) -> bool:
    return v is None or (isinstance(v, float) and math.isnan(v))


def _converter(kind) -> Callable:
    if kind == "int":
        return lambda v: None if _is_missing(v) else int(v)
    if kind == "ts":
        return lambda v: v if isinstance(v, datetime) else None
    if kind == "str":
        return lambda v: None if _is_missing(v) else str(v)[:1]
    _, precision, scale = kind
    limit = 10 ** (precision - scale)  # values that do not fit the DECIMAL column become NULL

    def dec(v):
        if _is_missing(v) or abs(v) >= limit:
            return None
        return round(float(v), scale)

    return dec


_CONVERTERS = {tlc: _converter(kind) for tlc, (_, kind) in COLUMN_MAP.items()}


def map_batch(columns: dict[str, list], start_row: int, batch_id: str, source_file: str) -> list[tuple]:
    """Turn one Parquet batch (column name -> values) into staging rows. Column names match case-blind."""
    lowered = {name.lower(): values for name, values in columns.items()}
    n = len(next(iter(lowered.values())))
    mapped = [
        [_CONVERTERS[tlc](v) for v in lowered[tlc]] if tlc in lowered else [None] * n for tlc in COLUMN_MAP
    ]
    return [
        (batch_id, source_file, start_row + i, *values) for i, values in enumerate(zip(*mapped, strict=True))
    ]


def iter_batches(path: Path, batch_id: str, source_file: str) -> Iterator[list[tuple]]:
    row = 0
    for batch in pq.ParquetFile(path).iter_batches(batch_size=READ_BATCH_ROWS):
        rows = map_batch(batch.to_pydict(), row, batch_id, source_file)
        row += len(rows)
        yield rows


def load_staging(conn, path: Path, month: str, run_id: str) -> dict:
    """Replace this file's staging rows in one transaction. Returns rows and rows/sec."""
    source_file = path.name
    batch_id = f"{month}-{run_id}"[:64]
    started = time.monotonic()
    cur = conn.cursor()
    try:
        cur.execute("DELETE FROM staging.yellow_trips WHERE source_file = %s", (source_file,))
        total = 0
        for rows in iter_batches(path, batch_id, source_file):
            # BCP bulk copy: about 30x faster than multi-row INSERT and still inside this transaction.
            conn.bulk_copy("staging.yellow_trips", rows, column_ids=STAGING_COLUMN_IDS, batch_size=len(rows))
            total += len(rows)
        conn.commit()
    except BaseException:
        conn.rollback()
        raise
    seconds = time.monotonic() - started
    rate = round(total / seconds) if seconds else total
    log.info("staged %s: %d rows in %.1fs (%d rows/sec)", source_file, total, seconds, rate)
    return {"rows": total, "seconds": round(seconds, 2), "rows_per_sec": rate, "batch_id": batch_id}
