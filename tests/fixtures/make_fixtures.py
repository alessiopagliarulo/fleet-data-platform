"""Rebuild the test fixtures: python tests/fixtures/make_fixtures.py

Samples 10000 real rows (seed 42) from TLC 2024-01 and copies the zone lookup CSV.
Downloads go through fleet.pipelines.extract, so they land in data/ (gitignored).
"""

import random
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from fleet.pipelines import extract

HERE = Path(__file__).parent


def main() -> None:
    src = extract.download_month("2024-01")
    table = pq.read_table(src)
    idx = sorted(random.Random(42).sample(range(table.num_rows), 10000))
    sample = table.take(pa.array(idx))
    pq.write_table(sample, HERE / "yellow_sample.parquet", compression="zstd")
    (HERE / "taxi_zone_lookup.csv").write_bytes(extract.download_zones().read_bytes())


if __name__ == "__main__":
    main()
