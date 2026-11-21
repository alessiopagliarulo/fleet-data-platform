"""Download TLC files (cached in data/, size-checked) and upload them unchanged to the lake."""

import os
from pathlib import Path

import boto3
import httpx
from botocore.exceptions import ClientError

from fleet.config import REPO_ROOT, get_settings

BASE_URL = "https://d37ci6vzurychx.cloudfront.net"
ZONES_URL = f"{BASE_URL}/misc/taxi_zone_lookup.csv"
ZONES_KEY = "raw/zones/taxi_zone_lookup.csv"


def data_dir() -> Path:
    d = Path(os.environ.get("FLEET_DATA_DIR", REPO_ROOT / "data"))
    d.mkdir(parents=True, exist_ok=True)
    return d


def month_file(month: str) -> str:
    """'2024-01' -> 'yellow_tripdata_2024-01.parquet'."""
    return f"yellow_tripdata_{month}.parquet"


def lake_key(month: str) -> str:
    year, mm = month.split("-")
    return f"raw/yellow/year={year}/month={mm}/{month_file(month)}"


def _download(url: str, dest: Path) -> Path:
    """Fetch url to dest unless a file of the remote size is already cached."""
    headers = {"Accept-Encoding": "identity"}  # so content-length is the real file size
    with httpx.Client(follow_redirects=True, timeout=120, headers=headers) as client:
        expected = int(client.head(url).raise_for_status().headers["content-length"])
        if dest.exists() and dest.stat().st_size == expected:
            return dest
        part = dest.with_suffix(dest.suffix + ".part")
        with client.stream("GET", url) as resp, part.open("wb") as fh:
            resp.raise_for_status()
            for chunk in resp.iter_bytes(1 << 20):
                fh.write(chunk)
    if part.stat().st_size != expected:
        raise OSError(f"{url}: got {part.stat().st_size} bytes, expected {expected}")
    part.replace(dest)
    return dest


def download_month(month: str) -> Path:
    return _download(f"{BASE_URL}/trip-data/{month_file(month)}", data_dir() / month_file(month))


def download_zones() -> Path:
    return _download(ZONES_URL, data_dir() / "taxi_zone_lookup.csv")


def s3_client():
    s = get_settings()
    return boto3.client(
        "s3",
        endpoint_url=s.minio_endpoint,
        aws_access_key_id=s.minio_access_key,
        aws_secret_access_key=s.minio_secret_key,
        region_name="us-east-1",
    )


def _upload(path: Path, key: str, client=None) -> str:
    client, bucket = client or s3_client(), get_settings().lake_bucket
    try:
        client.head_bucket(Bucket=bucket)
    except ClientError:
        client.create_bucket(Bucket=bucket)
    client.upload_file(str(path), bucket, key)
    return key


def upload_month(month: str, client=None) -> str:
    return _upload(download_month(month), lake_key(month), client)


def upload_zones(client=None) -> str:
    return _upload(download_zones(), ZONES_KEY, client)
