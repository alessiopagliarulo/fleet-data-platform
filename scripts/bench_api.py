"""Latency benchmark for GET /metrics/revenue_per_mile against the running API.

Cold: the cache is flushed before every request (this is the uncached baseline).
Warm: the cache is flushed once, primed with every distinct request, then 200 requests are timed.
Writes results/api_latency.json. Needs the stack up (make up).
"""

import json
import os
import random
import subprocess
import time
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import httpx
import numpy as np
import redis

from fleet.config import REPO_ROOT, get_settings

N = 200
BASE = os.environ.get("API_URL", "http://localhost:8000")
METRIC = "revenue_per_mile"
GROUPS = [None, "pickup_borough", "payment_type", "pickup_borough,payment_type", "vendor"]
GRAINS = [None, "day", "week", "month"]


def make_requests(rng: random.Random, n_distinct: int = 40) -> list[dict]:
    shapes = []
    for _ in range(n_distinct):
        start = date(2024, 1, 1) + timedelta(days=rng.randrange(0, 330))
        end = start + timedelta(days=rng.choice([0, 6, 6, 13, 29, 29, 59, 89]))
        p = {"start": start.isoformat(), "end": end.isoformat()}
        if grain := rng.choice(GRAINS):
            p["grain"] = grain
        if group := rng.choice(GROUPS):
            p["group_by"] = group
        shapes.append(p)
    return shapes


def flush(r: redis.Redis) -> None:
    for k in r.scan_iter("fleet:*"):
        r.delete(k)


def timed(client: httpx.Client, params: dict) -> tuple[float, bool]:
    t0 = time.perf_counter()
    resp = client.get(f"/metrics/{METRIC}", params=params)
    resp.raise_for_status()
    return (time.perf_counter() - t0) * 1000, resp.json()["cached"]


def summarize(ms: list[float], hits: int) -> dict:
    p = np.percentile(ms, [50, 95, 99])
    return {
        "p50_ms": round(p[0], 2),
        "p95_ms": round(p[1], 2),
        "p99_ms": round(p[2], 2),
        "cache_hit_rate": hits / len(ms),
    }


def main() -> None:
    s = get_settings()
    r = redis.Redis.from_url(s.redis_url)
    rng = random.Random(0)  # noqa: S311 - reproducible workload, not crypto
    shapes = make_requests(rng)
    # Zipf-ish reuse: a few popular dashboards are asked for far more often than the rest.
    weights = [1 / (i + 1) for i in range(len(shapes))]
    sequence = rng.choices(shapes, weights=weights, k=N)

    with httpx.Client(base_url=BASE, headers={"X-API-Key": s.api_key}, timeout=60) as client:
        cold, cold_hits = [], 0
        for params in sequence:
            flush(r)
            ms, cached = timed(client, params)
            cold.append(ms)
            cold_hits += cached
        flush(r)
        for params in shapes:  # prime
            timed(client, params)
        warm, warm_hits = [], 0
        for params in sequence:
            ms, cached = timed(client, params)
            warm.append(ms)
            warm_hits += cached

    git = ["git", "rev-parse", "--short", "HEAD"]  # noqa: S607
    sha = subprocess.run(git, capture_output=True, text=True, cwd=REPO_ROOT, check=False)  # noqa: S603
    out = {
        "generated_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "git_sha": sha.stdout.strip() or "unknown",
        "baseline": "uncached: cache flushed before every request",
        "numbers": {
            "requests": N,
            "distinct_requests": len(shapes),
            "cold": summarize(cold, cold_hits),
            "warm": summarize(warm, warm_hits),
            "p50_speedup": round(float(np.percentile(cold, 50) / np.percentile(warm, 50)), 1),
        },
    }
    path = Path(REPO_ROOT / "results" / "api_latency.json")
    path.parent.mkdir(exist_ok=True)
    path.write_text(json.dumps(out, indent=2) + "\n")
    print(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
