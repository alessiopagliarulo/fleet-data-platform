"""Redis TTL cache for query results. Redis being down never fails a request."""

import hashlib
import json
from collections.abc import Awaitable, Callable

from redis.exceptions import RedisError

PREFIX = "fleet:q:"
HITS, MISSES = "fleet:cache:hits", "fleet:cache:misses"
REDIS_ERRORS = (RedisError, OSError)


def cache_key(sql: str, params: dict) -> str:
    return (
        PREFIX + hashlib.sha256(json.dumps([sql, params], sort_keys=True, default=str).encode()).hexdigest()
    )


class Cache:
    def __init__(self, redis, ttl: int = 300):
        self.redis = redis
        self.ttl = ttl

    async def get_or_compute(self, key: str, compute: Callable[[], Awaitable[list]]) -> tuple[list, bool]:
        try:
            raw = await self.redis.get(key)
            await self.redis.incr(HITS if raw is not None else MISSES)
        except REDIS_ERRORS:
            return await compute(), False
        if raw is not None:
            return json.loads(raw), True
        value = await compute()
        try:
            await self.redis.set(key, json.dumps(value), ex=self.ttl)
        except REDIS_ERRORS:
            pass
        return value, False

    async def ping(self) -> bool:
        try:
            return bool(await self.redis.ping())
        except REDIS_ERRORS:
            return False

    async def stats(self) -> dict:
        try:
            hits, misses = (int(v or 0) for v in await self.redis.mget(HITS, MISSES))
        except REDIS_ERRORS:
            return {"available": False, "hits": 0, "misses": 0, "hit_rate": None}
        total = hits + misses
        return {
            "available": True,
            "hits": hits,
            "misses": misses,
            "hit_rate": hits / total if total else None,
        }
