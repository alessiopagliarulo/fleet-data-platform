"""FastAPI app. Run: uvicorn fleet.api.main:app --host 0.0.0.0 --port 8000"""

import json
import logging
import time
from contextlib import asynccontextmanager

import redis.asyncio as aioredis
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from fleet.api.cache import Cache
from fleet.api.pool import Pool, QueryTimeout, TrinoClient, UpstreamError
from fleet.api.routes import private, public
from fleet.config import Settings, get_settings

log = logging.getLogger("fleet.api")

DESCRIPTION = """Fleet metrics from the SQL Server warehouse, served through a bounded async pool and a
Redis cache. Send your key in the `X-API-Key` header (every route except `/health` and the docs)."""


def create_app(settings: Settings | None = None, pool=None, trino=None, redis=None) -> FastAPI:
    """Dependencies can be injected (tests); otherwise they are built from settings at startup."""

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        s = settings or get_settings()
        if not s.api_key:
            raise RuntimeError("API_KEY is empty: refusing to start an unauthenticated API")
        app.state.settings = s
        app.state.pool = pool or Pool.for_warehouse(s)
        app.state.trino = trino or TrinoClient(s)
        client = redis or aioredis.from_url(s.redis_url, socket_timeout=1, socket_connect_timeout=1)
        app.state.cache = Cache(client)
        yield
        app.state.pool.close()
        await client.aclose()

    app = FastAPI(
        title="Fleet Data Platform API", version="0.1.0", description=DESCRIPTION, lifespan=lifespan
    )
    app.include_router(public)
    app.include_router(private)

    @app.middleware("http")
    async def access_log(request: Request, call_next):
        request.state.cached = None
        t0 = time.perf_counter()
        status = 500
        try:
            response = await call_next(request)
            status = response.status_code
            return response
        finally:
            log.info(
                json.dumps(
                    {
                        "path": request.url.path,
                        "status": status,
                        "elapsed_ms": round((time.perf_counter() - t0) * 1000, 2),
                        "cached": request.state.cached,
                    }
                )
            )

    @app.exception_handler(QueryTimeout)
    async def _timeout(_: Request, e: QueryTimeout):
        return JSONResponse({"detail": str(e)}, status_code=504)

    @app.exception_handler(UpstreamError)
    async def _upstream(_: Request, e: UpstreamError):
        log.warning("upstream error: %s", e)
        return JSONResponse({"detail": "upstream database unavailable"}, status_code=503)

    return app


app = create_app()
