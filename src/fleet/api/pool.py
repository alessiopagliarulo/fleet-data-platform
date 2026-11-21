"""Async access to the sync drivers: a bounded pymssql pool and a Trino client, both run in threads."""

import asyncio
import threading
from collections.abc import Callable
from datetime import date, datetime
from decimal import Decimal
from functools import partial

import anyio
import pymssql

from fleet.config import Settings
from fleet.db import mssql_connect, trino_connect


class QueryTimeout(Exception):
    """A query or connect exceeded its time limit (mapped to 504)."""


class UpstreamError(Exception):
    """SQL Server or Trino is unreachable or rejected the query (mapped to 503)."""


def jsonable(v):
    if isinstance(v, Decimal):
        return float(v)
    if isinstance(v, datetime | date):
        return v.isoformat()
    return v


async def _in_thread(fn: Callable, timeout: float):
    try:
        with anyio.fail_after(timeout):
            # abandon_on_cancel: a stuck driver call must not hold the request past its timeout
            return await anyio.to_thread.run_sync(fn, abandon_on_cancel=True)
    except TimeoutError as e:
        raise QueryTimeout(f"no answer within {timeout:g}s") from e


def _close_quietly(conn) -> None:
    """Close in a daemon thread: closing a connection stuck mid-query can block."""
    if conn is None:
        return

    def close():
        try:
            conn.close()
        except Exception:  # noqa: BLE001, S110 - best-effort cleanup of a connection we are dropping
            pass

    threading.Thread(target=close, daemon=True).start()


def _query_mssql(conn, sql: str, params: dict | None) -> list[dict]:
    with conn.cursor(as_dict=True) as cur:
        cur.execute(sql, params or None)
        rows = cur.fetchall()
    conn.rollback()  # end the implicit read transaction before the connection returns to the pool
    return [{k: jsonable(v) for k, v in r.items()} for r in rows]


class Pool:
    """Bounded pool of pymssql connections. Slots fill lazily; a failed slot is replaced on next use."""

    def __init__(self, connect: Callable, size: int = 8, timeout: float = 15.0):
        self._connect = connect
        self._timeout = timeout
        self._slots: asyncio.Queue = asyncio.Queue()
        for _ in range(size):
            self._slots.put_nowait(None)

    @classmethod
    def for_warehouse(cls, settings: Settings, size: int = 8, timeout: float = 15.0) -> "Pool":
        return cls(
            lambda: mssql_connect(settings.mssql_dw_db, role="reader", settings=settings), size, timeout
        )

    async def fetch(self, sql: str, params: dict | None = None) -> list[dict]:
        conn = await self._slots.get()
        try:
            conn = conn or await _in_thread(self._connect, self._timeout)
            return await _in_thread(partial(_query_mssql, conn, sql, params), self._timeout)
        except BaseException as e:
            # Any failure (timeout, cancel, dead socket) leaves the connection in an unknown state.
            _close_quietly(conn)
            conn = None
            if isinstance(e, pymssql.Error | OSError):
                raise UpstreamError(f"sqlserver: {e}") from e
            raise
        finally:
            self._slots.put_nowait(conn)

    def close(self) -> None:
        while not self._slots.empty():
            _close_quietly(self._slots.get_nowait())


def _query_trino(settings: Settings, sql: str, params: list | None) -> list[dict]:
    conn = trino_connect(settings=settings)
    try:
        cur = conn.cursor()
        cur.execute(sql, params or None)
        names = [c[0] for c in cur.description]
        return [{n: jsonable(v) for n, v in zip(names, row, strict=True)} for row in cur.fetchall()]
    finally:
        conn.close()


class TrinoClient:
    def __init__(self, settings: Settings, timeout: float = 60.0):
        self._settings = settings
        self._timeout = timeout

    async def fetch(self, sql: str, params: list | None = None, timeout: float | None = None) -> list[dict]:
        try:
            return await _in_thread(
                partial(_query_trino, self._settings, sql, params), timeout or self._timeout
            )
        except QueryTimeout:
            raise
        except Exception as e:
            raise UpstreamError(f"trino: {e}") from e
