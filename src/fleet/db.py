"""Database connection helpers shared by pipelines, API and agent.

pymssql is used everywhere (no system ODBC driver needed). Async callers wrap these in a
thread pool (see fleet.api). Roles: 'etl' for loads, 'reader' for the API and the agent.
"""

from typing import Literal

import pymssql
import trino

from fleet.config import Settings, get_settings

Role = Literal["etl", "reader", "sa"]


def mssql_connect(
    database: str,
    role: Role = "reader",
    settings: Settings | None = None,
    timeout: int = 30,
    autocommit: bool = False,
) -> pymssql.Connection:
    s = settings or get_settings()
    user, password = {
        "etl": (s.mssql_etl_user, s.mssql_etl_password),
        "reader": (s.mssql_reader_user, s.mssql_reader_password),
        "sa": ("sa", s.mssql_sa_password),
    }[role]
    return pymssql.connect(
        server=s.mssql_host,
        port=s.mssql_port,
        user=user,
        password=password,
        database=database,
        timeout=timeout,
        login_timeout=10,
        autocommit=autocommit,
    )


def trino_connect(catalog: str = "dw", schema: str = "dw", settings: Settings | None = None):
    s = settings or get_settings()
    return trino.dbapi.connect(
        host=s.trino_host, port=s.trino_port, user="fleet", catalog=catalog, schema=schema
    )
