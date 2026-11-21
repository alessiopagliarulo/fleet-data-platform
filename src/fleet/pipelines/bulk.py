"""Fast multi-row INSERT for pymssql.

pymssql.executemany sends one statement per row (one round trip each). A multi-row VALUES insert
sends up to 1000 rows (the SQL Server limit) per statement, which is far faster for millions of rows.
"""

from collections.abc import Sequence
from typing import Any

MAX_ROWS_PER_STATEMENT = 1000


def insert_rows(cur, table: str, columns: Sequence[str], rows: Sequence[Sequence[Any]]) -> int:
    row_sql = "(" + ",".join(["%s"] * len(columns)) + ")"
    head = f"INSERT INTO {table} ({','.join(columns)}) VALUES "
    for i in range(0, len(rows), MAX_ROWS_PER_STATEMENT):
        part = rows[i : i + MAX_ROWS_PER_STATEMENT]
        cur.execute(head + ",".join([row_sql] * len(part)), tuple(v for row in part for v in row))
    return len(rows)
