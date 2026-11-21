"""A scriptable fake of a pymssql connection. Records every statement; answers by substring match."""

from datetime import datetime


class FakeCursor:
    def __init__(self, conn):
        self.conn = conn
        self.rows: list = []
        self.description = None
        self.rowcount = 0

    def execute(self, sql, params=None):
        self.conn.log.append((sql, params))
        for needle, reply in self.conn.script:
            if needle in sql:
                if hasattr(reply, "__next__"):  # an iterator answers differently on each call
                    reply = next(reply)
                if isinstance(reply, Exception):
                    raise reply
                columns, rows = reply if isinstance(reply, tuple) else (None, reply)
                self.rows = list(rows)
                self.description = [(c,) for c in columns] if columns else None
                self.rowcount = len(self.rows)
                return
        self.rows, self.description, self.rowcount = [], None, 0

    def fetchone(self):
        return self.rows.pop(0) if self.rows else None

    def fetchall(self):
        rows, self.rows = self.rows, []
        return rows


class FakeConn:
    def __init__(self, script=()):
        self.script = list(script)
        self.log: list = []
        self.commits = 0
        self.rollbacks = 0

    def cursor(self):
        return FakeCursor(self)

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1

    def close(self):
        pass

    def statements(self, needle: str) -> list:
        return [s for s, _ in self.log if needle in s]


def ops_row(trip_id=1, status="completed", **kw):
    base = {
        "trip_id": trip_id, "status": status, "vendor_id": 2, "payment_type_id": 1,
        "requested_at": datetime(2026, 1, 1, 10, 0), "pickup_at": datetime(2026, 1, 1, 10, 5),
        "dropoff_at": datetime(2026, 1, 1, 10, 35), "pu_zone_id": 10, "do_zone_id": 20,
        "passenger_count": 1, "trip_distance_mi": 3.2, "fare_amount": 12.5, "tip_amount": 2.0,
        "tolls_amount": 0.0, "total_amount": 14.5,
    }  # fmt: skip
    return {**base, **kw}
