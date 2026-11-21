import pytest

from fleet.agent.guard import GuardError, check_sql, transpile


@pytest.mark.parametrize(
    "sql",
    [
        "DROP TABLE dw.fact_trip",
        "SELECT 1; DROP TABLE dw.fact_trip",
        "SELECT TOP 1 trip_key FROM dw.fact_trip; SELECT TOP 1 trip_key FROM dw.fact_trip",
        "INSERT INTO dw.dim_vendor (vendor_id, vendor_name) VALUES (9, 'x')",
        "UPDATE dw.fact_trip SET is_deleted = 1",
        "DELETE FROM dw.fact_trip",
        "SELECT trip_key INTO dw.copy FROM dw.fact_trip",
        "SELECT * FROM staging.yellow_trips",
        "SELECT * FROM ops.pipeline_runs",
        "SELECT * FROM fleet_ops.dbo.trips",
        "SELECT * FROM fleet_dw.dw.fact_trip",
        "SELECT * FROM sys.objects",
        "EXEC xp_cmdshell 'dir'",
        "EXEC sp_who",
        "SELECT sp_who()",
        "SELECT * FROM OPENROWSET('SQLNCLI', 'x', 'SELECT 1')",
        "SELECT * FROM OPENQUERY(srv, 'SELECT 1')",
        "SELECT * FROM fact_trip",
        "SELECT 1 /* ok */; /* x */ DROP TABLE dw.dim_zone",
        "SELECT 1 FROM dw.fact_trip -- harmless\n; DELETE FROM dw.fact_trip",
        "SELECT trip_key FROM dw.fact_trip UNION SELECT trip_key FROM dw.fact_trip",
        "SELECT trip_key FROM dw.fact_trip ORDER BY trip_key OFFSET 5 ROWS FETCH NEXT 5 ROWS ONLY",
        "not sql at all (",
    ],
)
def test_rejected(sql):
    with pytest.raises(GuardError):
        check_sql(sql)


def test_missing_top_is_capped():
    assert check_sql("SELECT trip_key FROM dw.fact_trip") == "SELECT TOP 1000 trip_key FROM dw.fact_trip"


def test_large_top_is_lowered_and_small_top_kept():
    assert "TOP 1000" in check_sql("SELECT TOP 50000 trip_key FROM dw.fact_trip")
    assert "TOP 10 " in check_sql("SELECT TOP 10 trip_key FROM dw.fact_trip")
    assert "TOP 1000" in check_sql("SELECT TOP 5 PERCENT trip_key FROM dw.fact_trip")


def test_cte_and_joins_allowed():
    sql = """
    WITH daily AS (
        SELECT f.pickup_date_key AS k, COUNT(*) AS n FROM dw.fact_trip f GROUP BY f.pickup_date_key
    )
    SELECT d.[date], daily.n FROM daily JOIN dw.dim_date d ON d.date_key = daily.k
    """
    out = check_sql(sql)
    assert out.startswith("WITH daily AS") and "TOP 1000" in out


def test_comments_are_stripped_and_case_is_normalized():
    out = check_sql("SELECT /* hi */ trip_key FROM DW.Fact_Trip -- bye")
    assert "hi" not in out and "bye" not in out


def test_transpile_round_trip():
    trino = transpile("SELECT TOP 5 trip_key FROM dw.fact_trip", "tsql", "trino")
    assert "LIMIT 5" in trino
    assert transpile(trino, "trino", "tsql") == "SELECT TOP 5 trip_key FROM dw.fact_trip"
