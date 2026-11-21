from fleet.agent.guard import ALLOWED_TABLES
from fleet.agent.schema_doc import schema_prompt, table_docs


def test_every_allowed_table_is_documented():
    assert set(table_docs()) == set(ALLOWED_TABLES)


def test_fact_trip_columns_and_notes():
    doc = table_docs()["dw.fact_trip"]
    for col in (
        "source_trip_id BIGINT",
        "trip_status VARCHAR(16)",
        "total_amount DECIMAL(10,2)",
        "is_deleted BIT",
    ):
        assert col in doc
    assert "source_system" in doc and "cancelled" in doc


def test_views_expand_star_columns():
    assert "revenue_per_mile" in table_docs()["dw.vw_daily_zone_metrics"]
    assert "zone_name" in table_docs()["dw.vw_daily_zone_metrics"]
    assert "cancellation_rate" in table_docs()["dw.vw_fleet_kpis"]


def test_staging_and_ops_tables_are_not_exposed():
    assert "staging." not in schema_prompt() and "pipeline_runs" not in schema_prompt()
