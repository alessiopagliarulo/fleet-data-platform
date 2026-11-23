import subprocess
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
COMPOSE = yaml.safe_load((ROOT / "docker-compose.yml").read_text())

HOST_PORTS = {
    "sqlserver": 1433,
    "minio": 9000,
    "trino": 8080,
    "redis": 6379,
    "airflow": 8081,
    "api": 8000,
}


def test_shared_services_exist():
    expected = {*HOST_PORTS, "simulator", "db-init", "postgres"}
    assert expected <= set(COMPOSE["services"])


@pytest.mark.parametrize(("service", "port"), HOST_PORTS.items())
def test_host_ports(service, port):
    published = [int(str(p).split(":")[0]) for p in COMPOSE["services"][service]["ports"]]
    assert port in published


def test_minio_console_port():
    assert any(str(p).startswith("9001:") for p in COMPOSE["services"]["minio"]["ports"])


def test_sqlserver_is_amd64_with_agent():
    svc = COMPOSE["services"]["sqlserver"]
    assert svc["platform"] == "linux/amd64"
    assert svc["environment"]["MSSQL_AGENT_ENABLED"] == "true"


def test_ddl_files_ordered():
    names = [p.name for p in sorted((ROOT / "sql" / "ddl").glob("*.sql"))]
    assert [n[:2] for n in names] == ["00", "01", "02", "03", "04"]


@pytest.mark.parametrize(("catalog", "connector"), [("lake", "hive"), ("dw", "sqlserver")])
def test_trino_catalogs(catalog, connector):
    text = (ROOT / "trino" / "catalog" / f"{catalog}.properties").read_text()
    assert f"connector.name={connector}" in text


def test_lake_table_sql_present():
    files = sorted(p.name for p in (ROOT / "sql" / "trino").glob("*.sql"))
    assert files == [
        "01_lake_schema.sql",
        "02_yellow_trips.sql",
        "03_sync_partitions.sql",
        "04_curated_schema.sql",
        "05_daily_zone_metrics.sql",
        "06_sync_curated_partitions.sql",
    ]


def test_e2e_script_syntax():
    subprocess.run(["bash", "-n", str(ROOT / "scripts" / "e2e.sh")], check=True)  # noqa: S603, S607


@pytest.mark.docker
def test_compose_config_valid():
    if not (ROOT / ".env").exists():
        pytest.skip("copy .env.example to .env first (compose env_file)")
    subprocess.run(["docker", "compose", "config", "-q"], cwd=ROOT, check=True)  # noqa: S603, S607
