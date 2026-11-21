# Fleet Data Platform

Airflow ELT and CDC into a SQL Server star schema, Trino federated queries over a MinIO lake,
a FastAPI metrics API and an LLM agent that answers fleet metric questions with checked, read-only SQL.
Built on NYC TLC 2024 Yellow Taxi trips as a stand-in for ride-hail fleet data.

Status: under construction. Results and run instructions land here once `make bench` writes `results/`.

- `make check`: lint and unit tests (no Docker)
- `make e2e`: full stack end to end
- Metric definitions: [docs/metrics.md](docs/metrics.md)
