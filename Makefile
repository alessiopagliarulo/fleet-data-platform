.PHONY: check spark-test e2e bench up down docs eval

check:  ## lint + unit tests, no Docker
	uv run ruff check .
	uv run ruff format --check .
	uv run pytest -q

spark-test:  ## Scala unit tests in Docker (no JVM or sbt on the host)
	docker build -f docker/spark/Dockerfile --target test --no-cache-filter test --progress=plain .

up:
	docker compose up -d --build --wait

down:
	docker compose down

e2e:  ## full stack: backfill, simulator, CDC, DQ, API, agent
	bash scripts/e2e.sh

SPARK_MONTHS ?= 2024-01:2024-12  # needs those months backfilled (see README)

bench:  ## writes results/*.json (stack must be up); pauses the live simulator and CDC DAG meanwhile
	docker compose stop simulator
	docker compose exec -T airflow-scheduler airflow dags pause trips_cdc
	uv run python scripts/bench_load.py; s=$$?; \
	docker compose exec -T airflow-scheduler airflow dags unpause trips_cdc; docker compose start simulator; \
	[ $$s -eq 0 ]
	uv run python scripts/bench_spark.py --months $(SPARK_MONTHS)
	uv run python scripts/dq_report.py
	uv run python scripts/bench_api.py
	$(MAKE) eval

eval:  ## agent eval on the held-out test split; pauses live writers so live-trip answers hold still
	docker compose stop simulator
	docker compose exec -T airflow-scheduler airflow dags pause trips_cdc
	uv run python scripts/eval_agent.py --split test; s=$$?; \
	docker compose exec -T airflow-scheduler airflow dags unpause trips_cdc; docker compose start simulator; \
	[ $$s -eq 0 ]

docs:
	uv run python -m fleet.semantic.docs > docs/metrics.md
