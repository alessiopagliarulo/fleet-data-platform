FROM apache/airflow:3.4.0-python3.12
COPY pyproject.toml README.md /tmp/fleet/
COPY src /tmp/fleet/src
COPY semantic /opt/airflow/semantic
RUN pip install --no-cache-dir /tmp/fleet
ENV METRICS_PATH=/opt/airflow/semantic/metrics.yaml
