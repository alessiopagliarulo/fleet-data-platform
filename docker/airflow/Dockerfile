FROM apache/airflow:3.4.0-python3.12
# Editable install so fleet.config.REPO_ROOT resolves to /opt/fleet (semantic/, sql/, tests/fixtures/ live there).
COPY --chown=airflow:root pyproject.toml README.md /opt/fleet/
COPY --chown=airflow:root src /opt/fleet/src
COPY --chown=airflow:root semantic /opt/fleet/semantic
COPY --chown=airflow:root sql /opt/fleet/sql
COPY --chown=airflow:root tests/fixtures /opt/fleet/tests/fixtures
RUN pip install --no-cache-dir -e /opt/fleet
ENV FLEET_DATA_DIR=/opt/airflow/data
