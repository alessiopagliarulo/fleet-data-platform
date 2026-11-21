FROM python:3.12-slim
COPY --from=ghcr.io/astral-sh/uv:0.5.11 /uv /usr/local/bin/uv
WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
COPY semantic ./semantic
COPY sql ./sql
COPY tests/fixtures ./tests/fixtures
# Editable so fleet.config.REPO_ROOT resolves to /app (semantic/, sql/, tests/fixtures/ live there).
RUN uv pip install --system --no-cache -e .
ENV PYTHONUNBUFFERED=1
CMD ["uvicorn", "fleet.api.main:app", "--host", "0.0.0.0", "--port", "8000"]
