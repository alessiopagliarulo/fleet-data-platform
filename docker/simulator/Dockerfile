FROM python:3.12-slim
COPY --from=ghcr.io/astral-sh/uv:0.5.11 /uv /usr/local/bin/uv
WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
COPY semantic ./semantic
RUN uv pip install --system --no-cache .
ENV PYTHONUNBUFFERED=1
CMD ["python", "-m", "fleet.simulator"]
