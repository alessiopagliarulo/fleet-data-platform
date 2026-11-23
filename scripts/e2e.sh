#!/usr/bin/env bash
# Full-stack proof: backfill 2024-01, simulate 5 minutes, CDC, data quality, API checks, docker tests.
set -euo pipefail
cd "$(dirname "$0")/.."

[ -f .env ] || cp .env.example .env
set -a; . ./.env; set +a

RESULTS=()
FAILED=0
record() { # name, status
  RESULTS+=("$1|$2")
  if [ "$2" = FAIL ]; then FAILED=1; fi
}
step() { # name, command...
  local name=$1; shift
  if "$@"; then record "$name" PASS; else record "$name" FAIL; summary; fi
}
summary() {
  echo
  printf '%-34s %s\n' STEP RESULT
  for r in "${RESULTS[@]}"; do printf '%-34s %s\n' "${r%%|*}" "${r##*|}"; done
  if [ "$FAILED" = 0 ]; then echo "E2E PASS"; else echo "E2E FAIL"; fi
  exit "$FAILED"
}

dc() { docker compose "$@"; }
af() { dc exec -T airflow-scheduler airflow "$@"; }

# Start a DAG and wait for its run to succeed. Args: dag_id, conf json, timeout seconds.
run_dag() {
  local dag=$1 conf=$2 timeout=$3 run_id="e2e-$1-$(date +%s)" deadline state
  for _ in $(seq 1 60); do  # the dag-processor needs a moment to parse new files
    if af dags list -o json 2>/dev/null | grep -q "\"$dag\""; then break; fi
    sleep 5
  done
  af dags unpause "$dag" >/dev/null
  af dags trigger "$dag" --run-id "$run_id" --conf "$conf" >/dev/null
  deadline=$((SECONDS + timeout))
  while [ $SECONDS -lt "$deadline" ]; do
    state=$(af dags list-runs "$dag" -o json 2>/dev/null |
      python3 -c "
import sys, json
t = sys.stdin.read(); i = t.find('[')  # the CLI can print warnings before the JSON
runs = json.loads(t[i:]) if i >= 0 else []
print(next((r['state'] for r in runs if r['run_id'] == '$run_id'), ''))" || true)
    case $state in
      success) return 0 ;;
      failed) echo "$dag run $run_id failed" >&2; return 1 ;;
    esac
    sleep 10
  done
  echo "$dag run $run_id timed out" >&2
  return 1
}

# The backfill's sync_lake task registers partitions; check Trino can read the month back.
lake_has_rows() {
  local n
  n=$(dc exec -T trino trino --output-format TSV \
    --execute "SELECT count(*) FROM lake.raw.yellow_trips WHERE year = 2024 AND month = 1" | tr -d '"')
  echo "lake rows 2024-01: $n"
  [ "${n:-0}" -gt 0 ]
}

# The Spark job (a tlc_backfill task) writes the curated table; Trino reads it back.
curated_has_rows() {
  local n
  n=$(dc exec -T trino trino --output-format TSV \
    --execute "SELECT count(*) FROM lake.curated.daily_zone_metrics WHERE year = 2024 AND month = 1" | tr -d '"')
  echo "curated daily_zone_metrics rows 2024-01: $n"
  [ "${n:-0}" -gt 0 ]
}

db_init_ok() { [ "$(dc ps -a db-init --format '{{.ExitCode}}')" = 0 ]; }

api() { curl -fsS --max-time 60 -H "X-API-Key: ${API_KEY}" "$@"; }

step "stack up" make up
step "db-init finished" db_init_ok
step "tlc_backfill 2024-01" run_dag tlc_backfill '{"months": ["2024-01"]}' 3600
step "lake readable via Trino" lake_has_rows
step "Spark curated table has rows" curated_has_rows

# Replace the always-on simulator with a bounded 5 minute run so the change set is known.
dc stop simulator >/dev/null
step "simulator 5 min" dc run --rm -T -e SIM_MINUTES=5 simulator
dc start simulator >/dev/null

step "trips_cdc" run_dag trips_cdc '{}' 900
step "data_quality" run_dag data_quality '{}' 900

step "GET /health" curl -fsS --max-time 10 http://localhost:8000/health
step "GET /metrics/revenue_per_mile" api "http://localhost:8000/metrics/revenue_per_mile?start=2024-01-01&end=2024-01-31&grain=day"
step "GET /pipeline/health" api http://localhost:8000/pipeline/health
if [ -n "${ANTHROPIC_API_KEY:-}" ]; then
  step "POST /ask" api -X POST http://localhost:8000/ask -H 'Content-Type: application/json' \
    -d '{"question": "What was total revenue in January 2024?"}'
else
  echo "ANTHROPIC_API_KEY is empty: skipping POST /ask"
  record "POST /ask" SKIP
fi
# The CDC test expects a quiet source table, so pause the live simulator while the docker tests run.
dc stop simulator >/dev/null
step "pytest -m docker" uv run pytest -m docker -q
dc start simulator >/dev/null

summary
