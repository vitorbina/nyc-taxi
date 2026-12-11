#!/usr/bin/env bash
# CI check: the stack really comes up (see .github/workflows/ci.yml).
# Starts every service from the images already built, then waits until:
#   - the init services (minio-init, airflow-init, superset-init) exited with 0
#   - MinIO, Trino, Airflow (scheduler + DAG processor) and Superset report healthy
#   - Trino reaches the Hive metastore
#   - Superset has the dashboards and Airflow has every DAG, with no import errors
#   - the read-only "viewer" login works on Superset, Airflow and the MinIO console
# Uses the passwords from .env (CI: a copy of .env.example). On failure, prints the
# state of every container and the logs of the services that didn't make it.
set -uo pipefail

COMPOSE=(docker compose -f docker-compose.yml)
# Host ports published by docker-compose.yml; overridable to run next to a local stack
SUPERSET=http://127.0.0.1:${SUPERSET_PORT:-8088}
AIRFLOW=http://127.0.0.1:${AIRFLOW_PORT:-8080}
MINIO=http://127.0.0.1:${MINIO_PORT:-9000}
MINIO_CONSOLE=http://127.0.0.1:${MINIO_CONSOLE_PORT:-9001}
TRINO=http://127.0.0.1:${TRINO_PORT:-8082}
TIMEOUT=${STACK_TIMEOUT:-900}   # seconds for the whole stack

set -a; source .env; set +a

# JSON field from stdin, e.g. json '["scheduler"]["status"]'; empty if missing
json() { python3 -c "import json,sys
try: print(json.load(sys.stdin)$1)
except Exception: pass"; }
http_code() { curl -s -o /dev/null -m 10 -w '%{http_code}' "$@"; }

fail() {
  echo "::error::$1"
  echo "::group::docker compose ps -a"
  "${COMPOSE[@]}" ps -a
  echo "::endgroup::"
  for service in "${pending[@]:-}"; do
    [ -n "$service" ] || continue
    echo "::group::logs: $service"
    "${COMPOSE[@]}" logs --no-color --tail 80 "$service"
    echo "::endgroup::"
  done
  exit 1
}

# Every check is a function that returns 0 once it passes; run_until polls them all
init_ok() {   # $1 = service: exited with 0 (a non-zero exit fails right away)
  local state code
  state=$("${COMPOSE[@]}" ps -a --format '{{.State}}' "$1" 2>/dev/null)
  [ "$state" = exited ] || return 1
  code=$(docker inspect -f '{{.State.ExitCode}}' "$("${COMPOSE[@]}" ps -aq "$1")")
  [ "$code" = 0 ] || { pending=("$1"); fail "$1 exited with code $code"; }
}
minio_ok()    { [ "$(http_code "$MINIO/minio/health/live")" = 200 ]; }
trino_ok()    { [ "$(curl -s -m 10 "$TRINO/v1/info" | json '["starting"]')" = False ]; }
superset_ok() { [ "$(http_code "$SUPERSET/health")" = 200 ]; }
airflow_ok() {
  local health
  health=$(curl -s -m 10 "$AIRFLOW/api/v2/monitor/health")
  [ "$(json '["scheduler"]["status"]' <<<"$health")" = healthy ] &&
    [ "$(json '["dag_processor"]["status"]' <<<"$health")" = healthy ]
}

run_until() {   # run_until "label:check" ...: polls until every check passes or TIMEOUT
  local deadline=$((SECONDS + TIMEOUT)) item
  while :; do
    pending=()
    for item in "$@"; do
      "${item#*:}" "${item%%:*}" || pending+=("${item%%:*}")
    done
    [ ${#pending[@]} -eq 0 ] && return 0
    [ $SECONDS -ge $deadline ] && fail "not ready after ${TIMEOUT}s: ${pending[*]}"
    echo "$(date +%T) waiting for: ${pending[*]}"
    sleep 10
  done
}

echo "::group::docker compose up"
"${COMPOSE[@]}" up -d --no-build || { pending=(); fail "docker compose up failed"; }
echo "::endgroup::"

echo "== Services"
run_until minio-init:init_ok airflow-init:init_ok superset-init:init_ok \
  minio:minio_ok trino:trino_ok airflow-scheduler:airflow_ok superset:superset_ok
echo "init services exited 0; MinIO, Trino, Airflow and Superset healthy"

echo "== Trino reaches the Hive metastore"
pending=(trino hive-metastore)
schemas=$("${COMPOSE[@]}" exec -T trino trino --execute 'SHOW SCHEMAS FROM hive' 2>&1) ||
  fail "Trino can't query the hive catalog: $schemas"
echo "$schemas" | tr '\n' ' '; echo

echo "== Superset dashboards"
pending=(superset superset-init)
token=$(curl -s -m 10 -X POST "$SUPERSET/api/v1/security/login" -H 'Content-Type: application/json' \
  -d "{\"username\":\"admin\",\"password\":\"$SUPERSET_ADMIN_PASSWORD\",\"provider\":\"db\"}" | json '["access_token"]')
[ -n "$token" ] || fail "Superset admin login failed"
dashboards=$(curl -s -m 10 "$SUPERSET/api/v1/dashboard/" -H "Authorization: Bearer $token" | json '["count"]')
[ "${dashboards:-0}" -gt 0 ] || fail "Superset has no dashboards (superset-init import)"
echo "$dashboards dashboard(s)"

echo "== Airflow DAGs"
# Expected count: what the scheduler's own image parses (same files the processor reads)
expected=$("${COMPOSE[@]}" exec -T airflow-scheduler python -c \
  'from airflow.models.dagbag import DagBag; print(len(DagBag(include_examples=False).dags))' 2>/dev/null | tail -1)
pending=(airflow-dag-processor)
[ "${expected:-0}" -gt 0 ] || fail "the scheduler image parses no DAGs"
token=$(curl -s -m 10 -X POST "$AIRFLOW/auth/token" -H 'Content-Type: application/json' \
  -d "{\"username\":\"viewer\",\"password\":\"$AIRFLOW_VIEWER_PASSWORD\"}" | json '["access_token"]')
[ -n "$token" ] || fail "Airflow viewer login failed"
dags_registered() {
  local dags errors
  dags=$(curl -s -m 10 "$AIRFLOW/api/v2/dags?limit=1" -H "Authorization: Bearer $token" | json '["total_entries"]')
  errors=$(curl -s -m 10 "$AIRFLOW/api/v2/importErrors?limit=1" -H "Authorization: Bearer $token" | json '["total_entries"]')
  [ "${errors:-0}" -eq 0 ] || fail "Airflow reports $errors DAG import error(s)"
  echo "$(date +%T) $dags of $expected DAGs registered"
  [ "${dags:-0}" -ge "$expected" ]
}
run_until airflow-dag-processor:dags_registered

echo "== Read-only viewer logins"
pending=()
viewer_login() {   # $1 = name, $2 = expected code, rest = curl args
  local name=$1 want=$2 code; shift 2
  code=$(http_code -X POST -H 'Content-Type: application/json' "$@")
  [ "$code" = "$want" ] || fail "$name viewer login: HTTP $code (expected $want)"
  echo "$name: $code"
}
viewer_login Superset 200 "$SUPERSET/api/v1/security/login" \
  -d "{\"username\":\"viewer\",\"password\":\"$SUPERSET_VIEWER_PASSWORD\",\"provider\":\"db\"}"
viewer_login Airflow 201 "$AIRFLOW/auth/token" \
  -d "{\"username\":\"viewer\",\"password\":\"$AIRFLOW_VIEWER_PASSWORD\"}"
viewer_login MinIO 204 "$MINIO_CONSOLE/api/v1/login" \
  -d "{\"accessKey\":\"viewer\",\"secretKey\":\"$MINIO_VIEWER_PASSWORD\"}"

echo "Stack is up and healthy"
