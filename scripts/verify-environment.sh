#!/usr/bin/env bash

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

cd "$ROOT_DIR"

PASS=0
FAIL=0

check() {
    local description="$1"
    shift

    if "$@" >/dev/null 2>&1; then
        printf "PASS: %s\n" "$description"
        PASS=$((PASS + 1))
    else
        printf "FAIL: %s\n" "$description"
        FAIL=$((FAIL + 1))
    fi
}

check_health() {
    curl -fsS --max-time 20 "$1" |
        python3 -c '
import json
import sys

data = json.load(sys.stdin)
assert data["status"] == "UP"
'
}

check_worker() {
    local port="$1"
    local worker_id="$2"

    curl -fsS --max-time 10 \
        "http://127.0.0.1:${port}/api/worker/info" |
        python3 -c '
import json
import sys

data = json.load(sys.stdin)

assert data["workerId"] == sys.argv[1]
assert data["status"] == "RUNNING"
assert data["service"] == "worker"
' "$worker_id"
}

check_infrastructure() {
    curl -fsS --max-time 20 "$1" |
        python3 -c '
import json
import sys

data = json.load(sys.stdin)

for key in ["overallStatus", "postgres", "kafka", "redis"]:
    assert data[key] == "UP", f"{key}: {data[key]}"
'
}

check_container() {
    local status

    status="$(docker inspect \
        --format '{{.State.Health.Status}}' "$1")"

    [[ "$status" == "healthy" ]]
}

echo "========================================"
echo " TaskMesh Environment Verification"
echo "========================================"

echo
echo "===== Development tools ====="

check "Java installed" java -version
check "Maven Wrapper available" test -x ./mvnw
check "Node.js installed" node --version
check "npm installed" npm --version
check "Docker daemon available" docker info
check "Git repository available" git rev-parse --git-dir

echo
echo "===== Configuration ====="

check "Environment file exists" test -f .env
check "Environment file ignored by Git" git check-ignore .env
check "Docker Compose configuration valid" docker compose config --quiet

echo
echo "===== Infrastructure ====="

check "PostgreSQL container healthy" \
    check_container taskmesh-postgres

check "Kafka container healthy" \
    check_container taskmesh-kafka

check "Redis container healthy" \
    check_container taskmesh-redis

echo
echo "===== Backend ====="

check "Backend Actuator health" \
    check_health http://127.0.0.1:8093/actuator/health

check "Backend infrastructure connectivity" \
    check_infrastructure http://127.0.0.1:8093/api/system/infrastructure

echo
echo "===== Distributed workers ====="

check "Worker 1 health" \
    check_health http://127.0.0.1:8094/actuator/health

check "Worker 1 identity" \
    check_worker 8094 worker-1

check "Worker 2 health" \
    check_health http://127.0.0.1:8095/actuator/health

check "Worker 2 identity" \
    check_worker 8095 worker-2

echo
echo "===== Frontend ====="

check "Frontend HTTP connectivity" \
    curl -fsS --max-time 10 http://127.0.0.1:5183/

check "Frontend backend health proxy" \
    check_health http://127.0.0.1:5183/actuator/health

check "Frontend infrastructure proxy" \
    check_infrastructure http://127.0.0.1:5183/api/system/infrastructure

echo
echo "========================================"
echo "Passed: $PASS"
echo "Failed: $FAIL"
echo "Total:  $((PASS + FAIL))"
echo "========================================"

if [[ "$FAIL" -gt 0 ]]; then
    echo "RESULT: ENVIRONMENT VERIFICATION FAILED"
    exit 1
fi

echo "RESULT: ENVIRONMENT VERIFICATION PASSED"
