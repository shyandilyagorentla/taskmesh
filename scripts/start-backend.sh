#!/usr/bin/env bash

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

cd "$ROOT_DIR"

if [[ ! -f .env ]]; then
    echo "ERROR: Missing .env configuration"
    exit 1
fi

set -a
source .env
set +a

: "${TASKMESH_DB_PASSWORD:?Database password required}"

JAR="backend/target/taskmesh-backend-0.0.1-SNAPSHOT.jar"

if [[ ! -f "$JAR" ]]; then
    echo "ERROR: Backend JAR not found"
    echo "Build the backend before starting it."
    exit 1
fi

echo "Starting TaskMesh backend..."

exec java \
    -Xms64m \
    -Xmx384m \
    -jar "$JAR"
