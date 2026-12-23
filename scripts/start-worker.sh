#!/usr/bin/env bash

set -euo pipefail

cd "$(dirname "$0")/.."

if [[ $# -ne 1 ]]; then
    echo "Usage: scripts/start-worker.sh worker-1|worker-2"
    exit 1
fi

case "$1" in

    worker-1)
        export TASKMESH_WORKER_ID="worker-1"
        export TASKMESH_WORKER_NAME="TaskMesh Worker 1"
        export TASKMESH_WORKER_PORT=8094
        ;;

    worker-2)
        export TASKMESH_WORKER_ID="worker-2"
        export TASKMESH_WORKER_NAME="TaskMesh Worker 2"
        export TASKMESH_WORKER_PORT=8095
        ;;

    *)
        echo "Invalid worker identity"
        exit 1
        ;;

esac

: "${TASKMESH_WORKER_SECRET:?Worker credential must be configured}"

if [[ ! "$TASKMESH_WORKER_SECRET" =~ ^[a-f0-9]{64}$ ]]; then
    echo "Invalid worker credential format"
    exit 1
fi

export TASKMESH_WORKER_REGISTRATION_ENABLED=true

export TASKMESH_WORKER_BACKEND_URL="${TASKMESH_WORKER_BACKEND_URL:-http://127.0.0.1:8093}"

export TASKMESH_WORKER_MAX_CONCURRENT_JOBS="${TASKMESH_WORKER_MAX_CONCURRENT_JOBS:-2}"

export TASKMESH_WORKER_HEARTBEAT_INTERVAL_SECONDS="${TASKMESH_WORKER_HEARTBEAT_INTERVAL_SECONDS:-10}"

export TASKMESH_WORKER_HOSTNAME="${TASKMESH_WORKER_HOSTNAME:-localhost}"

JAR="worker/target/taskmesh-worker-0.0.1-SNAPSHOT.jar"

if [[ ! -f "$JAR" ]]; then
    echo "Worker JAR not found. Build the worker module first."
    exit 1
fi

echo "Starting worker: $TASKMESH_WORKER_ID"
echo "Worker port: $TASKMESH_WORKER_PORT"
echo "Maximum concurrent jobs: $TASKMESH_WORKER_MAX_CONCURRENT_JOBS"

exec java -Xms32m -Xmx192m -jar "$JAR"
