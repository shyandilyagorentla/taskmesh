#!/usr/bin/env bash

set -euo pipefail

cd "$(dirname "$0")/.."

source .git/taskmesh-assignment-live.env

case "${1:-}" in

    1)
        WORKER_ID="$LIVE_WORKER_1"
        WORKER_SECRET="$LIVE_SECRET_1"
        WORKER_PORT=8094
        ;;

    2)
        WORKER_ID="$LIVE_WORKER_2"
        WORKER_SECRET="$LIVE_SECRET_2"
        WORKER_PORT=8095
        ;;

    *)
        echo "Usage: $0 1|2"
        exit 1
        ;;

esac

export TASKMESH_WORKER_SECRET="$WORKER_SECRET"

unset WORKER_SECRET LIVE_SECRET_1 LIVE_SECRET_2

if [[ -n "${2:-}" ]]; then
    export TASKMESH_WORKER_PREVIOUS_INSTANCE_ID="$2"
else
    unset TASKMESH_WORKER_PREVIOUS_INSTANCE_ID
fi

exec java -Xms32m -Xmx192m \
  -jar worker/target/taskmesh-worker-0.0.1-SNAPSHOT.jar \
  --server.address=127.0.0.1 \
  --server.port="$WORKER_PORT" \
  --taskmesh.worker.id="$WORKER_ID" \
  --taskmesh.worker.name="$WORKER_ID" \
  --taskmesh.worker.max-concurrent-jobs=2 \
  --taskmesh.worker.heartbeat-interval-seconds=10 \
  --taskmesh.worker.registration.enabled=true \
  --taskmesh.worker.registration.backend-url=http://127.0.0.1:8093 \
  --taskmesh.worker.assignments.enabled=true \
  --spring.kafka.bootstrap-servers=127.0.0.1:19095 \
  --spring.kafka.consumer.key-deserializer=org.apache.kafka.common.serialization.StringDeserializer \
  --spring.kafka.consumer.value-deserializer=org.apache.kafka.common.serialization.StringDeserializer
