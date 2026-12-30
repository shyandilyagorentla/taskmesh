#!/usr/bin/env python3

import importlib.util
import json
import os
import secrets
import subprocess

from pathlib import Path

spec = importlib.util.spec_from_file_location(
    "runtime_benchmark",
    Path("scripts/run-distributed-workload-benchmark.py"),
)

runtime = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runtime)

api = runtime.api
db = runtime.db
count = runtime.count
require = runtime.require

output = Path(".git/phase22/final-verification")


def main():

    require(
        api.BASE_URL == "http://127.0.0.1:18093",
        "Unexpected API target",
    )

    require(
        db("SELECT current_database(), current_user;")
        == "taskmesh_benchmark|taskmesh_benchmark_user",
        "Unexpected database identity",
    )

    require(
        count("job_executions") == 221,
        "Existing execution inventory changed",
    )

    for service in ("postgres", "redis", "kafka"):

        runtime.verify_container(
            f"taskmesh-phase22-benchmark-{service}"
        )

    for port in (18093, 18094, 19094):

        runtime.available(port)

    worker_id = (
        f"benchmark-{runtime.RUN_ID}-realtime"
    )

    worker_secret = secrets.token_hex(32)

    backend = runtime.launch(
        "realtime-backend",
        runtime.BACKEND_JAR,
        {
            "TASKMESH_BACKEND_HOST": "127.0.0.1",
            "TASKMESH_BACKEND_PORT": "18093",
            "TASKMESH_DB_HOST": "127.0.0.1",
            "TASKMESH_DB_PORT": "15442",
            "TASKMESH_DB_NAME": "taskmesh_benchmark",
            "TASKMESH_DB_USER": "taskmesh_benchmark_user",
            "TASKMESH_DB_PASSWORD":
                os.environ["TASKMESH_BENCHMARK_DB_PASSWORD"],
            "TASKMESH_JWT_SECRET":
                os.environ["TASKMESH_BENCHMARK_JWT_SECRET"],
            "TASKMESH_REDIS_HOST": "127.0.0.1",
            "TASKMESH_REDIS_PORT": "16383",
            "TASKMESH_KAFKA_BOOTSTRAP_SERVERS":
                "127.0.0.1:19096",
            "TASKMESH_EXECUTION_ENABLED": "false",
            "TASKMESH_EXECUTION_DISTRIBUTED_ENABLED": "true",
            "TASKMESH_DISTRIBUTED_RUNTIME_ENABLED": "true",
            "TASKMESH_DISTRIBUTED_SCHEDULING_ENABLED": "true",
            "TASKMESH_OUTBOX_PUBLISHER_ENABLED": "true",
            "TASKMESH_OUTBOX_POLL_INTERVAL_MS": "200",
            "TASKMESH_OUTBOX_WORKER_COUNT": "2",
            "TASKMESH_LIFECYCLE_CONSUMER_ENABLED": "true",
            "TASKMESH_WORKER_PRESENCE_ENABLED": "true",
            "TASKMESH_WORKER_RECONCILIATION_ENABLED": "true",
            "TASKMESH_WORKER_PRESENCE_NAMESPACE":
                f"tm-realtime-{runtime.RUN_ID}",
            "TASKMESH_WORKER_REGISTRATION_CREDENTIALS":
                f"{worker_id}:{worker_secret}",
            "TASKMESH_SCHEDULER_ENABLED": "false",
            "TASKMESH_WORKFLOW_SCHEDULER_ENABLED": "false",
        },
        384,
    )

    runtime.wait_http(backend, 18093)

    worker = runtime.launch(
        "realtime-worker",
        runtime.WORKER_JAR,
        {
            "TASKMESH_WORKER_HOST": "127.0.0.1",
            "TASKMESH_WORKER_PORT": "18094",
            "TASKMESH_WORKER_METRICS_PORT": "19094",
            "TASKMESH_WORKER_ID": worker_id,
            "TASKMESH_WORKER_NAME": worker_id,
            "TASKMESH_WORKER_SECRET": worker_secret,
            "TASKMESH_WORKER_MAX_CONCURRENT_JOBS": "2",
            "TASKMESH_WORKER_HEARTBEAT_INTERVAL_SECONDS": "5",
            "TASKMESH_WORKER_BACKEND_URL": api.BASE_URL,
            "TASKMESH_WORKER_REGISTRATION_ENABLED": "true",
            "TASKMESH_WORKER_ASSIGNMENTS_ENABLED": "true",
            "TASKMESH_WORKER_RESULTS_ENABLED": "true",
            "TASKMESH_WORKER_PRESENCE_ENABLED": "true",
            "TASKMESH_WORKER_CLAIMS_ENABLED": "true",
            "TASKMESH_KAFKA_BOOTSTRAP_SERVERS":
                "127.0.0.1:19096",
        },
        192,
    )

    runtime.wait_http(worker, 19094)

    runtime.wait(
        "realtime worker registration",
        lambda: count(
            "workers",
            f"worker_id = '{worker_id}' "
            "AND status = 'ONLINE'",
        ) == 1,
        timeout=60,
    )

    accounts_path = (
        Path.home()
        / ".taskmesh-benchmark"
        / "phase22"
        / "accounts.json"
    )

    require(
        accounts_path.is_file(),
        "Benchmark account file missing",
    )

    accounts = json.loads(accounts_path.read_text())

    admin = (
        accounts.get("admin")
        or accounts.get("administrator")
    )

    require(
        isinstance(admin, dict)
        and "email" in admin
        and "password" in admin,
        "Administrator account configuration unavailable",
    )

    response, _ = api.request(
        "POST",
        "/api/auth/login",
        body={
            "email": admin["email"],
            "password": admin["password"],
        },
        expected_status=200,
    )

    require(
        response["user"]["role"] == "ADMIN",
        "Realtime principal is not an administrator",
    )

    print("[PASS] Administrator authenticated")

    # Pass the token privately via stdin, never via
    # the command line or a persistent evidence file.

    result = subprocess.run(
        [
            "node",
            "scripts/run-websocket-load-test.mjs",
        ],
        input=json.dumps({
            "token": response["accessToken"],
        }),
        text=True,
        stdout=subprocess.PIPE,
        timeout=180,
    )

    require(
        result.returncode == 0,
        "WebSocket load verification failed",
    )

    summary = json.loads(result.stdout)

    require(
        summary["passed"] is True,
        "Realtime acceptance not established",
    )

    require(
        [
            profile["connectedSessions"]
            for profile in summary["profiles"]
        ] == [5, 10, 20],
        "Unexpected WebSocket profile inventory",
    )

    require(
        count("job_executions") == 221,
        "Execution inventory changed during realtime test",
    )

    require(
        count(
            "execution_leases",
            "status = 'ACTIVE' OR released_at IS NULL",
        ) == 0,
        "Unexpected active lease",
    )

    summary["originalExecutionsPreserved"] = 221

    api.write_json(
        output / "websocket-load-summary.json",
        summary,
    )

    print(json.dumps(summary, indent=2))

    print("[PASS] WebSocket load verification completed")


if __name__ == "__main__":

    try:
        main()

    finally:

        for process in reversed(runtime.children):
            runtime.stop_child(process)
