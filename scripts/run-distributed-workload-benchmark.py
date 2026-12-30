#!/usr/bin/env python3

"""Isolated distributed execution and recovery benchmarks."""

import hashlib
import importlib.util
import json
import os
import secrets
import signal
import subprocess
import time
import uuid

from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.request import build_opener, ProxyHandler

ROOT = Path.cwd()
EVIDENCE = ROOT / ".git/phase22"

RUN_ID = uuid.uuid4().hex[:12]
OUTPUT = EVIDENCE / "consolidated" / RUN_ID
OUTPUT.mkdir(parents=True, exist_ok=False)

BACKEND_JAR = ROOT / (
    "backend/target/taskmesh-backend-0.0.1-SNAPSHOT.jar"
)

WORKER_JAR = ROOT / (
    "worker/target/taskmesh-worker-0.0.1-SNAPSHOT.jar"
)

KAFKA = "taskmesh-phase22-benchmark-kafka"

PID_FILE = EVIDENCE / "benchmark-backend.pid"

spec = importlib.util.spec_from_file_location(
    "benchmark_api",
    ROOT / "scripts/run-authenticated-api-benchmark.py",
)

api = importlib.util.module_from_spec(spec)
spec.loader.exec_module(api)

children = []

report = {
    "schemaVersion": 1,
    "startedAt": api.utc_now(),
    "runId": RUN_ID,
    "stages": {},
}


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def cmd(args, timeout=30):
    return subprocess.run(
        args,
        check=True,
        capture_output=True,
        text=True,
        timeout=timeout,
    ).stdout.strip()


def db(sql):
    return api.database(sql)


def count(table, condition="TRUE"):
    return int(db(
        f"SELECT count(*) FROM {table} WHERE {condition};"
    ))


def checkpoint(name, **details):
    report["stages"][name] = {
        "passed": True,
        "verifiedAt": api.utc_now(),
        **details,
    }

    api.write_json(
        OUTPUT / "consolidated-summary.json",
        report,
    )

    print(f"\n[PASS] {name}", flush=True)
    print(json.dumps(details, indent=2), flush=True)


def wait(label, probe, timeout=180):
    deadline = time.monotonic() + timeout
    last = 0

    while time.monotonic() < deadline:
        result = probe()

        if result:
            return result

        now = time.monotonic()

        if now - last >= 5:
            print(f"Waiting: {label}", flush=True)
            last = now

        time.sleep(1)

    raise RuntimeError(f"Timeout: {label}")


def container_health(name):
    return cmd([
        "docker", "inspect",
        "--format", "{{.State.Health.Status}}",
        name,
    ]) == "healthy"


def verify_container(name):
    project = cmd([
        "docker", "inspect",
        "--format",
        '{{index .Config.Labels "com.docker.compose.project"}}',
        name,
    ])

    require(
        project == "taskmesh-phase22-benchmark",
        f"Unexpected Docker project: {name}",
    )

    require(
        container_health(name),
        f"Container unhealthy: {name}",
    )


def verify_binding(pid, port):
    binding = cmd([
        "lsof", "-nP", "-a", "-p", str(pid),
        f"-iTCP:{port}", "-sTCP:LISTEN",
    ])

    require(
        f"127.0.0.1:{port}" in binding,
        "Unexpected process binding",
    )


def available(port):
    result = subprocess.run(
        ["lsof", "-nP", f"-iTCP:{port}", "-sTCP:LISTEN"],
        capture_output=True,
        text=True,
    )

    require(
        result.returncode == 1 and not result.stdout.strip(),
        f"Port occupied: {port}",
    )


def launch(name, jar, settings, heap):
    environment = {
        "PATH": os.environ["PATH"],
        "HOME": os.environ["HOME"],
        "LANG": "en_US.UTF-8",
        **settings,
    }

    with (OUTPUT / f"{name}.log").open("wb") as log:
        process = subprocess.Popen(
            [
                "java",
                "-Xms64m",
                f"-Xmx{heap}m",
                "-jar",
                str(jar),
                "--spring.profiles.active=observability",
                "--spring.config.location=classpath:/",
            ],
            env=environment,
            stdin=subprocess.DEVNULL,
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )

    children.append(process)

    print(f"[STARTED] {name}: PID {process.pid}")

    return process


def stop_child(process):
    if process.poll() is not None:
        return

    process.terminate()

    try:
        process.wait(timeout=45)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait(timeout=10)


def wait_http(process, port):
    opener = build_opener(ProxyHandler({}))

    def probe():
        require(
            process.poll() is None,
            f"Process {process.pid} exited",
        )

        try:
            with opener.open(
                f"http://127.0.0.1:{port}/actuator/health",
                timeout=5,
            ) as response:
                return json.load(response)["status"] == "UP"
        except Exception:
            return False

    wait(f"health on port {port}", probe, 90)

    verify_binding(process.pid, port)


def request(method, path, token, body=None, status=200):
    result, _ = api.request(
        method,
        path,
        body=body,
        token=token,
        expected_status=status,
    )

    return result


def execution_ids_sql(ids):
    return ",".join(
        "'" + str(uuid.UUID(value)) + "'::uuid"
        for value in ids
    )


def rows_for(ids):
    identifiers = execution_ids_sql(ids)

    return json.loads(db(f"""
        SELECT COALESCE(
            json_agg(
                json_build_object(
                    'executionId', execution_id,
                    'rowId', id,
                    'jobId', job_id,
                    'status', status,
                    'engine', execution_engine,
                    'attemptCount', attempt_count,
                    'startedAt', started_at,
                    'completedAt', completed_at,
                    'resultPresent', result_payload IS NOT NULL
                )
            ),
            '[]'::json
        )
        FROM job_executions
        WHERE execution_id IN ({identifiers});
    """))


def submit(token, job_ids):
    started = time.perf_counter()

    def one(job_id):
        result = request(
            "POST",
            f"/api/jobs/{job_id}/executions",
            token,
            status=201,
        )

        require(
            result["jobId"] == job_id,
            "Execution identity mismatch",
        )

        execution_id = str(uuid.UUID(result["executionId"]))

        api.write_json(
            OUTPUT / f"submitted-{execution_id}.json",
            result,
        )

        return execution_id

    with ThreadPoolExecutor(max_workers=5) as pool:
        ids = list(pool.map(one, job_ids))

    require(
        len(ids) == len(set(ids)) == len(job_ids),
        "Duplicate execution identifiers",
    )

    elapsed = time.perf_counter() - started

    print(
        f"Submitted {len(ids)} executions "
        f"at {len(ids)/elapsed:.2f}/s"
    )

    return ids


def finish(ids, expected="SUCCEEDED", timeout=300, attempts=1):
    previous = None

    def probe():
        nonlocal previous

        rows = rows_for(ids)

        require(
            len(rows) == len(ids),
            "Missing execution records",
        )

        statuses = dict(Counter(
            row["status"] for row in rows
        ))

        if statuses != previous:
            print("Execution progress:", statuses, flush=True)
            previous = statuses

        if expected == "SUCCEEDED":
            require(
                not any(
                    row["status"] in {"DEAD_LETTER", "CANCELLED"}
                    for row in rows
                ),
                f"Unexpected terminal status: {statuses}",
            )

        return rows if all(
            row["status"] == expected for row in rows
        ) else None

    rows = wait(
        f"{len(ids)} executions reaching {expected}",
        probe,
        timeout,
    )

    require(
        all(
            row["engine"] == "DISTRIBUTED"
            and row["attemptCount"] == attempts
            for row in rows
        ),
        "Execution ownership or attempt count mismatch",
    )

    if expected == "SUCCEEDED":
        require(
            all(row["resultPresent"] for row in rows),
            "Successful execution result missing",
        )

    row_ids = ",".join(
        str(int(row["rowId"])) for row in rows
    )

    records = json.loads(db(f"""
        SELECT COALESCE(
            json_agg(
                json_build_object(
                    'executionRowId', execution_id,
                    'workerId', worker_id,
                    'status', status,
                    'attemptNumber', attempt_number
                )
            ),
            '[]'::json
        )
        FROM execution_attempts
        WHERE execution_id IN ({row_ids});
    """))

    require(
        len(records) == len(rows) * attempts,
        "Persisted attempt inventory mismatch",
    )

    grouped = Counter(
        record["executionRowId"] for record in records
    )

    require(
        all(
            grouped[row["rowId"]] == attempts
            for row in rows
        ),
        "Per-execution attempt inventory mismatch",
    )

    if expected == "SUCCEEDED":
        require(
            all(
                record["status"] == "SUCCEEDED"
                for record in records
            ),
            "Attempt outcome mismatch",
        )

    require(
        count(
            "execution_leases",
            f"execution_id IN ({row_ids}) "
            "AND (status = 'ACTIVE' OR released_at IS NULL)",
        ) == 0,
        "Unreleased execution leases remain",
    )

    require(
        count(
            "execution_leases",
            f"execution_id IN ({row_ids}) "
            "AND status = 'RELEASED' "
            "AND released_at IS NOT NULL",
        ) == len(rows),
        "Released execution lease inventory mismatch",
    )

    return rows, records


def parse_time(value):
    return datetime.fromisoformat(
        value.replace("Z", "+00:00")
    )


def timing(rows):
    starts = [
        parse_time(row["startedAt"]) for row in rows
    ]

    ends = [
        parse_time(row["completedAt"]) for row in rows
    ]

    duration = (max(ends) - min(starts)).total_seconds()

    require(duration > 0, "Invalid timing window")

    latencies = [
        (end - start).total_seconds() * 1000
        for start, end in zip(starts, ends)
    ]

    return {
        "executionWindowSeconds": round(duration, 3),
        "completionThroughputPerSecond":
            round(len(rows) / duration, 3),
        "durationP95Milliseconds":
            round(api.percentile(latencies, 95), 3),
        "durationP99Milliseconds":
            round(api.percentile(latencies, 99), 3),
    }


def main():
    print("===== VERIFY ISOLATION =====")

    require(
        db("SELECT current_database(), current_user;")
        == "taskmesh_benchmark|taskmesh_benchmark_user",
        "Unexpected database identity",
    )

    for service in ("postgres", "redis", "kafka"):
        verify_container(
            f"taskmesh-phase22-benchmark-{service}"
        )

    require(
        BACKEND_JAR.is_file() and WORKER_JAR.is_file(),
        "Application JAR missing",
    )

    for port in (18094, 18095, 19094, 19097):
        available(port)

    require(
        count("jobs") == 100,
        "Unexpected job inventory",
    )

    require(
        count("job_executions") == 200,
        "Expected exactly 200 completed executions",
    )

    require(
        count(
            "job_executions",
            "execution_engine = 'LOCAL' "
            "AND status = 'SUCCEEDED' "
            "AND attempt_count = 1",
        ) == 100,
        "Original local workload changed",
    )

    require(
        count(
            "job_executions",
            "execution_engine = 'DISTRIBUTED' "
            "AND status = 'SUCCEEDED' "
            "AND attempt_count = 1",
        ) == 100,
        "Original distributed workload changed",
    )

    previous_run = (
        EVIDENCE / "consolidated" / "778f65df3254"
    )

    submitted = [
        json.loads(path.read_text())
        for path in previous_run.glob("submitted-*.json")
    ]

    existing_execution_ids = sorted(
        str(uuid.UUID(item["executionId"]))
        for item in submitted
    )

    require(
        len(existing_execution_ids)
        == len(set(existing_execution_ids))
        == 100,
        "Original distributed submission evidence mismatch",
    )

    persisted_ids = sorted(
        db(
            "SELECT execution_id FROM job_executions "
            "WHERE execution_engine = 'DISTRIBUTED' "
            "AND status = 'SUCCEEDED';"
        ).splitlines()
    )

    require(
        persisted_ids == existing_execution_ids,
        "Completed execution identities differ",
    )

    require(
        count("execution_attempts") == 100,
        "Unexpected distributed attempt inventory",
    )

    require(
        count(
            "execution_leases",
            "status = 'RELEASED' "
            "AND released_at IS NOT NULL",
        ) == 100,
        "Released lease inventory mismatch",
    )

    require(
        count(
            "execution_leases",
            "status = 'ACTIVE' OR released_at IS NULL",
        ) == 0,
        "Active leases remain",
    )

    require(
        count("worker_result_inbox") == 100
        and count(
            "worker_result_inbox",
            "status = 'APPLIED'",
        ) == 100,
        "Worker result reconciliation failed",
    )

    require(
        count("job_schedules") == 1,
        "Expected one existing benchmark schedule",
    )

    require(
        count(
            "job_schedules",
            "status = 'PAUSED' AND total_runs = 0",
        ) == 1,
        "Existing schedule is not safely recoverable",
    )

    require(
        count(
            "job_executions",
            "schedule_id IS NOT NULL",
        ) == 0,
        "Scheduled execution already exists",
    )

    for table in (
        "execution_dead_letters",
        "workflow_runs",
        "job_dependencies",
    ):
        require(
            count(table) == 0,
            f"Unexpected existing records: {table}",
        )

    require(
        count("workers") == 6,
        "Unexpected historical worker inventory",
    )

    recovered_distributed = json.loads(
        (
            EVIDENCE
            / "consolidated"
            / "7905e39d6e14"
            / "recovered-distributed-summary.json"
        ).read_text()
    )

    require(
        recovered_distributed["successful"] == 100
        and recovered_distributed["persistedAttempts"] == 100
        and recovered_distributed["resultPayloadsVerified"] == 100
        and recovered_distributed["duplicateSubmissions"] == 0,
        "Recovered distributed benchmark evidence mismatch",
    )

    verified_rows, verified_attempts = finish(
        existing_execution_ids,
        timeout=10,
    )

    require(
        len(verified_rows) == 100
        and len(verified_attempts) == 100,
        "Existing distributed execution verification failed",
    )

    recovered_distributed.update({
        "leaseVerificationPending": False,
        "releasedLeaseRecords": 100,
        "activeLeases": 0,
        "appliedWorkerResults": 100,
        "databaseIntegrityVerified": True,
    })

    api.write_json(
        OUTPUT / "verified-distributed-summary.json",
        recovered_distributed,
    )

    print(
        "[PASS] Both completed workloads preserved; "
        "no additional benchmark submissions required"
    )

    recovered_files = list(
        (EVIDENCE / "local-execution").glob(
            "*/recovered-local-summary.json"
        )
    )

    require(
        len(recovered_files) == 1,
        "Recovered local evidence missing or ambiguous",
    )

    local = json.loads(
        recovered_files[0].read_text()
    )

    require(
        local["successful"] == 100
        and local["apiReportedAttempts"] == 100,
        "Local evidence mismatch",
    )

    samples = local["sampleResults"]

    require(
        samples["CHECKSUM"]["checksum"]
        == hashlib.sha256(b"TaskMesh benchmark").hexdigest(),
        "Incorrect checksum sample",
    )

    require(
        samples["DATA_PROCESSING"]["result"] == 15
        and samples["REPORT_GENERATION"]["statistics"]["sum"] == 150
        and samples["BATCH_PROCESSING"]["results"]
            == ["TASKMESH", "BENCHMARK"]
        and samples["SIMULATION"]["processed"] is True
        and samples["HEALTH_CHECK"]["status"] == "UP",
        "Local result sample mismatch",
    )

    local.update({
        "databaseAttemptVerificationPending": False,
        "databaseIntegrityVerified": True,
        "logicalLocalAttempts": 100,
        "distributedAttemptRows": 0,
        "sampleComputationsVerified": True,
    })

    api.write_json(
        OUTPUT / "verified-local-summary.json",
        local,
    )

    checkpoint(
        "localExecutionReconciliation",
        successful=100,
        logicalAttempts=100,
        distributedAttemptRows=0,
    )

    print("\n===== START DISTRIBUTED RUNTIME =====")

    available(18093)

    print(
        "[PASS] Previous backend already stopped; "
        "safe recovery startup"
    )

    worker_ids = [
        f"benchmark-{RUN_ID}-worker-{i}"
        for i in (1, 2)
    ]

    current_worker_filter = (
        "worker_id IN ("
        + ",".join(
            "'" + worker_id + "'"
            for worker_id in worker_ids
        )
        + ")"
    )

    worker_secrets = [
        secrets.token_hex(32) for _ in worker_ids
    ]

    credentials = ",".join(
        f"{worker_id}:{secret}"
        for worker_id, secret in zip(
            worker_ids, worker_secrets
        )
    )

    settings = {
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
        "TASKMESH_KAFKA_BOOTSTRAP_SERVERS": "127.0.0.1:19096",
        "TASKMESH_EXECUTION_ENABLED": "false",
        "TASKMESH_EXECUTION_DISTRIBUTED_ENABLED": "true",
        "TASKMESH_DISTRIBUTED_RUNTIME_ENABLED": "true",
        "TASKMESH_DISTRIBUTED_SCHEDULING_ENABLED": "true",
        "TASKMESH_OUTBOX_PUBLISHER_ENABLED": "true",
        "TASKMESH_OUTBOX_POLL_INTERVAL_MS": "200",
        "TASKMESH_OUTBOX_WORKER_COUNT": "2",
        "TASKMESH_OUTBOX_BATCH_SIZE": "25",
        "TASKMESH_LIFECYCLE_CONSUMER_ENABLED": "true",
        "TASKMESH_WORKER_PRESENCE_ENABLED": "true",
        "TASKMESH_WORKER_RECONCILIATION_ENABLED": "true",
        "TASKMESH_WORKER_PRESENCE_NAMESPACE":
            f"tm-benchmark-{RUN_ID}",
        "TASKMESH_WORKER_REGISTRATION_CREDENTIALS": credentials,
        "TASKMESH_SCHEDULER_ENABLED": "true",
        "TASKMESH_WORKFLOW_SCHEDULER_ENABLED": "true",
        "TASKMESH_SECURITY_RATE_LIMIT_NAMESPACE":
            "taskmesh:benchmark:auth:rate",
    }

    available(18093)

    backend = launch(
        "distributed-backend",
        BACKEND_JAR,
        settings,
        384,
    )

    PID_FILE.write_text(str(backend.pid) + "\n")

    wait_http(backend, 18093)

    print("\n===== DRAIN EXISTING OUTBOX BACKLOG =====")

    drain_started = time.monotonic()
    last_backlog = None

    initial_pending = count(
        "outbox_events",
        "status NOT IN ('PUBLISHED','SUPPRESSED')",
    )

    def backlog_drained():

        nonlocal last_backlog

        require(
            backend.poll() is None,
            "Backend exited during backlog recovery",
        )

        pending = count(
            "outbox_events",
            "status NOT IN ('PUBLISHED','SUPPRESSED')",
        )

        open_intents = count(
            "execution_assignment_intents",
            "status = 'OPEN'",
        )

        failed = count(
            "outbox_events",
            "status = 'FAILED'",
        )

        require(
            failed == 0,
            "Outbox contains failed publications",
        )

        state = (pending, open_intents)

        if state != last_backlog:

            print(
                f"Outbox pending: {pending} | "
                f"Open assignment intents: {open_intents}",
                flush=True,
            )

            last_backlog = state

        return pending == 0 and open_intents == 0

    wait(
        "historical outbox and assignment recovery",
        backlog_drained,
        timeout=240,
    )

    require(
        count("job_executions") == 200,
        "Execution inventory changed during backlog recovery",
    )

    require(
        count("execution_attempts") == 100,
        "Completed attempt inventory changed during startup",
    )

    drain_summary = {
        "initialPendingRecords": initial_pending,
        "remainingPendingRecords": 0,
        "remainingOpenAssignmentIntents": 0,
        "pollIntervalMilliseconds": 200,
        "elapsedSeconds": round(
            time.monotonic() - drain_started, 3
        ),
    }

    api.write_json(
        OUTPUT / "outbox-backlog-recovery.json",
        drain_summary,
    )

    print("[PASS] Historical outbox backlog drained")
    print(json.dumps(drain_summary, indent=2))

    workers = []

    for index, (port, metrics) in enumerate(
        ((18094, 19094), (18095, 19097))
    ):
        worker = launch(
            f"worker-{index + 1}",
            WORKER_JAR,
            {
                "TASKMESH_WORKER_HOST": "127.0.0.1",
                "TASKMESH_WORKER_PORT": str(port),
                "TASKMESH_WORKER_METRICS_PORT": str(metrics),
                "TASKMESH_WORKER_ID": worker_ids[index],
                "TASKMESH_WORKER_NAME": worker_ids[index],
                "TASKMESH_WORKER_SECRET": worker_secrets[index],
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

        workers.append(worker)
        wait_http(worker, metrics)

    wait(
        "two ONLINE workers",
        lambda: count(
            "workers",
            "status = 'ONLINE' AND " + current_worker_filter
        ) == 2,
        120,
    )

    checkpoint(
        "distributedStartup",
        workersOnline=2,
        workerIds=worker_ids,
    )

    token, operator_id = api.authenticate()

    jobs = []

    for page in range(5):
        result = request(
            "GET",
            f"/api/jobs?page={page}&size=20",
            token,
        )

        jobs.extend(result["content"])

    require(
        len(jobs) == len({job["id"] for job in jobs}) == 100,
        "Unexpected API job inventory",
    )

    require(
        all(
            job["status"] == "ACTIVE"
            and job["createdBy"] == operator_id
            for job in jobs
        ),
        "Unexpected job status or ownership",
    )

    job_ids = sorted(job["id"] for job in jobs)

    print("\n===== DISTRIBUTED EXECUTION BENCHMARK =====")

    print(
        "[PASS] Distributed execution workload "
        "already completed and verified"
    )

    require(
        count("job_executions") == 200,
        "Existing execution inventory changed",
    )

    checkpoint(
        "distributedExecution",
        successful=100,
        attempts=100,
        activeLeases=0,
        releasedLeases=100,
        additionalSubmissions=0,
        recoveredFromExistingQueue=True,
        workerDistribution=(
            recovered_distributed["workerDistribution"]
        ),
        executionWindowSeconds=(
            recovered_distributed[
                "engineMeasurementWindowSeconds"
            ]
        ),
        completionThroughputPerSecond=(
            recovered_distributed[
                "completionThroughputPerSecond"
            ]
        ),
    )

    print("\n===== AUTOMATIC SCHEDULING =====")

    schedule_id = int(
        db("SELECT id FROM job_schedules;")
    )

    schedule = request(
        "GET",
        f"/api/schedules/{schedule_id}",
        token,
    )

    require(
        schedule["id"] == schedule_id
        and schedule["jobId"] == job_ids[0]
        and schedule["scheduleType"] == "ONE_TIME"
        and schedule["status"] == "PAUSED"
        and schedule["totalRuns"] == 0
        and schedule["maxRuns"] == 1,
        "Existing schedule does not match benchmark",
    )

    api.write_json(
        OUTPUT / "schedule-before-recovery.json",
        schedule,
    )

    print(
        f"[PASS] Reusing schedule {schedule_id}; "
        "no duplicate schedule created"
    )

    start_at = (
        datetime.now(timezone.utc)
        + timedelta(seconds=30)
    ).isoformat()

    schedule = request(
        "PUT",
        f"/api/schedules/{schedule_id}",
        token,
        {
            "configuration": {
                "scheduleType": "ONE_TIME",
                "cronExpression": None,
                "intervalSeconds": None,
                "timezone": "UTC",
                "startAt": start_at,
                "endAt": None,
                "maxRuns": 1,
            },
            "expectedVersion": schedule["version"],
        },
    )

    require(
        schedule["id"] == schedule_id
        and schedule["totalRuns"] == 0,
        "Schedule update identity mismatch",
    )

    print(
        "[PASS] Schedule start time updated:",
        schedule["startAt"],
    )

    if schedule["status"] == "PAUSED":

        schedule = request(
            "POST",
            f"/api/schedules/{schedule_id}/resume",
            token,
            {
                "expectedVersion": schedule["version"]
            },
        )

    require(
        schedule["status"] == "ACTIVE",
        f"Schedule activation failed: {schedule['status']}",
    )

    require(
        schedule["nextRunAt"] is not None,
        "Active schedule has no next execution time",
    )

    require(
        parse_time(schedule["nextRunAt"])
        > datetime.now(timezone.utc),
        "Schedule next execution time is not in the future",
    )

    api.write_json(
        OUTPUT / "activated-schedule.json",
        schedule,
    )

    print("[PASS] Schedule is ACTIVE")
    print("Schedule ID:", schedule_id)
    print("Next execution:", schedule["nextRunAt"])

    def scheduled_ids():
        ids = db(f"""
            SELECT execution_id
            FROM job_executions
            WHERE schedule_id = {schedule_id};
        """).splitlines()

        require(
            len(ids) <= 1,
            "Duplicate scheduled execution",
        )

        return ids

    ids = wait(
        "scheduled execution",
        scheduled_ids,
        90,
    )

    finish(ids)

    def schedule_completed():
        result = request(
            "GET",
            f"/api/schedules/{schedule_id}",
            token,
        )

        return result if (
            result["status"] == "COMPLETED"
            and result["totalRuns"] == 1
        ) else None

    completed_schedule = wait(
        "schedule completion",
        schedule_completed,
        60,
    )

    require(
        count("job_schedules") == 1,
        "Duplicate schedule detected",
    )

    require(
        count(
            "job_executions",
            f"schedule_id = {schedule_id}",
        ) == 1,
        "Incorrect scheduled execution count",
    )

    require(
        count("job_executions") == 201,
        "Unexpected post-scheduling execution inventory",
    )

    api.write_json(
        OUTPUT / "completed-schedule.json",
        completed_schedule,
    )

    checkpoint(
        "automaticScheduling",
        successful=1,
        scheduleId=schedule_id,
        existingScheduleReused=True,
        duplicateSchedules=0,
        totalRuns=1,
    )

    print("\n===== DEPENDENCY WORKFLOW =====")

    first, second, third = job_ids[1:4]

    before = int(db(
        "SELECT COALESCE(max(id), 0) FROM job_executions;"
    ))

    for child, parent in (
        (second, first),
        (third, second),
    ):
        request(
            "POST",
            "/api/dependencies",
            token,
            {
                "jobId": child,
                "dependsOnJobId": parent,
                "dependencyType": "ON_SUCCESS",
                "enabled": True,
            },
            201,
        )

    configuration = {
        "targetJobId": third,
        "requestId": str(uuid.uuid4()),
    }

    workflow = request(
        "POST",
        "/api/workflows",
        token,
        configuration,
        201,
    )

    workflow_id = str(uuid.UUID(workflow["workflowId"]))

    duplicate = request(
        "POST",
        "/api/workflows",
        token,
        configuration,
    )

    require(
        duplicate["workflowId"] == workflow_id,
        "Workflow idempotency failed",
    )

    def workflow_completed():
        result = request(
            "GET",
            f"/api/workflows/{workflow_id}",
            token,
        )

        require(
            result["status"] not in {"FAILED", "CANCELLED"},
            "Workflow failed",
        )

        return result if result["status"] == "SUCCEEDED" else None

    wait(
        "workflow completion",
        workflow_completed,
        180,
    )

    ids = db(f"""
        SELECT execution_id
        FROM job_executions
        WHERE id > {before}
          AND job_id IN ({first},{second},{third});
    """).splitlines()

    require(
        len(ids) == 3,
        "Incorrect workflow execution count",
    )

    rows, _ = finish(ids)

    indexed = {
        row["jobId"]: row for row in rows
    }

    for parent, child in (
        (first, second),
        (second, third),
    ):
        require(
            parse_time(indexed[parent]["completedAt"])
            <= parse_time(indexed[child]["startedAt"]),
            "Workflow dependency ordering violated",
        )

    graph = request(
        "GET",
        f"/api/workflows/{workflow_id}/graph",
        token,
    )

    api.write_json(
        OUTPUT / "workflow-graph.json",
        graph,
    )

    checkpoint(
        "dependencyWorkflow",
        successfulNodes=3,
        workflowId=workflow_id,
        idempotencyVerified=True,
        orderingVerified=True,
    )

    print("\n===== REDUCED WORKER CAPACITY =====")

    stop_child(workers[0])

    wait(
        "one remaining ONLINE worker",
        lambda: count(
            "workers",
            "status = 'ONLINE' AND " + current_worker_filter
        ) == 1,
        120,
    )

    rows, attempts = finish(
        submit(token, job_ids[4:14])
    )

    require(
        len({
            record["workerId"] for record in attempts
        }) == 1,
        "Incorrect reduced-capacity worker distribution",
    )

    checkpoint(
        "reducedWorkerCapacity",
        successful=10,
        workersRemaining=1,
        **timing(rows),
    )

    print("\n===== KAFKA OUTAGE AND RECOVERY =====")

    verify_container(KAFKA)

    outage_started = time.monotonic()

    try:
        cmd(
            ["docker", "stop", "--time", "10", KAFKA],
            timeout=30,
        )

        require(
            cmd([
                "docker", "inspect", "--format",
                "{{.State.Running}}", KAFKA,
            ]) == "false",
            "Benchmark Kafka did not stop",
        )

        ids = submit(token, job_ids[14:19])

        require(
            len(rows_for(ids)) == 5,
            "Missing durable execution submissions",
        )

        time.sleep(10)

        api.write_json(
            OUTPUT / "kafka-outage-state.json",
            rows_for(ids),
        )

    finally:
        cmd(
            ["docker", "start", KAFKA],
            timeout=30,
        )

        wait(
            "benchmark Kafka recovery",
            lambda: container_health(KAFKA),
            120,
        )

    rows, _ = finish(ids, timeout=360)

    checkpoint(
        "kafkaOutageRecovery",
        successful=5,
        lostExecutions=0,
        recoveryWindowSeconds=round(
            time.monotonic() - outage_started, 3
        ),
    )

    print("\n===== RETRY AND DEAD LETTER =====")

    job = request(
        "POST",
        "/api/jobs",
        token,
        {
            "name": f"benchmark-{RUN_ID}-retry",
            "description": "Controlled recovery test",
            "jobType": "SIMULATION",
            "priority": "NORMAL",
            "payload": {
                "durationMs": 100,
                "failureMode": "TRANSIENT",
            },
            "timeoutSeconds": 30,
            "maxRetries": 1,
            "retryDelaySeconds": 1,
        },
        201,
    )

    activated = request(
        "POST",
        f"/api/jobs/{job['id']}/activate",
        token,
        {"expectedVersion": job["version"]},
    )

    require(
        activated["status"] == "ACTIVE",
        "Recovery job activation failed",
    )

    ids = submit(token, [job["id"]])

    rows, attempts = finish(
        ids,
        expected="DEAD_LETTER",
        timeout=180,
        attempts=2,
    )

    require(
        count("execution_dead_letters") == 1,
        "Unexpected dead-letter inventory",
    )

    checkpoint(
        "retryAndDeadLetter",
        executionId=ids[0],
        attempts=len(attempts),
        expectedDeadLetters=1,
    )

    print("\n===== FINAL DATABASE INTEGRITY =====")

    require(
        count(
            "job_executions",
            "execution_engine = 'LOCAL' "
            "AND status = 'SUCCEEDED'",
        ) == 100,
        "Original local outcomes changed",
    )

    require(
        count(
            "job_executions",
            "execution_engine = 'DISTRIBUTED' "
            "AND status = 'SUCCEEDED'",
        ) == 119,
        "Distributed success inventory mismatch",
    )

    require(
        count("job_executions") == 220,
        "Unexpected total executions",
    )

    require(
        count(
            "execution_leases",
            "status = 'ACTIVE' OR released_at IS NULL",
        ) == 0,
        "Unreleased execution leases remain",
    )

    require(
        count(
            "execution_attempts",
            "status = 'RUNNING'",
        ) == 0,
        "Running attempts remain",
    )

    require(
        count(
            "job_executions",
            "status NOT IN ('SUCCEEDED','DEAD_LETTER')",
        ) == 0,
        "Unexpected nonterminal or cancelled executions",
    )

    wait(
        "final outbox publication",
        lambda: count(
            "outbox_events",
            "status NOT IN ('PUBLISHED','SUPPRESSED')",
        ) == 0,
        timeout=180,
    )

    require(
        count(
            "workers",
            current_worker_filter + " AND active_jobs <> 0",
        ) == 0,
        "Current worker capacity was not released",
    )

    require(
        count(
            "worker_result_inbox",
            "status = 'PENDING'",
        ) == 0,
        "Unapplied worker result reports remain",
    )

    api.health()

    checkpoint(
        "finalRuntimeIntegrity",
        totalExecutions=220,
        successfulExecutions=219,
        intentionalDeadLetters=1,
        activeLeases=0,
    )

    require(
        len(report["stages"]) == 9,
        "Missing acceptance stages",
    )

    report["finishedAt"] = api.utc_now()
    report["runtimeAcceptanceCriteriaPassed"] = True

    api.write_json(
        OUTPUT / "consolidated-summary.json",
        report,
    )

    print("\n===== FINAL SUMMARY =====")
    print(json.dumps(report, indent=2))

    print("[PASS] All nine runtime acceptance stages passed")
    print("Evidence:", OUTPUT)


if __name__ == "__main__":
    try:
        main()
    finally:
        for process in reversed(children):
            stop_child(process)
