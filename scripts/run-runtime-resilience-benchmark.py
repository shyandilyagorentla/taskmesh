#!/usr/bin/env python3

"""Bounded authenticated soak and worker-crash recovery verification."""

import base64
import json
import os
import secrets
import statistics
import threading
import time

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import importlib.util

spec = importlib.util.spec_from_file_location(
    "runtime_benchmark",
    Path("scripts/run-distributed-workload-benchmark.py"),
)

runtime = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runtime)

api = runtime.api
require = runtime.require
db = runtime.db
count = runtime.count
request = runtime.request
wait = runtime.wait

OUTPUT = runtime.OUTPUT
RUN_ID = runtime.RUN_ID



def execution_snapshot(max_id):
    return db(f"""
        SELECT id, execution_id, status,
               execution_engine, attempt_count
        FROM job_executions
        WHERE id <= {max_id}
        ORDER BY id;
    """)


def soak(token, operator_id, backend, job_ids):

    import base64
    import json
    import statistics
    import threading
    import time

    from collections import Counter
    from concurrent.futures import ThreadPoolExecutor
    from urllib.error import HTTPError, URLError
    from urllib.request import (
        Request,
        ProxyHandler,
        HTTPRedirectHandler,
        build_opener,
    )

    print("\n===== AUTHENTICATED SOAK =====", flush=True)

    require(
        api.BASE_URL == "http://127.0.0.1:18093",
        "Unexpected benchmark API target",
    )

    seconds = 1800
    clients = 10

    stop = threading.Event()

    lock = threading.Lock()
    auth_lock = threading.Lock()

    started = time.monotonic()
    wall_started = time.time()

    deadline = started + seconds

    def expiration(value):

        encoded = value.split(".")[1]

        claims = json.loads(
            base64.urlsafe_b64decode(
                encoded + "=" * (-len(encoded) % 4)
            )
        )

        return float(claims["exp"])

    auth = {
        "token": token,
        "expiresAt": expiration(token),
        "renewAt": started + 60,
    }

    require(
        auth["expiresAt"] > time.time() + 120,
        "Initial access token has insufficient lifetime",
    )

    renewals = []

    totals = {
        "successful": 0,
        "failed": 0,
        "identityErrors": 0,
    }

    status_codes = Counter()
    failure_reasons = Counter()

    durations = []
    samples = []
    first_failures = []

    consecutive_failures = 0
    aborted_reason = None

    print(
        "Initial token remaining lifetime:",
        round(auth["expiresAt"] - time.time()),
        "seconds",
        flush=True,
    )

    def abort(reason):

        nonlocal aborted_reason

        with lock:

            if aborted_reason is None:
                aborted_reason = reason

        stop.set()

    def access_token():

        # Only one client may renew the shared token.
        # Tokens and credentials are never written to evidence.

        with auth_lock:

            remaining = auth["expiresAt"] - time.time()

            if (
                remaining <= 120
                or time.monotonic() >= auth["renewAt"]
            ):

                fresh, identity = api.authenticate()

                require(
                    identity == operator_id,
                    "Renewed authentication identity changed",
                )

                expires = expiration(fresh)

                require(
                    expires > time.time() + 120,
                    "Renewed token has insufficient lifetime",
                )

                auth.update({
                    "token": fresh,
                    "expiresAt": expires,
                    "renewAt": time.monotonic() + 300,
                })

                renewal = {
                    "elapsedSeconds": round(
                        time.monotonic() - started, 3
                    ),
                    "remainingLifetimeSeconds": round(
                        expires - time.time(), 3
                    ),
                }

                renewals.append(renewal)

                print(
                    "[PASS] Access token renewed at "
                    f"{renewal['elapsedSeconds']}s",
                    flush=True,
                )

            return auth["token"]

    class RejectRedirects(HTTPRedirectHandler):

        def redirect_request(
            self, req, fp, code, msg, headers, newurl
        ):
            return None

    def record_failure(reason, code=None, identity=False):

        nonlocal consecutive_failures
        nonlocal aborted_reason

        with lock:

            if identity:
                totals["identityErrors"] += 1
            else:
                totals["failed"] += 1

            if code is not None:
                status_codes[str(code)] += 1

            failure_reasons[reason] += 1
            consecutive_failures += 1

            if len(first_failures) < 10:

                first_failures.append({
                    "elapsedSeconds": round(
                        time.monotonic() - started, 3
                    ),
                    "reason": reason,
                    "httpStatus": code,
                })

                print(
                    "[WARN] Soak request failed:",
                    reason,
                    flush=True,
                )

            # Stop a persistent failure instead of generating
            # thousands of additional unsuccessful requests.

            if identity or consecutive_failures >= 20:

                aborted_reason = (
                    "Response identity mismatch"
                    if identity
                    else "20 consecutive request failures"
                )

                stop.set()

    def client(index):

        nonlocal consecutive_failures

        opener = build_opener(
            ProxyHandler({}),
            RejectRedirects(),
        )

        sequence = index

        while (
            not stop.is_set()
            and time.monotonic() < deadline
        ):

            tick = time.monotonic()

            job_id = job_ids[sequence % len(job_ids)]

            detail_request = sequence % 2 == 0

            path = (
                f"/api/jobs/{job_id}"
                if detail_request
                else "/api/jobs?page=0&size=20"
            )

            try:

                current_token = access_token()

            except Exception as error:

                record_failure(
                    "AuthenticationRenewal:"
                    + type(error).__name__
                )

                abort("Access token renewal failed")

                return

            req = Request(
                api.BASE_URL + path,
                headers={
                    "Authorization": f"Bearer {current_token}",
                    "Accept": "application/json",
                },
                method="GET",
            )

            request_started = time.perf_counter()

            try:

                with opener.open(req, timeout=15) as response:

                    status = response.status

                    payload = json.loads(response.read())

                latency = (
                    time.perf_counter() - request_started
                ) * 1000

                if status != 200:

                    record_failure(
                        f"HTTP_{status}",
                        code=status,
                    )

                else:

                    if detail_request:

                        valid = (
                            payload["id"] == job_id
                            and payload["createdBy"] == operator_id
                        )

                    else:

                        content = payload["content"]

                        valid = (
                            isinstance(content, list)
                            and len(content) > 0
                            and all(
                                item["createdBy"] == operator_id
                                for item in content
                            )
                        )

                    if not valid:

                        record_failure(
                            "IdentityMismatch",
                            code=200,
                            identity=True,
                        )

                    else:

                        with lock:

                            totals["successful"] += 1
                            status_codes["200"] += 1
                            durations.append(latency)
                            consecutive_failures = 0

            except HTTPError as error:

                record_failure(
                    f"HTTP_{error.code}",
                    code=error.code,
                )

                error.close()

            except URLError as error:

                record_failure(
                    "Network:"
                    + type(error.reason).__name__
                )

            except Exception as error:

                record_failure(
                    type(error).__name__
                )

            sequence += 1

            stop.wait(
                max(
                    0,
                    min(
                        1 - (time.monotonic() - tick),
                        deadline - time.monotonic(),
                    ),
                )
            )

    def sample():

        elapsed = time.monotonic() - started

        with lock:

            snapshot = dict(totals)

            snapshot["httpStatusCounts"] = dict(status_codes)

        rss = None

        if backend.poll() is None:

            rss = int(
                runtime.cmd([
                    "ps",
                    "-p",
                    str(backend.pid),
                    "-o",
                    "rss=",
                ]).strip()
            )

        snapshot.update({
            "elapsedSeconds": round(elapsed, 3),
            "backendRssKiB": rss,
            "wallClockElapsedSeconds": round(
                time.time() - wall_started, 3
            ),
        })

        samples.append(snapshot)

        api.write_json(
            OUTPUT / "soak-progress.json",
            samples,
        )

        print(
            f"Soak: {elapsed:.0f}/{seconds}s | "
            f"success={snapshot['successful']} | "
            f"errors={snapshot['failed']} | "
            f"RSS={rss} KiB",
            flush=True,
        )

    with ThreadPoolExecutor(max_workers=clients) as pool:

        futures = [
            pool.submit(client, index)
            for index in range(clients)
        ]

        next_sample = started + 60

        while (
            not stop.is_set()
            and time.monotonic() < deadline
        ):

            stop.wait(2)

            if backend.poll() is not None:

                abort("Benchmark backend exited")

                break

            elapsed = time.monotonic() - started

            wall_elapsed = time.time() - wall_started

            if abs(wall_elapsed - elapsed) > 30:

                abort(
                    "Wall-clock discontinuity detected"
                )

                break

            if time.monotonic() >= next_sample:

                sample()

                next_sample += 60

        stop.set()

        for future in futures:

            future.result()

    sample()

    elapsed = time.monotonic() - started

    total = (
        totals["successful"]
        + totals["failed"]
        + totals["identityErrors"]
    )

    error_rate = (
        100 * (
            totals["failed"]
            + totals["identityErrors"]
        ) / total
        if total else 100
    )

    summary = {
        "durationSeconds": round(elapsed, 3),
        "wallClockDurationSeconds": round(
            time.time() - wall_started, 3
        ),
        "concurrentClients": clients,
        "authenticatedPrincipals": 1,
        "targetRequestsPerClientPerSecond": 1,
        "requests": total,
        **totals,
        "errorRatePercent": round(error_rate, 4),
        "throughputPerSecond": round(total / elapsed, 3),
        "meanMilliseconds": (
            round(statistics.mean(durations), 3)
            if durations else None
        ),
        "p95Milliseconds": (
            round(api.percentile(durations, 95), 3)
            if durations else None
        ),
        "p99Milliseconds": (
            round(api.percentile(durations, 99), 3)
            if durations else None
        ),
        "maximumMilliseconds": (
            round(max(durations), 3)
            if durations else None
        ),
        "httpStatusCounts": dict(status_codes),
        "failureReasons": dict(failure_reasons),
        "firstFailures": first_failures,
        "authenticationRenewalCount": len(renewals),
        "authenticationRenewals": renewals,
        "abortedReason": aborted_reason,
        "memorySamples": samples,
    }

    api.write_json(
        OUTPUT / "authenticated-soak-summary.json",
        summary,
    )

    print("\n===== AUTHENTICATED SOAK SUMMARY =====")

    print(json.dumps(
        {
            key: value
            for key, value in summary.items()
            if key != "memorySamples"
        },
        indent=2,
    ))

    require(
        aborted_reason is None,
        f"Soak aborted: {aborted_reason}",
    )

    require(
        elapsed >= seconds,
        "Full soak duration not completed",
    )

    require(
        len(renewals) >= 1,
        "Token renewal was not exercised",
    )

    require(
        totals["identityErrors"] == 0,
        "Response identity verification failed",
    )

    require(
        error_rate < 0.5,
        "Soak error-rate threshold exceeded",
    )

    require(
        durations and summary["p95Milliseconds"] <= 500,
        "Soak p95 threshold exceeded",
    )

    require(
        summary["p99Milliseconds"] <= 1000,
        "Soak p99 threshold exceeded",
    )

    print("[PASS] Authenticated soak completed")

    return summary



def crash_recovery(token, workers):

    print("\\n===== ABRUPT IN-FLIGHT WORKER FAILURE =====")

    job = request(
        "POST",
        "/api/jobs",
        token,
        {
            "name": f"benchmark-{RUN_ID}-worker-crash",
            "description": "Isolated worker failure recovery",
            "jobType": "SIMULATION",
            "priority": "NORMAL",
            "payload": {
                "durationMs": 10000,
                "failureMode": "NONE",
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
        {
            "expectedVersion": job["version"],
        },
    )

    require(
        activated["status"] == "ACTIVE",
        "Crash recovery job not active",
    )

    execution_id = runtime.submit(
        token,
        [job["id"]],
    )[0]

    def current_owner():

        value = db(f"""
            SELECT w.worker_id
            FROM job_executions e
            JOIN execution_attempts a
              ON a.execution_id = e.id
            JOIN execution_leases l
              ON l.attempt_id = a.id
            JOIN workers w
              ON w.id = a.worker_id
            WHERE e.execution_id = '{execution_id}'::uuid
              AND e.status = 'RUNNING'
              AND a.status = 'RUNNING'
              AND a.attempt_number = 1
              AND l.status = 'ACTIVE';
        """)

        return value or None

    owner = wait(
        "in-flight execution ownership",
        current_owner,
        timeout=60,
    )

    require(
        owner in workers,
        "Execution assigned to an unexpected worker",
    )

    victim = workers[owner]

    require(
        victim.poll() is None,
        "Assigned worker already stopped",
    )

    remaining = [
        process
        for worker_id, process in workers.items()
        if worker_id != owner
        and process.poll() is None
    ]

    require(
        len(remaining) == 1,
        "Expected one surviving benchmark worker",
    )

    api.write_json(
        OUTPUT / "worker-crash-target.json",
        {
            "executionId": execution_id,
            "workerId": owner,
            "pid": victim.pid,
            "observedActiveLease": True,
            "injectedAt": api.utc_now(),
        },
    )

    started = time.monotonic()

    # SIGKILL intentionally targets only the worker
    # subprocess launched by this isolated benchmark.

    victim.kill()
    victim.wait(timeout=10)

    print(
        f"[PASS] Isolated worker terminated: {owner}",
        flush=True,
    )

    def recovered():

        rows = runtime.rows_for(
            [execution_id]
        )

        require(
            len(rows) == 1,
            "Execution record missing",
        )

        row = rows[0]

        print(
            "Recovery state:",
            row["status"],
            "attempts:",
            row["attemptCount"],
            flush=True,
        )

        require(
            row["status"] not in {
                "DEAD_LETTER",
                "CANCELLED",
            },
            "Execution failed to recover successfully",
        )

        return (
            row
            if row["status"] == "SUCCEEDED"
            else None
        )

    row = wait(
        "worker crash recovery",
        recovered,
        timeout=240,
    )

    elapsed = time.monotonic() - started

    require(
        row["attemptCount"] == 2,
        "Expected exactly two attempts after worker crash",
    )

    row_id = int(row["rowId"])

    attempts = json.loads(db(f"""
        SELECT json_agg(
            json_build_object(
                'attemptNumber', a.attempt_number,
                'status', a.status,
                'workerId', w.worker_id,
                'fencingToken', a.fencing_token
            )
            ORDER BY a.attempt_number
        )
        FROM execution_attempts a
        JOIN workers w ON w.id = a.worker_id
        WHERE a.execution_id = {row_id};
    """))

    require(
        len(attempts) == 2,
        "Incorrect persisted attempt count",
    )

    first, second = attempts

    require(
        first["attemptNumber"] == 1
        and first["workerId"] == owner
        and first["status"] in {
            "ABANDONED",
            "TIMED_OUT",
            "FAILED",
        },
        "Original attempt was not safely terminated",
    )

    require(
        second["attemptNumber"] == 2
        and second["status"] == "SUCCEEDED"
        and second["workerId"] in workers
        and second["workerId"] != owner
        and second["fencingToken"] > first["fencingToken"],
        "Retry ownership or fencing verification failed",
    )

    require(
        count(
            "execution_leases",
            f"execution_id = {row_id} "
            "AND status = 'RELEASED' "
            "AND released_at IS NOT NULL",
        ) == 1,
        "Recovered execution lease not released",
    )

    payload = json.loads(db(f"""
        SELECT result_payload
        FROM job_executions
        WHERE id = {row_id};
    """))

    require(
        payload["handler"] == "SIMULATION"
        and payload["processed"] is True
        and payload["durationMs"] == 10000
        and payload["attemptNumber"] == 2,
        "Recovered execution result mismatch",
    )

    summary = {
        "executionId": execution_id,
        "abruptTerminationVerified": True,
        "terminatedWorker": owner,
        "recoveryWorker": second["workerId"],
        "recoveryWindowSeconds": round(elapsed, 3),
        "attempts": attempts,
        "fencingTokenAdvanced": True,
        "successful": True,
        "leaseReleased": True,
    }

    api.write_json(
        OUTPUT / "worker-crash-recovery-summary.json",
        summary,
    )

    print(json.dumps(summary, indent=2))

    print("[PASS] Abrupt worker crash recovery verified")

    return summary


def main():

    require(
        db("SELECT current_database(), current_user;")
        == "taskmesh_benchmark|taskmesh_benchmark_user",
        "Unexpected database identity",
    )

    for service in ("postgres", "redis", "kafka"):

        runtime.verify_container(
            f"taskmesh-phase22-benchmark-{service}"
        )

    for port in (
        18093, 18094, 18095, 19094, 19097
    ):
        runtime.available(port)

    require(
        count("job_executions") == 220
        and count(
            "job_executions",
            "status = 'SUCCEEDED'",
        ) == 219
        and count(
            "job_executions",
            "status = 'DEAD_LETTER'",
        ) == 1,
        "Previous acceptance workload changed",
    )

    require(
        count(
            "execution_leases",
            "status = 'ACTIVE' OR released_at IS NULL",
        ) == 0,
        "Existing active lease detected",
    )

    require(
        count(
            "outbox_events",
            "status NOT IN ('PUBLISHED','SUPPRESSED')",
        ) == 0,
        "Existing outbox backlog detected",
    )

    max_id = int(db(
        "SELECT max(id) FROM job_executions;"
    ))

    baseline = execution_snapshot(max_id)

    worker_ids = [
        f"benchmark-{RUN_ID}-worker-{index}"
        for index in (1, 2)
    ]

    worker_secrets = [
        secrets.token_hex(32)
        for _ in worker_ids
    ]

    credentials = ",".join(
        f"{identity}:{secret}"
        for identity, secret in zip(
            worker_ids,
            worker_secrets,
        )
    )

    print("[PASS] Original 220 executions verified")

    backend = runtime.launch(
        "resilience-backend",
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
                f"tm-resilience-{RUN_ID}",
            "TASKMESH_WORKER_REGISTRATION_CREDENTIALS":
                credentials,
            "TASKMESH_SCHEDULER_ENABLED": "true",
            "TASKMESH_WORKFLOW_SCHEDULER_ENABLED": "true",
        },
        384,
    )

    runtime.wait_http(backend, 18093)

    workers = {}

    for index, (port, metrics) in enumerate(
        ((18094, 19094), (18095, 19097))
    ):

        worker = runtime.launch(
            f"resilience-worker-{index + 1}",
            runtime.WORKER_JAR,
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

        workers[worker_ids[index]] = worker

        runtime.wait_http(worker, metrics)

    identities = ",".join(
        "'" + identity + "'"
        for identity in worker_ids
    )

    wait(
        "two new ONLINE workers",
        lambda: count(
            "workers",
            f"worker_id IN ({identities}) "
            "AND status = 'ONLINE'",
        ) == 2,
        timeout=60,
    )

    token, operator_id = api.authenticate()

    job_ids = [
        int(value)
        for value in db(f"""
            SELECT id FROM jobs
            WHERE created_by = {int(operator_id)}
              AND status = 'ACTIVE'
            ORDER BY id
            LIMIT 100;
        """).splitlines()
    ]

    require(
        len(job_ids) == 100,
        "Original benchmark job inventory mismatch",
    )

    # Perform the read-only soak before the destructive
    # fault injection against our isolated worker.

    soak_summary = soak(
        token,
        operator_id,
        backend,
        job_ids,
    )

    require(
        count("job_executions") == 220
        and execution_snapshot(max_id) == baseline,
        "Original executions changed during read-only soak",
    )

    # Obtain a fresh token for the recovery test.

    token, _ = api.authenticate()

    crash_summary = crash_recovery(
        token,
        workers,
    )

    wait(
        "final outbox publication",
        lambda: count(
            "outbox_events",
            "status NOT IN ('PUBLISHED','SUPPRESSED')",
        ) == 0,
        timeout=120,
    )

    require(
        count("job_executions") == 221
        and count(
            "job_executions",
            "status = 'SUCCEEDED'",
        ) == 220
        and count(
            "job_executions",
            "status = 'DEAD_LETTER'",
        ) == 1,
        "Final execution inventory mismatch",
    )

    require(
        execution_snapshot(max_id) == baseline,
        "Previous 220 executions were altered",
    )

    require(
        count(
            "execution_leases",
            "status = 'ACTIVE' OR released_at IS NULL",
        ) == 0,
        "Active execution leases remain",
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
            "worker_result_inbox",
            "status = 'PENDING'",
        ) == 0,
        "Unapplied worker reports remain",
    )

    api.health()

    api.write_json(
        OUTPUT / "runtime-resilience-summary.json",
        {
            "passed": True,
            "verifiedAt": api.utc_now(),
            "originalExecutionsPreserved": 220,
            "totalExecutions": 221,
            "successfulExecutions": 220,
            "intentionalDeadLetters": 1,
            "activeLeases": 0,
            "authenticatedSoak": soak_summary,
            "workerCrashRecovery": crash_summary,
        },
    )

    print("[PASS] Runtime resilience acceptance completed")
    print("Evidence:", OUTPUT)


if __name__ == "__main__":

    try:
        main()

    finally:
        for process in reversed(runtime.children):
            runtime.stop_child(process)
