import getpass
import hashlib
import json
import subprocess
import time
import uuid

from datetime import datetime, timedelta, timezone
from urllib.request import Request, urlopen
from urllib.error import HTTPError

BASE = "http://127.0.0.1:8093"

PREFIX = "Phase6-Verification-" + uuid.uuid4().hex[:8]

jobs = []
schedules = []
manual_executions = {}

PASS_COUNT = 0


def passed(message):

    global PASS_COUNT

    PASS_COUNT += 1

    print(f"PASS [{PASS_COUNT:02d}]: {message}")


def checked(method, path, expected=200,
            body=None, token=None):

    headers = {"Content-Type": "application/json"}

    if token:

        headers["Authorization"] = f"Bearer {token}"

    req = Request(
        BASE + path,
        data=json.dumps(body).encode()
        if body is not None else None,
        headers=headers,
        method=method
    )

    try:

        with urlopen(req, timeout=20) as response:

            assert response.status == expected, (
                method, path, response.status
            )

            raw = response.read()

            return json.loads(raw) if raw else {}

    except HTTPError as error:

        raise AssertionError(
            f"{method} {path}: HTTP {error.code}"
        ) from error


def sql(query):

    return subprocess.check_output(
        [
            "docker", "compose", "exec", "-T", "postgres",
            "psql", "-X", "-A", "-t",
            "-v", "ON_ERROR_STOP=1",
            "-U", "taskmesh_user",
            "-d", "taskmesh",
            "-c", query
        ],
        text=True
    ).strip()


def timestamp(value):

    return datetime.fromisoformat(
        value.replace("Z", "+00:00")
    )


def verify_historical_executions():

    counts = json.loads(sql("""
        SELECT json_build_object(
            'total', COUNT(*),
            'preserved', COUNT(*) FILTER (
                WHERE j.status = 'ARCHIVED'
                  AND e.status = 'SCHEDULED'
                  AND e.attempt_count = 0
                  AND e.started_at IS NULL
                  AND e.completed_at IS NULL
                  AND e.result_payload IS NULL
            )
        )
        FROM job_executions e
        JOIN jobs j ON j.id = e.job_id
        WHERE j.id = 2
    """))

    assert counts == {
        "total": 6,
        "preserved": 6
    }, counts


assert sql("SELECT current_database()") == "taskmesh"

assert sql("""
    SELECT COUNT(*)
    FROM jobs
    WHERE status = 'ACTIVE'
""") == "0", "Existing active jobs detected"

verify_historical_executions()

passed("Development database and historical records verified")

health = checked("GET", "/api/system/infrastructure")

assert health["overallStatus"] == "UP"

passed("Infrastructure healthy")

password = getpass.getpass("Administrator password: ")

login = checked(
    "POST",
    "/api/auth/login",
    body={
        "email": "administrator@taskmesh.com",
        "password": password
    }
)

del password

assert login["user"]["role"] == "ADMIN"

token = login["accessToken"]

del login

passed("Administrator authenticated")


def create_job(label, job_type, payload,
               timeout=30, retries=2):

    job = checked(
        "POST",
        "/api/jobs",
        expected=201,
        token=token,
        body={
            "name": f"{PREFIX}-{label}",
            "description": "Local execution verification",
            "jobType": job_type,
            "priority": "NORMAL",
            "payload": payload,
            "timeoutSeconds": timeout,
            "maxRetries": retries,
            "retryDelaySeconds": 15
        }
    )

    jobs.append(int(job["id"]))

    job = checked(
        "POST",
        f"/api/jobs/{job['id']}/activate",
        token=token,
        body={
            "expectedVersion": job["version"]
        }
    )

    assert job["status"] == "ACTIVE"

    return job


def trigger(job):

    execution = checked(
        "POST",
        f"/api/jobs/{job['id']}/executions",
        expected=201,
        token=token
    )

    assert execution["triggerType"] == "MANUAL"
    assert execution["status"] == "SCHEDULED"
    assert execution["attemptCount"] == 0

    return execution["executionId"]


def retrieve(execution_id):

    return checked(
        "GET",
        f"/api/executions/{execution_id}",
        token=token
    )


def wait_until(read, condition, label, timeout=90):

    deadline = time.monotonic() + timeout

    while time.monotonic() < deadline:

        value = read()

        if condition(value):

            return value

        time.sleep(0.5)

    raise AssertionError(
        f"Verification timed out: {label}"
    )


def verify_lifecycle(execution):

    assert execution["attemptCount"] == 1

    scheduled = timestamp(execution["scheduledAt"])
    available = timestamp(execution["availableAt"])
    queued = timestamp(execution["queuedAt"])
    started = timestamp(execution["startedAt"])

    assert scheduled <= available <= queued <= started

    if execution["status"] in (
        "SUCCEEDED", "DEAD_LETTER", "CANCELLED"
    ):

        assert execution["completedAt"] is not None

        assert timestamp(
            execution["completedAt"]
        ) >= started

    else:

        assert execution["completedAt"] is None

    assert execution["nextRetryAt"] is None


cases = [

    (
        "Simulation",
        "SIMULATION",
        {"durationMs": 100},
        30,
        "SUCCEEDED",
        None
    ),

    (
        "DataProcessing",
        "DATA_PROCESSING",
        {
            "operation": "SUM",
            "values": [10, 20, 30]
        },
        30,
        "SUCCEEDED",
        None
    ),

    (
        "ReportGeneration",
        "REPORT_GENERATION",
        {
            "title": "TaskMesh Report",
            "values": [10, 20, 30, 40]
        },
        30,
        "SUCCEEDED",
        None
    ),

    (
        "Checksum",
        "CHECKSUM",
        {
            "input": "TaskMesh",
            "algorithm": "SHA-256"
        },
        30,
        "SUCCEEDED",
        None
    ),

    (
        "BatchProcessing",
        "BATCH_PROCESSING",
        {
            "operation": "UPPERCASE",
            "items": ["TaskMesh", "distributed"]
        },
        30,
        "SUCCEEDED",
        None
    ),

    (
        "HealthCheck",
        "HEALTH_CHECK",
        {"check": "ALL"},
        30,
        "SUCCEEDED",
        None
    ),

    (
        "TransientFailure",
        "SIMULATION",
        {
            "durationMs": 0,
            "failureMode": "TRANSIENT"
        },
        30,
        "FAILED",
        "TRANSIENT_FAILURE"
    ),

    (
        "PermanentFailure",
        "SIMULATION",
        {
            "durationMs": 0,
            "failureMode": "PERMANENT"
        },
        30,
        "DEAD_LETTER",
        "PERMANENT_FAILURE"
    ),

    (
        "InvalidPayload",
        "SIMULATION",
        {"durationMs": -1},
        30,
        "DEAD_LETTER",
        "INVALID_PAYLOAD"
    ),

    (
        "Timeout",
        "SIMULATION",
        {"durationMs": 3000},
        1,
        "TIMED_OUT",
        "TIMED_OUT"
    )
]


def verify_success(label, result):

    if label == "Simulation":

        assert result["processed"] is True
        assert result["durationMs"] == 100

    elif label == "DataProcessing":

        assert result["result"] == 60
        assert result["count"] == 3

    elif label == "ReportGeneration":

        stats = result["statistics"]

        assert stats["count"] == 4
        assert stats["sum"] == 100
        assert stats["mean"] == 25
        assert stats["median"] == 25
        assert stats["minimum"] == 10
        assert stats["maximum"] == 40
        assert stats["range"] == 30

    elif label == "Checksum":

        expected = hashlib.sha256(
            b"TaskMesh"
        ).hexdigest()

        assert result["checksum"] == expected

    elif label == "BatchProcessing":

        assert result["processedCount"] == 2

        assert result["results"] == [
            "TASKMESH",
            "DISTRIBUTED"
        ]

    elif label == "HealthCheck":

        assert result["status"] == "UP"

        assert result["runtime"][
            "availableProcessors"
        ] >= 1

        assert result["memory"]["usedBytes"] >= 0


try:

    print()
    print("===== Manual workload verification =====")

    for label, job_type, payload, timeout, expected, error in cases:

        job = create_job(
            label,
            job_type,
            payload,
            timeout=timeout
        )

        execution_id = trigger(job)

        manual_executions[label] = execution_id

        print(
            f"Submitted {label}: "
            f"{execution_id}"
        )

    for label, job_type, payload, timeout, expected, error in cases:

        execution_id = manual_executions[label]

        execution = wait_until(
            lambda: retrieve(execution_id),
            lambda e: e["status"] not in (
                "SCHEDULED", "QUEUED", "RUNNING"
            ),
            label
        )

        assert execution["status"] == expected, (
            label,
            execution["status"],
            expected
        )

        verify_lifecycle(execution)

        if expected == "SUCCEEDED":

            assert execution["errorMessage"] is None

            result = execution["resultPayload"]

            assert result["handler"] == job_type

            verify_success(label, result)

        else:

            assert execution["resultPayload"] is None

            assert execution["errorMessage"].startswith(
                error + ":"
            )

        passed(f"{label}: {expected}, result verified")

    print()
    print("===== Fixed-delay scheduling verification =====")

    fixed_job = create_job(
        "FixedDelay",
        "SIMULATION",
        {"durationMs": 100}
    )

    start = (
        datetime.now(timezone.utc)
        + timedelta(seconds=6)
    ).isoformat().replace("+00:00", "Z")

    schedule = checked(
        "POST",
        f"/api/jobs/{fixed_job['id']}/schedules",
        expected=201,
        token=token,
        body={
            "scheduleType": "FIXED_DELAY",
            "timezone": "UTC",
            "startAt": start,
            "intervalSeconds": 2,
            "maxRuns": 2
        }
    )

    schedule_id = int(schedule["id"])

    schedules.append(schedule_id)

    schedule = checked(
        "POST",
        f"/api/schedules/{schedule_id}/resume",
        token=token,
        body={
            "expectedVersion": schedule["version"]
        }
    )

    assert schedule["status"] == "ACTIVE"

    passed("Fixed-delay schedule activated")

    def fixed_delay_executions():

        page = checked(
            "GET",
            f"/api/jobs/{fixed_job['id']}/executions?size=10",
            token=token
        )

        return sorted(
            page["content"],
            key=lambda e: timestamp(e["scheduledAt"])
        )

    executions = wait_until(
        fixed_delay_executions,
        lambda rows:
            len(rows) == 2
            and all(
                row["status"] == "SUCCEEDED"
                for row in rows
            ),
        "Fixed-delay automatic execution"
    )

    first, second = executions

    for execution in executions:

        verify_lifecycle(execution)

        assert execution["triggerType"] == "SCHEDULED"

        assert execution["scheduleId"] == schedule_id

        assert execution["resultPayload"][
            "processed"
        ] is True

    expected_second_run = (
        timestamp(first["completedAt"])
        + timedelta(seconds=2)
    )

    assert timestamp(
        second["scheduledAt"]
    ) == expected_second_run

    passed("Both fixed-delay workloads executed successfully")

    passed("Second occurrence calculated from actual completion time")

    schedule = checked(
        "GET",
        f"/api/schedules/{schedule_id}",
        token=token
    )

    assert schedule["status"] == "COMPLETED"
    assert schedule["totalRuns"] == 2
    assert schedule["nextRunAt"] is None

    passed("Fixed-delay schedule completed at maximum run limit")

    job_ids = ",".join(str(job_id) for job_id in jobs)

    counts = json.loads(sql(f"""
        SELECT json_object_agg(status, count)
        FROM (
            SELECT status, COUNT(*) AS count
            FROM job_executions
            WHERE job_id IN ({job_ids})
            GROUP BY status
        ) totals
    """))

    expected_counts = {
        "SUCCEEDED": 8,
        "FAILED": 1,
        "TIMED_OUT": 1,
        "DEAD_LETTER": 2
    }

    assert counts == expected_counts, counts

    passed("All 12 execution outcomes verified in PostgreSQL")

    audit_counts = json.loads(sql(f"""
        SELECT json_object_agg(action, count)
        FROM (
            SELECT a.action, COUNT(*) AS count
            FROM audit_logs a
            JOIN job_executions e
              ON a.resource_id = e.execution_id::text
            WHERE e.job_id IN ({job_ids})
              AND a.resource_type = 'EXECUTION'
              AND a.actor_type = 'SYSTEM'
            GROUP BY a.action
        ) totals
    """))

    expected_audits = {
        "EXECUTION_CREATED": 2,
        "EXECUTION_QUEUED": 12,
        "EXECUTION_STARTED": 12,
        "EXECUTION_SUCCEEDED": 8,
        "EXECUTION_FAILED": 1,
        "EXECUTION_TIMED_OUT": 1,
        "EXECUTION_DEAD_LETTERED": 2
    }

    assert audit_counts == expected_audits, audit_counts

    passed("All 38 expected system execution audits verified")

    user_created = int(sql(f"""
        SELECT COUNT(*)
        FROM audit_logs a
        JOIN job_executions e
          ON a.resource_id = e.execution_id::text
        WHERE e.job_id IN ({job_ids})
          AND a.resource_type = 'EXECUTION'
          AND a.actor_type = 'USER'
          AND a.action = 'EXECUTION_CREATED'
          AND a.outcome = 'SUCCESS'
    """))

    assert user_created == 10

    passed("Ten authenticated manual execution audits verified")

    duplicates = int(sql(f"""
        SELECT COUNT(*)
        FROM (
            SELECT schedule_id, scheduled_at
            FROM job_executions
            WHERE job_id IN ({job_ids})
              AND schedule_id IS NOT NULL
            GROUP BY schedule_id, scheduled_at
            HAVING COUNT(*) > 1
        ) duplicates
    """))

    assert duplicates == 0

    passed("No duplicate scheduled occurrences")

    verify_historical_executions()

    passed("All six historical executions remain untouched")

    print()
    print("Execution status totals:", counts)
    print("System execution audit totals:", audit_counts)
    print("RESULT: ALL LIVE EXECUTION CHECKS PASSED")

finally:

    print()
    print("===== Verification cleanup =====")

    cleanup_errors = []

    # Archive all created jobs to prevent further claiming.
    for job_id in jobs:

        try:

            job = checked(
                "GET",
                f"/api/jobs/{job_id}",
                token=token
            )

            if job["status"] != "ARCHIVED":

                job = checked(
                    "POST",
                    f"/api/jobs/{job_id}/archive",
                    token=token,
                    body={
                        "expectedVersion": job["version"]
                    }
                )

            assert job["status"] == "ARCHIVED"

            print("Archived verification job:", job_id)

        except Exception as error:

            cleanup_errors.append(
                f"Job {job_id}: {error}"
            )

    for schedule_id in schedules:

        try:

            schedule = checked(
                "GET",
                f"/api/schedules/{schedule_id}",
                token=token
            )

            if schedule["status"] in (
                "ACTIVE", "PAUSED"
            ):

                schedule = checked(
                    "POST",
                    f"/api/schedules/{schedule_id}/cancel",
                    token=token,
                    body={
                        "expectedVersion": schedule["version"]
                    }
                )

                assert schedule["status"] == "CANCELLED"

        except Exception as error:

            cleanup_errors.append(
                f"Schedule {schedule_id}: {error}"
            )

    print("Verification prefix:", PREFIX)
    print("Verification jobs:", jobs)
    print("Execution results and audit history retained")

    if cleanup_errors:

        for error in cleanup_errors:

            print("CLEANUP ERROR:", error)

        raise AssertionError(
            "Verification cleanup incomplete"
        )

    passed("All verification jobs archived")

    print("Total successful verification checks:", PASS_COUNT)
