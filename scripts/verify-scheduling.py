import getpass
import json
import subprocess
import time
import uuid

from datetime import datetime, timezone
from urllib.request import Request, urlopen
from urllib.error import HTTPError

BASE = "http://127.0.0.1:8093"


def request(method, path, body=None, token=None):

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
            raw = response.read()
            return response.status, json.loads(raw) if raw else {}

    except HTTPError as error:
        raw = error.read()

        try:
            body = json.loads(raw)
        except (ValueError, UnicodeError):
            body = {}

        return error.code, body


def checked(method, path, expected=200, body=None, token=None):

    status, result = request(method, path, body, token)

    assert status == expected, (
        method, path, status, result
    )

    return result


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


assert sql("SELECT current_database()") == "taskmesh"

health = checked("GET", "/api/system/infrastructure")

assert health["overallStatus"] == "UP"

print("PASS: Infrastructure healthy")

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

print("PASS: Administrator authenticated")

job = checked(
    "POST",
    "/api/jobs",
    expected=201,
    body={
        "name": "Phase5-Verification-" + uuid.uuid4().hex[:8],
        "description": "Automatic scheduling verification",
        "jobType": "SIMULATION",
        "priority": "NORMAL",
        "payload": {"durationMs": 500},
        "timeoutSeconds": 120,
        "maxRetries": 2,
        "retryDelaySeconds": 10
    },
    token=token
)

job_id = int(job["id"])

job = checked(
    "POST",
    f"/api/jobs/{job_id}/activate",
    body={"expectedVersion": job["version"]},
    token=token
)

assert job["status"] == "ACTIVE"

print("PASS: Verification job activated")
print("Job ID:", job_id)

# Use a future start aligned to a ten-second cron boundary.
start_epoch = ((int(time.time()) + 25) // 10 + 1) * 10

start_at = datetime.fromtimestamp(
    start_epoch,
    timezone.utc
).isoformat().replace("+00:00", "Z")

configurations = {
    "ONE_TIME": {
        "maxRuns": 1
    },
    "FIXED_RATE": {
        "intervalSeconds": 10,
        "maxRuns": 2
    },
    "FIXED_DELAY": {
        "intervalSeconds": 10,
        "maxRuns": 2
    },
    "CRON": {
        "cronExpression": "*/10 * * * * *",
        "maxRuns": 2
    }
}

schedules = {}

try:

    for schedule_type, configuration in configurations.items():

        body = {
            "scheduleType": schedule_type,
            "timezone": "UTC",
            "startAt": start_at,
            **configuration
        }

        schedule = checked(
            "POST",
            f"/api/jobs/{job_id}/schedules",
            expected=201,
            body=body,
            token=token
        )

        assert schedule["status"] == "PAUSED"

        schedules[schedule_type] = schedule

        schedule = checked(
            "POST",
            f"/api/schedules/{schedule['id']}/resume",
            body={
                "expectedVersion": schedule["version"]
            },
            token=token
        )

        assert schedule["status"] == "ACTIVE"
        assert schedule["nextRunAt"] is not None

        schedules[schedule_type] = schedule

        print(
            f"PASS: {schedule_type} activated "
            f"(schedule ID {schedule['id']})"
        )

    expected_counts = {
        "ONE_TIME": 1,
        "FIXED_RATE": 2,
        "FIXED_DELAY": 1,
        "CRON": 2
    }

    def snapshot():

        return json.loads(sql(f"""
            SELECT json_build_object(
                'schedules', (
                    SELECT json_agg(row_to_json(s))
                    FROM (
                        SELECT
                            id,
                            schedule_type,
                            status,
                            total_runs,
                            next_run_at,
                            last_run_at,
                            version
                        FROM job_schedules
                        WHERE job_id = {job_id}
                        ORDER BY id
                    ) s
                ),
                'executions', (
                    SELECT COALESCE(
                        json_agg(row_to_json(e)),
                        '[]'::json
                    )
                    FROM (
                        SELECT
                            execution_id,
                            schedule_id,
                            trigger_type,
                            status,
                            scheduled_at,
                            available_at,
                            attempt_count,
                            payload
                        FROM job_executions
                        WHERE job_id = {job_id}
                        ORDER BY schedule_id, scheduled_at
                    ) e
                )
            )
        """))

    print()
    print("===== Monitoring automatic execution generation =====")
    print("Configured start:", start_at)

    deadline = time.monotonic() + 90

    previous_counts = None

    while time.monotonic() < deadline:

        state = snapshot()

        counts = {
            row["schedule_type"]: row["total_runs"]
            for row in state["schedules"]
        }

        if counts != previous_counts:

            print("Generated occurrences:", counts)

            previous_counts = counts

        if counts == expected_counts:
            break

        time.sleep(1)

    else:

        raise AssertionError(
            "Automatic scheduling verification timed out"
        )

    state = snapshot()

    executions = state["executions"]

    assert len(executions) == 6

    occurrences = {
        (row["schedule_id"], row["scheduled_at"])
        for row in executions
    }

    assert len(occurrences) == 6

    for row in executions:

        assert row["status"] == "SCHEDULED"
        assert row["trigger_type"] == "SCHEDULED"
        assert row["attempt_count"] == 0
        assert row["payload"]["durationMs"] == 500

    print("PASS: Six scheduled executions persisted")
    print("PASS: All execution configuration snapshots correct")
    print("PASS: No duplicate execution occurrences")

    for schedule in state["schedules"]:

        schedule_type = schedule["schedule_type"]

        assert schedule["total_runs"] == expected_counts[schedule_type]

        if schedule_type == "FIXED_DELAY":

            assert schedule["status"] == "ACTIVE"
            assert schedule["next_run_at"] is None

            print("PASS: FIXED_DELAY waiting for completion")

        else:

            assert schedule["status"] == "COMPLETED"
            assert schedule["next_run_at"] is None

            print(f"PASS: {schedule_type} completed")

    audits = int(sql(f"""
        SELECT COUNT(*)
        FROM audit_logs a
        JOIN job_executions e
          ON a.resource_id = e.execution_id::text
        WHERE e.job_id = {job_id}
          AND a.actor_type = 'SYSTEM'
          AND a.action = 'EXECUTION_CREATED'
          AND a.resource_type = 'EXECUTION'
          AND a.outcome = 'SUCCESS'
    """))

    assert audits == 6

    print("PASS: Six persistent system execution audits")

    print()
    print("RESULT: ALL AUTOMATIC SCHEDULING CHECKS PASSED")

finally:

    # Stop further scheduling while preserving execution history.
    print()
    print("===== Verification job cleanup =====")

    for schedule_type, original in schedules.items():

        try:

            current = checked(
                "GET",
                f"/api/schedules/{original['id']}",
                token=token
            )

            if current["status"] in ("ACTIVE", "PAUSED"):

                checked(
                    "POST",
                    f"/api/schedules/{current['id']}/cancel",
                    body={
                        "expectedVersion": current["version"]
                    },
                    token=token
                )

                print(f"Cancelled remaining {schedule_type} schedule")

        except Exception as error:

            print(
                f"Schedule cleanup failed: "
                f"{schedule_type}, {type(error).__name__}"
            )

    current_job = checked(
        "GET",
        f"/api/jobs/{job_id}",
        token=token
    )

    if current_job["status"] != "ARCHIVED":

        checked(
            "POST",
            f"/api/jobs/{job_id}/archive",
            body={
                "expectedVersion": current_job["version"]
            },
            token=token
        )

    print("Verification job archived")
    print("Execution and audit history retained")
    print("Final verification job ID:", job_id)
