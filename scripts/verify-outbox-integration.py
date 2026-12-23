from collections import Counter
from datetime import datetime, timedelta, timezone
from getpass import getpass
from urllib.request import Request, urlopen
from urllib.error import HTTPError
from uuid import uuid4

import json
import subprocess
import time

BASE = "http://127.0.0.1:8093"

PREFIX = "Phase7-Outbox-" + uuid4().hex[:8]

token = None
job_id = None
schedule_id = None


def api(method, path, body=None, expected=200):

    headers = dict(
        Accept="application/json"
    )

    if token:
        headers["Authorization"] = "Bearer " + token

    data = None

    if body is not None:
        data = json.dumps(body).encode()
        headers["Content-Type"] = "application/json"

    request = Request(
        BASE + path,
        data=data,
        headers=headers,
        method=method
    )

    try:
        with urlopen(request, timeout=20) as response:

            assert response.status == expected, (
                method,
                path,
                response.status
            )

            content = response.read()

            return json.loads(content) if content else None

    except HTTPError as error:

        raise RuntimeError(
            method + " " + path
            + " returned HTTP "
            + str(error.code)
            + ": "
            + error.read().decode(errors="replace")
        ) from None


def sql(query, *variables):

    command = [
        "docker", "compose", "exec", "-T",
        "postgres",
        "psql", "-X", "-qAt",
        "-v", "ON_ERROR_STOP=1",
        "-U", "taskmesh_user",
        "-d", "taskmesh"
    ]

    for variable in variables:
        command.extend(["-v", variable])

    return subprocess.check_output(
        command,
        input=query,
        text=True,
        timeout=30
    ).strip()


def wait_for_success(execution_id):

    deadline = time.monotonic() + 90

    while time.monotonic() < deadline:

        execution = api(
            "GET",
            "/api/executions/" + execution_id
        )

        status = execution["status"]

        if status == "SUCCEEDED":

            assert execution["attemptCount"] == 1
            assert execution["resultPayload"]["processed"] is True

            print("PASS: Execution succeeded:", execution_id)

            return execution

        assert status in (
            "SCHEDULED",
            "QUEUED",
            "RUNNING"
        ), execution

        time.sleep(0.5)

    raise TimeoutError("Execution did not complete")


print("===== TaskMesh Live Outbox Verification =====")
print("Verification prefix:", PREFIX)

assert sql(
    "SELECT COUNT(*) FROM jobs WHERE status = 'ACTIVE';"
) == "0", "Existing active jobs detected"

historical_query = """
SELECT COUNT(*)
FROM job_executions
WHERE job_id = 2
  AND status = 'SCHEDULED'
  AND attempt_count = 0;
"""

historical_before = sql(historical_query)

password = getpass(
    "Password for administrator@taskmesh.com: "
)

login = api(
    "POST",
    "/api/auth/login",
    dict(
        email="administrator@taskmesh.com",
        password=password
    )
)

del password

token = login["accessToken"]

print("PASS: Administrator authenticated")

manual_id = None
automatic_id = None

try:

    job = api(
        "POST",
        "/api/jobs",
        dict(
            name=PREFIX,
            description="Transactional outbox verification",
            jobType="SIMULATION",
            priority="NORMAL",
            payload=dict(durationMs=100),
            timeoutSeconds=30,
            maxRetries=2,
            retryDelaySeconds=5
        ),
        expected=201
    )

    job_id = job["id"]
    job_path = "/api/jobs/" + str(job_id)

    print("PASS: Verification job created:", job_id)

    job = api(
        "POST",
        job_path + "/activate",
        dict(expectedVersion=job["version"])
    )

    assert job["status"] == "ACTIVE"

    print("PASS: Verification job activated")

    manual = api(
        "POST",
        job_path + "/executions",
        expected=201
    )

    manual_id = manual["executionId"]

    assert manual["status"] == "SCHEDULED"

    wait_for_success(manual_id)

    start_at = (
        datetime.now(timezone.utc)
        + timedelta(seconds=10)
    ).isoformat()

    schedule = api(
        "POST",
        job_path + "/schedules",
        dict(
            scheduleType="ONE_TIME",
            timezone="UTC",
            startAt=start_at,
            maxRuns=1
        ),
        expected=201
    )

    schedule_id = schedule["id"]
    schedule_path = "/api/schedules/" + str(schedule_id)

    assert schedule["status"] == "PAUSED"

    schedule = api(
        "POST",
        schedule_path + "/resume",
        dict(expectedVersion=schedule["version"])
    )

    assert schedule["status"] == "ACTIVE"

    print("PASS: One-time schedule activated:", schedule_id)

    deadline = time.monotonic() + 90

    while time.monotonic() < deadline:

        page = api(
            "GET",
            job_path + "/executions?size=10"
        )

        scheduled = [
            execution
            for execution in page["content"]
            if execution["scheduleId"] == schedule_id
        ]

        if scheduled:

            assert len(scheduled) == 1

            automatic_id = scheduled[0]["executionId"]

            break

        time.sleep(0.5)

    assert automatic_id, "Automatic execution not generated"

    wait_for_success(automatic_id)

    schedule = api("GET", schedule_path)

    assert schedule["status"] == "COMPLETED"
    assert schedule["totalRuns"] == 1
    assert schedule["nextRunAt"] is None

    print("PASS: One-time schedule completed")

finally:

    if schedule_id is not None:

        schedule_path = "/api/schedules/" + str(schedule_id)

        schedule = api("GET", schedule_path)

        if schedule["status"] in ("ACTIVE", "PAUSED"):

            api(
                "POST",
                schedule_path + "/cancel",
                dict(expectedVersion=schedule["version"])
            )

            print("CLEANUP: Verification schedule cancelled")

    if job_id is not None:

        job_path = "/api/jobs/" + str(job_id)

        job = api("GET", job_path)

        if job["status"] != "ARCHIVED":

            api(
                "POST",
                job_path + "/archive",
                dict(expectedVersion=job["version"])
            )

            print("CLEANUP: Verification job archived")

print()
print("===== Outbox Persistence Verification =====")

rows = json.loads(
    sql(
        """
        SELECT COALESCE(
            json_agg(
                row_to_json(e)
                ORDER BY e.id
            ),
            '[]'::json
        )
        FROM outbox_events e
        WHERE e.payload ->> 'jobId' = :'job_id';
        """,
        "job_id=" + str(job_id)
    )
)

assert len(rows) == 14, (
    "Expected 14 outbox events",
    len(rows)
)

assert len(set(
    row["event_id"] for row in rows
)) == 14

for row in rows:

    assert row["status"] == "PENDING"
    assert row["event_version"] == 1
    assert row["publish_attempts"] == 0
    assert row["published_at"] is None
    assert row["claim_token"] is None
    assert row["partition_key"] == row["aggregate_id"]
    assert row["headers"]["producer"] == "taskmesh-backend"

    assert "resultPayload" not in row["payload"]
    assert "errorMessage" not in row["payload"]

    print(
        "PASS:",
        row["event_type"],
        "|",
        row["topic"],
        "|",
        row["status"]
    )


def sequence(aggregate_type, aggregate_id):

    return [
        row["event_type"]
        for row in rows
        if row["aggregate_type"] == aggregate_type
        and row["aggregate_id"] == str(aggregate_id)
    ]


assert sequence("JOB", job_id) == [
    "JOB_CREATED",
    "JOB_ACTIVATED",
    "JOB_ARCHIVED"
]

assert sequence("SCHEDULE", schedule_id) == [
    "SCHEDULE_CREATED",
    "SCHEDULE_RESUMED",
    "SCHEDULE_COMPLETED"
]

expected_execution_events = [
    "EXECUTION_CREATED",
    "EXECUTION_QUEUED",
    "EXECUTION_STARTED",
    "EXECUTION_SUCCEEDED"
]

for execution_id in [manual_id, automatic_id]:

    assert sequence(
        "EXECUTION",
        execution_id
    ) == expected_execution_events

print("PASS: All aggregate event sequences verified")

topics = Counter(
    row["topic"] for row in rows
)

assert topics == Counter([
    "taskmesh.jobs.v1"
] * 3 + [
    "taskmesh.schedules.v1"
] * 3 + [
    "taskmesh.executions.v1"
] * 8)

assert sql(
    """
    SELECT COUNT(*)
    FROM processed_events p
    JOIN outbox_events e
      ON e.event_id = p.event_id
    WHERE e.payload ->> 'jobId' = :'job_id';
    """,
    "job_id=" + str(job_id)
) == "0"

assert sql(historical_query) == historical_before

assert sql(
    "SELECT COUNT(*) FROM jobs WHERE status = 'ACTIVE';"
) == "0"

print()
print("===== Verification Summary =====")
print("Job ID:", job_id)
print("Schedule ID:", schedule_id)
print("Successful executions: 2")
print("Outbox events: 14")
print("Unique event UUIDs: 14")
print("Pending events: 14")
print("Published events: 0")
print("Processed events for verification job: 0")
print("Historical scheduled executions preserved:", historical_before)
print("Active jobs remaining: 0")

for topic, count in sorted(topics.items()):
    print(topic + ":", count)

print()
print("RESULT: LIVE OUTBOX VERIFICATION PASSED")
