from pathlib import Path
from datetime import datetime, timezone

import json
import os
import secrets
import subprocess
import sys
import time
import uuid

TOPIC = "taskmesh.assignments.v1"

RESULT_TOPIC = "taskmesh.worker-results.v1"

STATE = Path("backend/target/live-assignment-state.json")

CREDENTIALS = Path(".git/taskmesh-assignment-live.env")

GROUP_PREFIX = "taskmesh-assignment-worker-v1-"

TEST_TABLES = [
    "worker_assignment_inbox",
    "workers",
    "app_users",
    "jobs",
    "job_executions",
    "execution_attempts",
    "execution_leases",
    "outbox_events",
    "processed_events"
]


def sql(query, database="taskmesh_test"):

    assert database in ["taskmesh_test", "taskmesh"]

    return subprocess.check_output(
        [
            "docker", "compose", "exec", "-T",
            "postgres", "psql",
            "-X", "-qAt",
            "-v", "ON_ERROR_STOP=1",
            "-U", "taskmesh_user",
            "-d", database
        ],
        input=query,
        text=True,
        timeout=30
    ).strip()


def table(name, database="taskmesh_test",
          order="id"):

    return json.loads(sql(
        "SELECT COALESCE("
        "json_agg(row_to_json(t) ORDER BY "
        + order
        + "), '[]'::json) FROM "
        + name + " t;",
        database
    ))


def count(name, database="taskmesh_test"):

    return int(sql(
        "SELECT COUNT(*) FROM " + name,
        database
    ))


def kafka(command, arguments, input_text=None):

    return subprocess.check_output(
        [
            "docker", "compose", "exec", "-T",
            "kafka", "/opt/kafka/bin/" + command,
            "--bootstrap-server", "kafka:19092"
        ] + arguments,
        input=input_text,
        text=True,
        timeout=45
    )


def end_offsets(topic=TOPIC):

    output = kafka(
        "kafka-get-offsets.sh",
        ["--topic", topic, "--time", "-1"]
    )

    result = dict()

    for line in output.splitlines():

        if line.startswith(topic + ":"):

            _, partition, offset = line.split(":")

            result[int(partition)] = int(offset)

    assert set(result) == set([0, 1, 2]), result

    return result


def committed_offsets(worker_id):

    group = GROUP_PREFIX + worker_id

    output = kafka(
        "kafka-consumer-groups.sh",
        ["--describe", "--group", group]
    )

    offsets = dict()

    for line in output.splitlines():

        fields = line.split()

        if len(fields) < 6:
            continue

        if fields[0] != group or fields[1] != TOPIC:
            continue

        if fields[3].isdigit():

            offsets[int(fields[2])] = int(fields[3])

    return offsets


def development_snapshot():

    return dict(
        (name, table(name, "taskmesh"))
        for name in [
            "workers",
            "jobs",
            "job_executions",
            "outbox_events",
            "processed_events"
        ]
    )


def load():

    return json.loads(STATE.read_text())


def save(state):

    STATE.write_text(
        json.dumps(state, indent=2)
    )


def worker_rows():

    return dict(
        (row["worker_id"], row)
        for row in table("workers")
    )


def assert_development_unchanged(state):

    assert (
        development_snapshot()
        == state["development"]
    ), "Development data changed"

    assert count(
        "execution_attempts",
        "taskmesh"
    ) == 0

    assert count(
        "execution_leases",
        "taskmesh"
    ) == 0


def assert_no_execution():

    for name in [
        "execution_attempts",
        "execution_leases",
        "outbox_events",
        "processed_events"
    ]:

        assert count(name) == 0, name

    assert sql("""
        SELECT COUNT(*)
        FROM workers
        WHERE active_jobs <> 0
    """) == "0"

    assert all(
        row["status"] == "QUEUED"
        and row["version"] == 3
        and row["attempt_count"] == 0
        for row in table("job_executions")
    )


def prepare():

    assert not STATE.exists(), "Existing live test state"

    assert not CREDENTIALS.exists(), (
        "Existing live test credentials"
    )

    for name in TEST_TABLES:

        assert count(name) == 0, name

    assert sql("""
        SELECT COUNT(*)
        FROM flyway_schema_history
        WHERE success = true
    """) == "14"

    assert all(
        offset == 0
        for offset in end_offsets().values()
    )

    assert all(
        offset == 0
        for offset in end_offsets(
            RESULT_TOPIC
        ).values()
    )

    development = development_snapshot()

    assert len(development["workers"]) == 2

    assert len(development["outbox_events"]) == 15

    assert len(development["processed_events"]) == 15

    run_id = uuid.uuid4().hex[:10]

    worker_1 = "assignment-live-" + run_id + "-1"

    worker_2 = "assignment-live-" + run_id + "-2"

    descriptor = os.open(
        CREDENTIALS,
        os.O_WRONLY | os.O_CREAT | os.O_EXCL,
        0o600
    )

    with os.fdopen(descriptor, "w") as file:

        for key, value in [
            ("LIVE_WORKER_1", worker_1),
            ("LIVE_WORKER_2", worker_2),
            ("LIVE_SECRET_1", secrets.token_hex(32)),
            ("LIVE_SECRET_2", secrets.token_hex(32))
        ]:

            file.write(key + "=" + value + chr(10))

    save(dict(
        phase="PREPARED",
        run_id=run_id,
        worker_ids=[worker_1, worker_2],
        development=development
    ))

    print("PASS: Test database is clean at migration V14")
    print("PASS: Assignment and result topics are empty")
    print("PASS: Dedicated worker identities generated")
    print("PASS: Independent credentials generated securely")
    print("PASS: Development database snapshot captured")
    print("RESULT: READY FOR LIVE ASSIGNMENT TEST")


def seed(state):

    assert count("app_users") == 0

    assert count("jobs") == 0

    assert count("job_executions") == 0

    execution_1 = str(uuid.uuid4())
    execution_2 = str(uuid.uuid4())

    email = (
        "assignment-live-"
        + state["run_id"]
        + "@taskmesh.test"
    )

    job_id = int(sql(f"""
        WITH actor AS (
            INSERT INTO app_users (
                email,
                full_name,
                password_hash,
                role,
                enabled
            )
            VALUES (
                '{email}',
                'Live Assignment Test User',
                'test-only-password-hash',
                'OPERATOR',
                false
            )
            RETURNING id
        ),
        job AS (
            INSERT INTO jobs (
                created_by,
                name,
                job_type,
                status,
                priority,
                payload
            )
            SELECT
                id,
                'Live Assignment Verification',
                'SIMULATION',
                'ACTIVE',
                'NORMAL',
                jsonb_build_object('durationMs', 500)
            FROM actor
            RETURNING id, created_by
        ),
        executions AS (
            INSERT INTO job_executions (
                execution_id,
                job_id,
                triggered_by,
                trigger_type,
                status,
                job_type,
                priority,
                payload,
                timeout_seconds,
                max_retries,
                retry_delay_seconds,
                scheduled_at,
                available_at,
                queued_at,
                version
            )
            SELECT
                fixture.execution_id,
                job.id,
                job.created_by,
                'MANUAL',
                'QUEUED',
                'SIMULATION',
                'NORMAL',
                jsonb_build_object('durationMs', 500),
                300, 3, 10,
                CURRENT_TIMESTAMP,
                CURRENT_TIMESTAMP,
                CURRENT_TIMESTAMP,
                3
            FROM job
            CROSS JOIN (
                VALUES
                    ('{execution_1}'::uuid),
                    ('{execution_2}'::uuid)
            ) AS fixture(execution_id)
            RETURNING job_id
        )
        SELECT DISTINCT job_id FROM executions;
    """))

    return dict(
        job_id=job_id,
        email=email,
        execution_1=execution_1,
        execution_2=execution_2
    )


def assignment(execution_id, job_id,
               worker_id, instance_id):

    event_id = str(uuid.uuid4())

    occurred_at = datetime.now(
        timezone.utc
    ).replace(
        microsecond=0
    ).isoformat().replace("+00:00", "Z")

    return dict(
        eventId=event_id,
        eventType="EXECUTION_ASSIGNMENT_REQUESTED",
        eventVersion=1,
        aggregateType="EXECUTION",
        aggregateId=execution_id,
        correlationId=event_id,
        causationId=None,
        occurredAt=occurred_at,
        producer="taskmesh-backend",
        payload=dict(
            executionId=execution_id,
            jobId=job_id,
            workerId=worker_id,
            workerInstanceId=instance_id,
            jobType="SIMULATION",
            expectedExecutionVersion=3
        )
    )


def send(events):

    lines = []

    for event in events:

        lines.append(
            event["aggregateId"]
            + chr(9)
            + json.dumps(
                event,
                separators=(",", ":")
            )
        )

    kafka(
        "kafka-console-producer.sh",
        [
            "--topic", TOPIC,
            "--property", "parse.key=true",
            "--property", "key.separator=" + chr(9),
            "--producer-property", "acks=all",
            "--sync"
        ],
        input_text=chr(10).join(lines) + chr(10)
    )


def publish():

    state = load()

    assert state["phase"] == "PREPARED"

    assert_development_unchanged(state)

    current = worker_rows()

    assert set(current) == set(state["worker_ids"])

    assert all(
        row["status"] == "ONLINE"
        for row in current.values()
    )

    assert count("worker_assignment_inbox") == 0

    assert sum(end_offsets().values()) == 0

    first_id, second_id = state["worker_ids"]

    first = current[first_id]
    second = current[second_id]

    assert first["instance_id"] != second["instance_id"]

    fixtures = seed(state)

    job_id = fixtures["job_id"]

    event_a = assignment(
        fixtures["execution_1"],
        job_id,
        first_id,
        first["instance_id"]
    )

    event_b = assignment(
        fixtures["execution_2"],
        job_id,
        second_id,
        second["instance_id"]
    )

    event_c = assignment(
        fixtures["execution_1"],
        job_id,
        first_id,
        str(uuid.uuid4())
    )

    event_d = assignment(
        str(uuid.uuid4()),
        job_id,
        second_id,
        second["instance_id"]
    )

    events = [
        event_a,
        event_b,
        event_a,
        event_c,
        event_d
    ]

    state["fixtures"] = fixtures
    state["initial_workers"] = current
    state["events"] = events
    state["phase"] = "PUBLISHING"

    save(state)

    send(events)

    state["phase"] = "PUBLISHED"

    save(state)

    print("PASS: Two queued test executions created")
    print("PASS: Five assignment messages published")
    print("Unique event identities: 4")
    print("Duplicate deliveries: 1")
    print("Stale-instance assignments: 1")
    print("Missing-execution assignments: 1")
    print("RESULT: ASSIGNMENTS PUBLISHED")


def verify():

    state = load()

    assert state["phase"] == "PUBLISHED"

    deadline = time.monotonic() + 90

    while time.monotonic() < deadline:

        ends = end_offsets()

        if sum(ends.values()) != 5:

            time.sleep(1)
            continue

        group_offsets = dict(
            (worker_id, committed_offsets(worker_id))
            for worker_id in state["worker_ids"]
        )

        caught_up = all(
            all(
                offsets.get(partition) == end
                for partition, end in ends.items()
                if end > 0
            )
            for offsets in group_offsets.values()
        )

        if caught_up:
            break

        time.sleep(2)

    else:

        raise AssertionError(
            "Consumer groups did not commit all five messages"
        )

    rows = table(
        "worker_assignment_inbox",
        order="event_id"
    )

    receipts = dict(
        (row["event_id"], row)
        for row in rows
    )

    event_a, event_b, duplicate, stale, missing = (
        state["events"]
    )

    assert duplicate == event_a

    assert len(receipts) == 3

    assert set(receipts) == set([
        event_a["eventId"],
        event_b["eventId"],
        missing["eventId"]
    ])

    for event in [event_a, event_b, missing]:

        receipt = receipts[event["eventId"]]

        payload = event["payload"]

        assert receipt["execution_id"] == payload["executionId"]
        assert receipt["job_id"] == payload["jobId"]
        assert receipt["worker_id"] == payload["workerId"]

        assert (
            receipt["worker_instance_id"]
            == payload["workerInstanceId"]
        )

        assert receipt["expected_execution_version"] == 3

        assert receipt["version"] == 0

    assert receipts[event_a["eventId"]]["status"] == "PENDING"

    assert receipts[event_b["eventId"]]["status"] == "PENDING"

    obsolete = receipts[missing["eventId"]]

    assert obsolete["status"] == "OBSOLETE"

    assert obsolete["obsolete_reason"] == "EXECUTION_MISSING"

    assert stale["eventId"] not in receipts

    assert worker_rows() == state["initial_workers"]

    assert count("job_executions") == 2

    assert_no_execution()

    assert_development_unchanged(state)

    assert sum(
        end_offsets(RESULT_TOPIC).values()
    ) == 0

    state["receipts"] = receipts
    state["committed_offsets"] = group_offsets
    state["phase"] = "VERIFIED"

    save(state)

    print()
    print("===== LIVE ASSIGNMENT REPORT =====")
    print("Kafka assignment messages: 5")
    print("Unique assignment event IDs: 4")
    print("Durable assignment receipts: 3")
    print("Pending assignments: 2")
    print("Obsolete assignments: 1")
    print("Duplicate receipt rows: 0")
    print("Stale-instance receipt rows: 0")
    print("Independent consumer groups caught up: 2")
    print("Execution attempts created: 0")
    print("Execution leases created: 0")
    print("Worker result messages: 0")
    print("Development database unchanged: YES")
    print()
    print("Broker end offsets:", ends)

    for worker_id, offsets in group_offsets.items():

        print(worker_id, "committed offsets:", offsets)

    for receipt in rows:

        print(
            receipt["worker_id"],
            receipt["status"],
            receipt["obsolete_reason"],
            receipt["event_id"]
        )

    print("RESULT: LIVE ASSIGNMENT DELIVERY VERIFIED")


modes = dict(
    prepare=prepare,
    publish=publish,
    verify=verify
)

if __name__ == "__main__":
    if len(sys.argv) != 2 or sys.argv[1] not in modes:

        raise SystemExit(
            "Usage: verify-live-assignments.py "
            "prepare|publish|verify"
        )

    modes[sys.argv[1]]()
