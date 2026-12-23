from pathlib import Path
from getpass import getpass
from urllib.request import Request, urlopen

import json
import subprocess
import sys
import time
import uuid

BASELINE = Path(
    "backend/target/kafka-outage-baseline.json"
)

BASE_URL = "http://localhost:8093"
GROUP = "taskmesh-lifecycle-inbox-v1"


def sql(query):

    return subprocess.check_output(
        [
            "docker", "compose", "exec", "-T",
            "postgres", "psql", "-X", "-qAt",
            "-v", "ON_ERROR_STOP=1",
            "-U", "taskmesh_user",
            "-d", "taskmesh"
        ],
        input=query,
        text=True,
        timeout=30
    ).strip()


def kafka(script, arguments):

    return subprocess.check_output(
        [
            "docker", "compose", "exec", "-T",
            "kafka",
            "/opt/kafka/bin/" + script,
            "--bootstrap-server", "kafka:19092"
        ] + arguments,
        text=True,
        timeout=60
    )


def snapshot():

    outbox = json.loads(sql("""
        SELECT COALESCE(
            json_agg(row_to_json(e) ORDER BY e.id),
            '[]'::json
        )
        FROM outbox_events e;
    """))

    inbox = json.loads(sql("""
        SELECT COALESCE(
            json_agg(row_to_json(p) ORDER BY p.id),
            '[]'::json
        )
        FROM processed_events p;
    """))

    return dict(outbox=outbox, inbox=inbox)


def original():

    return json.loads(BASELINE.read_text())


def validate_history(current):

    baseline = original()

    for table in ["outbox", "inbox"]:

        indexed = dict(
            (row["id"], row)
            for row in current[table]
        )

        for row in baseline[table]:

            assert indexed.get(row["id"]) == row, (
                "Historical record changed",
                table,
                row["id"]
            )

    assert sql("""
        SELECT COUNT(*) FROM jobs
        WHERE status = 'ACTIVE';
    """) == "0"


def new_event(current):

    validate_history(current)

    previous = set(
        event["event_id"]
        for event in original()["outbox"]
    )

    added = [
        event
        for event in current["outbox"]
        if event["event_id"] not in previous
    ]

    assert len(added) == 1, len(added)

    event = added[0]

    assert event["event_type"] == "JOB_CREATED"
    assert event["aggregate_type"] == "JOB"
    assert event["topic"] == "taskmesh.jobs.v1"

    return event


def api(path, payload, token=None):

    headers = dict([
        ("Content-Type", "application/json")
    ])

    if token:
        headers["Authorization"] = "Bearer " + token

    request = Request(
        BASE_URL + path,
        data=json.dumps(payload).encode(),
        headers=headers,
        method="POST"
    )

    with urlopen(request, timeout=30) as response:

        return json.loads(response.read())


def before():

    assert not BASELINE.exists(), (
        "Baseline already exists. Do not overwrite it."
    )

    current = snapshot()

    assert len(current["outbox"]) == 14
    assert len(current["inbox"]) == 14

    assert all(
        event["status"] == "PUBLISHED"
        and event["publish_attempts"] == 1
        for event in current["outbox"]
    )

    assert all(
        event["consumer_name"] == GROUP
        for event in current["inbox"]
    )

    assert set(
        event["event_id"]
        for event in current["outbox"]
    ) == set(
        event["event_id"]
        for event in current["inbox"]
    )

    assert sql("""
        SELECT COUNT(*) FROM jobs
        WHERE status = 'ACTIVE';
    """) == "0"

    with BASELINE.open("x") as file:

        json.dump(current, file, indent=2)

    print("PASS: 14 historical outbox records captured")
    print("PASS: 14 historical inbox records captured")
    print("PASS: No active jobs")
    print("RESULT: READY FOR OUTAGE TEST")


def stage():

    assert snapshot() == original()

    running = subprocess.check_output(
        [
            "docker", "compose", "ps",
            "--status", "running", "--services"
        ],
        text=True
    ).splitlines()

    assert "kafka" not in running, (
        "Kafka must be stopped before staging the job"
    )

    email = input(
        "TaskMesh admin email [administrator@taskmesh.com]: "
    ).strip() or "administrator@taskmesh.com"

    password = getpass("TaskMesh admin password: ")

    auth = api(
        "/api/auth/login",
        dict(email=email, password=password)
    )

    token = auth["accessToken"]

    name = (
        "Kafka Outage Recovery "
        + uuid.uuid4().hex[:8]
    )

    api(
        "/api/jobs",
        dict(
            name=name,
            description="Controlled Kafka outage recovery test",
            jobType="SIMULATION",
            priority="NORMAL",
            payload=dict(durationMs=500),
            timeoutSeconds=300,
            maxRetries=3,
            retryDelaySeconds=10
        ),
        token
    )

    current = snapshot()
    event = new_event(current)

    assert len(current["inbox"]) == 14

    print("PASS: Job created while Kafka unavailable")
    print("Job name:", name)
    print("Job aggregate ID:", event["aggregate_id"])
    print("Event UUID:", event["event_id"])
    print("Outbox status:", event["status"])
    print("RESULT: DURABLE EVENT CREATED DURING OUTAGE")


def failure():

    deadline = time.monotonic() + 165

    previous = None

    while time.monotonic() < deadline:

        current = snapshot()

        event = new_event(current)

        assert len(current["inbox"]) == 14

        assert event["status"] != "PUBLISHED"
        assert event["status"] != "FAILED"

        state = (
            event["status"],
            event["publish_attempts"],
            event["last_error"]
        )

        if state != previous:

            print(
                "Publication state:",
                state
            )

            previous = state

        if event["last_error"] is not None:

            assert event["publish_attempts"] >= 1

            print("PASS: Broker failure recorded")
            print("PASS: Event remains durable")
            print("PASS: Historical records unchanged")
            print("RESULT: READY FOR BROKER RECOVERY")

            return

        time.sleep(1)

    raise TimeoutError(
        "Broker failure not recorded within test deadline"
    )


def recovered():

    deadline = time.monotonic() + 200

    while time.monotonic() < deadline:

        current = snapshot()
        event = new_event(current)

        assert event["status"] != "FAILED"
        assert len(current["inbox"]) <= 15

        if (
            event["status"] == "PUBLISHED"
            and len(current["inbox"]) == 15
        ):
            break

        time.sleep(1)

    else:

        raise TimeoutError(
            "Publication or consumption did not recover"
        )

    assert event["publish_attempts"] >= 2
    assert event["last_error"] is None

    for field in [
        "claimed_by",
        "claim_token",
        "claimed_at",
        "claim_expires_at"
    ]:

        assert event[field] is None

    receipts = [
        receipt
        for receipt in current["inbox"]
        if receipt["event_id"] == event["event_id"]
    ]

    assert len(receipts) == 1

    receipt = receipts[0]

    for field in [
        "event_type",
        "event_version",
        "topic",
        "aggregate_type",
        "aggregate_id",
        "correlation_id",
        "kafka_partition",
        "kafka_offset"
    ]:

        assert receipt[field] == event[field], field

    assert receipt["consumer_name"] == GROUP
    assert receipt["processing_duration_ms"] >= 0

    output = kafka(
        "kafka-console-consumer.sh",
        [
            "--topic", event["topic"],
            "--partition", str(event["kafka_partition"]),
            "--offset", str(event["kafka_offset"]),
            "--max-messages", "1",
            "--timeout-ms", "15000",
            "--property", "print.offset=true",
            "--property", "print.key=true",
            "--property", "print.value=true"
        ]
    )

    lines = output.strip().splitlines()

    assert len(lines) == 1

    offset, key, value = lines[0].split(chr(9), 2)

    envelope = json.loads(value)

    assert offset == (
        "Offset:" + str(event["kafka_offset"])
    )

    assert key == event["partition_key"]
    assert envelope["eventId"] == event["event_id"]
    assert envelope["eventType"] == event["event_type"]
    assert envelope["payload"] == event["payload"]

    print()
    print("===== Kafka Outage Recovery Summary =====")
    print("Historical outbox records preserved: 14")
    print("Historical inbox records preserved: 14")
    print("New event published: 1")
    print("New event consumed: 1")
    print("Total published events: 15")
    print("Total processed events: 15")
    print("Recovered event UUID:", event["event_id"])
    print("Recovered event attempts:", event["publish_attempts"])
    print("Recovered event partition:", event["kafka_partition"])
    print("Recovered event offset:", event["kafka_offset"])
    print("Recovered event receipts: 1")
    print("Event payload: VERIFIED")
    print("RESULT: KAFKA OUTAGE RECOVERY VERIFIED")


modes = dict(
    before=before,
    stage=stage,
    failure=failure,
    recovered=recovered
)

if len(sys.argv) != 2 or sys.argv[1] not in modes:

    raise SystemExit(
        "Usage: verify-kafka-outage-recovery.py "
        "before|stage|failure|recovered"
    )

modes[sys.argv[1]]()
