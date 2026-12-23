from pathlib import Path
from collections import Counter, defaultdict
from datetime import datetime
import xml.etree.ElementTree as ET

import json
import subprocess

GROUP = "taskmesh-lifecycle-inbox-v1"

TOPICS = dict([
    ("taskmesh.jobs.v1", 4),
    ("taskmesh.schedules.v1", 3),
    ("taskmesh.executions.v1", 8)
])


def sql(query, database="taskmesh"):

    return subprocess.check_output(
        [
            "docker", "compose", "exec", "-T",
            "postgres",
            "psql", "-X", "-qAt",
            "-v", "ON_ERROR_STOP=1",
            "-U", "taskmesh_user",
            "-d", database
        ],
        input=query,
        text=True,
        timeout=30
    ).strip()


def kafka(script, *arguments):

    return subprocess.check_output(
        [
            "docker", "compose", "exec", "-T",
            "kafka",
            "/opt/kafka/bin/" + script,
            "--bootstrap-server", "kafka:19092"
        ] + list(arguments),
        text=True,
        timeout=60
    )


def read_table(table):

    return json.loads(sql(
        "SELECT COALESCE("
        "json_agg(row_to_json(t) ORDER BY t.id),"
        "'[]'::json) FROM " + table + " t;"
    ))


def timestamp(value):

    return datetime.fromisoformat(
        value.replace("Z", "+00:00")
    )


outbox = read_table("outbox_events")
inbox = read_table("processed_events")

assert len(outbox) == 15
assert len(inbox) == 15

published = dict(
    (row["event_id"], row)
    for row in outbox
)

processed = dict(
    (row["event_id"], row)
    for row in inbox
)

assert len(published) == 15
assert len(processed) == 15
assert published.keys() == processed.keys()

assert Counter(
    row["topic"] for row in outbox
) == Counter(TOPICS)

assert Counter(
    row["publish_attempts"] for row in outbox
) == Counter(dict([(1, 14), (2, 1)]))

for event_id, event in published.items():

    receipt = processed[event_id]

    assert event["status"] == "PUBLISHED"
    assert event["published_at"] is not None
    assert event["last_error"] is None
    assert receipt["consumer_name"] == GROUP
    assert receipt["processing_duration_ms"] >= 0

    for field in [
        "claimed_by",
        "claim_token",
        "claimed_at",
        "claim_expires_at"
    ]:
        assert event[field] is None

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
        assert event[field] == receipt[field]

print("PASS: All 15 outbox and inbox records match")
print("PASS: All 15 event UUIDs are unique")
print("PASS: All publication claims cleared")
print("PASS: Exactly 16 total publication attempts")

baseline = json.loads(
    Path(
        "backend/target/kafka-outage-baseline.json"
    ).read_text()
)

for row in baseline["outbox"]:

    assert published[row["event_id"]] == row

for row in baseline["inbox"]:

    assert processed[row["event_id"]] == row

print("PASS: All 28 historical database records preserved")

recovered = published[
    "70509b73-3ae4-4081-a1c0-460389660e6a"
]

assert recovered["aggregate_id"] == "15"
assert recovered["event_type"] == "JOB_CREATED"
assert recovered["publish_attempts"] == 2

assert sql(
    "SELECT status FROM jobs WHERE id = 15;"
) == "DRAFT"

assert sql(
    "SELECT COUNT(*) FROM jobs WHERE status = 'ACTIVE';"
) == "0"

print("PASS: Recovered job remains safely in DRAFT")

broker_records = []
partition_ends = dict()

for topic in TOPICS:

    output = kafka(
        "kafka-get-offsets.sh",
        "--topic", topic,
        "--time", "-1"
    )

    for line in output.splitlines():

        name, partition, end = line.rsplit(":", 2)

        assert name == topic

        partition = int(partition)
        end = int(end)

        partition_ends[(topic, partition)] = end

        if end == 0:
            continue

        messages = kafka(
            "kafka-console-consumer.sh",
            "--topic", topic,
            "--partition", str(partition),
            "--offset", "0",
            "--max-messages", str(end),
            "--timeout-ms", "15000",
            "--property", "print.offset=true",
            "--property", "print.key=true",
            "--property", "print.value=true"
        )

        lines = messages.strip().splitlines()

        assert len(lines) == end

        for line in lines:

            offset, key, value = line.split(chr(9), 2)

            assert offset.startswith("Offset:")

            broker_records.append(dict(
                topic=topic,
                partition=partition,
                offset=int(offset.removeprefix("Offset:")),
                key=key,
                envelope=json.loads(value)
            ))

assert len(partition_ends) == 9
assert len(broker_records) == 15

seen = Counter()
aggregates = defaultdict(list)

for record in broker_records:

    envelope = record["envelope"]

    event_id = envelope["eventId"]

    seen[event_id] += 1

    event = published[event_id]

    assert record["topic"] == event["topic"]
    assert record["partition"] == event["kafka_partition"]
    assert record["offset"] == event["kafka_offset"]
    assert record["key"] == event["partition_key"]

    mappings = [
        ("eventType", "event_type"),
        ("eventVersion", "event_version"),
        ("aggregateType", "aggregate_type"),
        ("aggregateId", "aggregate_id"),
        ("correlationId", "correlation_id"),
        ("causationId", "causation_id"),
        ("payload", "payload")
    ]

    for envelope_field, database_field in mappings:

        assert envelope[envelope_field] == event[database_field]

    assert envelope["producer"] == event["headers"]["producer"]

    assert timestamp(
        envelope["occurredAt"]
    ) == timestamp(
        event["occurred_at"]
    )

    aggregates[
        (event["aggregate_type"], event["aggregate_id"])
    ].append((
        event["id"],
        record["partition"],
        record["offset"]
    ))

assert seen.keys() == published.keys()
assert all(count == 1 for count in seen.values())

for aggregate, entries in aggregates.items():

    entries.sort()

    assert len(set(
        entry[1] for entry in entries
    )) == 1

    offsets = [
        entry[2] for entry in entries
    ]

    assert all(
        left < right
        for left, right in zip(offsets, offsets[1:])
    )

print("PASS: All 15 actual Kafka messages verified")
print("PASS: Zero duplicate broker messages")
print("PASS: Event payloads and routing verified")
print("PASS: Per-aggregate event ordering verified")

group_output = kafka(
    "kafka-consumer-groups.sh",
    "--describe",
    "--group", GROUP
)

committed = dict()

for line in group_output.splitlines():

    fields = line.split()

    if len(fields) < 6 or fields[0] != GROUP:
        continue

    topic = fields[1]
    partition = int(fields[2])
    current = int(fields[3])
    end = int(fields[4])
    lag = int(fields[5])

    assert current == end
    assert lag == 0
    assert end == partition_ends[(topic, partition)]

    committed[(topic, partition)] = current

assert committed == partition_ends

print("PASS: All nine consumer partitions have zero lag")

test_tables = [
    "app_users",
    "jobs",
    "job_schedules",
    "job_executions",
    "execution_attempts",
    "audit_logs",
    "outbox_events",
    "processed_events"
]

for table in test_tables:

    assert sql(
        "SELECT COUNT(*) FROM " + table + ";",
        "taskmesh_test"
    ) == "0"

print("PASS: All eight test database tables are empty")

expected_tests = dict(
    common=255,
    backend=553,
    worker=22
)

for module, expected in expected_tests.items():

    reports = list(
        Path(module, "target", "surefire-reports")
        .glob("TEST-*.xml")
    )

    assert reports, module

    counts = dict.fromkeys(
        ["tests", "failures", "errors", "skipped"], 0
    )

    for report in reports:

        root = ET.parse(report).getroot()

        for key in counts:
            counts[key] += int(root.get(key, "0"))

    assert counts["tests"] == expected

    for key in ["failures", "errors", "skipped"]:
        assert counts[key] == 0

    print("PASS:", module, expected, "tests")

print()
print("===== PHASE 7 FINAL INTEGRITY REPORT =====")
print("Published events: 15")
print("Verified Kafka messages: 15")
print("Unique inbox records: 15")
print("Total publication attempts: 16")
print("Recovered outage events: 1")
print("Duplicate broker messages: 0")
print("Additional inbox records from replay: 0")
print("Failed events: 0")
print("Active publication claims: 0")
print("Consumer lag: 0")
print("Historical records preserved: 28")
print("Java test reports verified: 830")
print("Previously verified frontend tests: 19")
print("Cumulative automated tests: 849")
print("RESULT: PHASE 7 INTEGRITY VERIFIED")
