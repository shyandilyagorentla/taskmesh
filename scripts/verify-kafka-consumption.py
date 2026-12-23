from pathlib import Path
from collections import Counter

import json
import subprocess
import sys
import time

GROUP = "taskmesh-lifecycle-inbox-v1"

BASELINE = Path(
    "backend/target/consumer-live-baseline.json"
)

EXPECTED = dict([
    ("taskmesh.executions.v1", 8),
    ("taskmesh.jobs.v1", 3),
    ("taskmesh.schedules.v1", 3)
])

PARTITIONS = dict([
    (("taskmesh.executions.v1", 0), 4),
    (("taskmesh.executions.v1", 1), 0),
    (("taskmesh.executions.v1", 2), 4),
    (("taskmesh.jobs.v1", 0), 0),
    (("taskmesh.jobs.v1", 1), 3),
    (("taskmesh.jobs.v1", 2), 0),
    (("taskmesh.schedules.v1", 0), 0),
    (("taskmesh.schedules.v1", 1), 3),
    (("taskmesh.schedules.v1", 2), 0)
])


def sql(query):

    return subprocess.check_output(
        [
            "docker", "compose", "exec", "-T",
            "postgres",
            "psql", "-X", "-qAt",
            "-v", "ON_ERROR_STOP=1",
            "-U", "taskmesh_user",
            "-d", "taskmesh"
        ],
        input=query,
        text=True,
        timeout=30
    ).strip()


def group_offsets():

    output = subprocess.check_output(
        [
            "docker", "compose", "exec", "-T",
            "kafka",
            "/opt/kafka/bin/kafka-consumer-groups.sh",
            "--bootstrap-server", "kafka:19092",
            "--describe",
            "--group", GROUP
        ],
        text=True,
        timeout=30
    )

    result = dict()

    for line in output.splitlines():

        fields = line.split()

        if len(fields) < 6 or fields[0] != GROUP:
            continue

        topic = fields[1]
        partition = int(fields[2])

        current = (
            None if fields[3] == "-"
            else int(fields[3])
        )

        end = (
            None if fields[4] == "-"
            else int(fields[4])
        )

        lag = (
            None if fields[5] == "-"
            else int(fields[5])
        )

        result[(topic, partition)] = (
            current, end, lag
        )

    return result


def inbox_rows():

    return json.loads(sql("""
        SELECT COALESCE(
            json_agg(row_to_json(p) ORDER BY p.id),
            '[]'::json
        )
        FROM processed_events p;
    """))


def validate_outbox():

    assert sql("""
        SELECT COUNT(*)
        FROM outbox_events;
    """) == "14"

    assert sql("""
        SELECT COUNT(*)
        FROM outbox_events
        WHERE status = 'PUBLISHED'
          AND publish_attempts = 1;
    """) == "14"

    assert sql("""
        SELECT COUNT(*)
        FROM jobs
        WHERE status = 'ACTIVE';
    """) == "0"


def validate_inbox(events):

    assert len(events) == 14

    assert all(
        event["consumer_name"] == GROUP
        for event in events
    )

    assert len(set(
        event["event_id"] for event in events
    )) == 14

    assert Counter(
        event["topic"] for event in events
    ) == Counter(EXPECTED)

    for event in events:

        assert event["processed_at"] is not None

        assert event["processing_duration_ms"] is not None

        assert event["processing_duration_ms"] >= 0

    matched = sql("""
        SELECT COUNT(*)
        FROM processed_events p
        JOIN outbox_events e
          ON p.event_id = e.event_id
        WHERE p.consumer_name =
              'taskmesh-lifecycle-inbox-v1'
          AND p.event_type = e.event_type
          AND p.event_version = e.event_version
          AND p.topic = e.topic
          AND p.kafka_partition = e.kafka_partition
          AND p.kafka_offset = e.kafka_offset
          AND p.aggregate_type = e.aggregate_type
          AND p.aggregate_id = e.aggregate_id
          AND p.correlation_id IS NOT DISTINCT FROM
              e.correlation_id
          AND e.status = 'PUBLISHED';
    """)

    assert matched == "14", matched


def validate_offsets(reset=False):

    positions = group_offsets()

    if not positions:
        return False

    assert set(positions).issubset(PARTITIONS)

    for key, expected_end in PARTITIONS.items():

        position = positions.get(key)

        if expected_end == 0:

            if position is not None:

                current, end, lag = position

                assert end in (None, 0)
                assert current in (None, 0)
                assert lag in (None, 0)

            continue

        if position is None:
            return False

        current, end, lag = position

        if end != expected_end:
            return False

        expected_current = (
            0 if reset else expected_end
        )

        expected_lag = (
            expected_end if reset else 0
        )

        if current != expected_current:
            return False

        if lag != expected_lag:
            return False

    return True


def wait_until_consumed():

    deadline = time.monotonic() + 90

    previous = None

    while time.monotonic() < deadline:

        events = inbox_rows()

        if len(events) != previous:

            print("Inbox records:", len(events))

            previous = len(events)

        assert len(events) <= 14

        if len(events) == 14:

            validate_inbox(events)

            if validate_offsets():

                return events

        time.sleep(1)

    raise TimeoutError(
        "Consumer processing or offset commits incomplete"
    )


def before():

    validate_outbox()

    assert inbox_rows() == []

    assert not BASELINE.exists()

    print("PASS: All 14 outbox events published")
    print("PASS: Consumer inbox empty")
    print("PASS: No active jobs")
    print("RESULT: READY FOR CONSUMPTION")


def first():

    assert not BASELINE.exists()

    validate_outbox()

    events = wait_until_consumed()

    BASELINE.write_text(
        json.dumps(events, indent=2)
    )

    print()
    print("===== First Consumption Summary =====")
    print("Published events: 14")
    print("Processed events: 14")
    print("Unique event UUIDs: 14")
    print("Matching outbox records: 14")
    print("Consumer lag: 0")
    print("Processing durations: VERIFIED")

    for topic, count in sorted(EXPECTED.items()):

        print(topic + ":", count)

    print("Original inbox metadata:", BASELINE)
    print("RESULT: FIRST CONSUMPTION VERIFIED")


def reset_check():

    assert BASELINE.exists()

    validate_outbox()

    original = json.loads(
        BASELINE.read_text()
    )

    assert inbox_rows() == original

    assert validate_offsets(reset=True), (
        "Consumer offsets were not reset correctly"
    )

    print("PASS: Original inbox records preserved")
    print("PASS: Consumer offsets reset to zero")
    print("PASS: Consumer lag is 14")
    print("RESULT: READY FOR DUPLICATE REPLAY")


def replay():

    assert BASELINE.exists()

    validate_outbox()

    original = json.loads(
        BASELINE.read_text()
    )

    events = wait_until_consumed()

    assert events == original, (
        "Inbox metadata changed during duplicate replay"
    )

    print()
    print("===== Duplicate Replay Summary =====")
    print("Original events: 14")
    print("Final inbox records: 14")
    print("Additional inbox records: 0")
    print("Original record IDs: PRESERVED")
    print("Original processing timestamps: PRESERVED")
    print("Original processing durations: PRESERVED")
    print("Original Kafka offsets: PRESERVED")
    print("Consumer lag: 0")
    print("RESULT: DUPLICATE REPLAY VERIFIED")


modes = dict(
    before=before,
    first=first,
    reset_check=reset_check,
    replay=replay
)

if len(sys.argv) != 2 or sys.argv[1] not in modes:

    raise SystemExit(
        "Usage: verify-kafka-consumption.py "
        "before|first|reset_check|replay"
    )

modes[sys.argv[1]]()
