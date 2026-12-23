from pathlib import Path
from collections import Counter, defaultdict
from datetime import datetime

import json
import subprocess
import sys
import time

TOPICS = [
    "taskmesh.jobs.v1",
    "taskmesh.schedules.v1",
    "taskmesh.executions.v1"
]

EXPECTED = Counter(dict([
    ("taskmesh.jobs.v1", 3),
    ("taskmesh.schedules.v1", 3),
    ("taskmesh.executions.v1", 8)
]))

BASELINE = Path("backend/target/outbox-live-baseline.json")
BOOTSTRAP = "kafka:19092"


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


def kafka(script, arguments):

    return subprocess.check_output(
        [
            "docker", "compose", "exec", "-T",
            "kafka",
            "/opt/kafka/bin/" + script
        ] + arguments,
        text=True,
        timeout=60
    )


def rows():

    return json.loads(sql("""
        SELECT COALESCE(
            json_agg(row_to_json(e) ORDER BY e.id),
            '[]'::json
        )
        FROM outbox_events e;
    """))


def offsets():

    result = dict()

    for topic in TOPICS:

        output = kafka(
            "kafka-get-offsets.sh",
            [
                "--bootstrap-server", BOOTSTRAP,
                "--topic", topic,
                "--time", "-1"
            ]
        )

        for line in output.splitlines():

            name, partition, offset = line.strip().rsplit(":", 2)

            assert name == topic

            result[name + ":" + partition] = int(offset)

    assert len(result) == 9, result

    return result


def before():

    assert not BASELINE.exists(), (
        "Baseline already exists. Do not overwrite it."
    )

    events = rows()

    assert len(events) == 14

    assert Counter(
        event["topic"] for event in events
    ) == EXPECTED

    for event in events:

        assert event["status"] == "PENDING"
        assert event["publish_attempts"] == 0
        assert event["claim_token"] is None

    assert len(set(
        event["event_id"] for event in events
    )) == 14

    assert sql(
        "SELECT COUNT(*) FROM jobs WHERE status = 'ACTIVE';"
    ) == "0"

    starting_offsets = offsets()

    BASELINE.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    BASELINE.write_text(json.dumps(
        dict(
            events=events,
            offsets=starting_offsets
        ),
        indent=2
    ))

    print("===== Kafka Publication Baseline =====")
    print("Pending events:", len(events))

    for partition, offset in sorted(
        starting_offsets.items()
    ):
        print(partition, "offset:", offset)

    print("PASS: Original event UUIDs captured")
    print("PASS: Kafka starting offsets captured")
    print("PASS: No active jobs")
    print("RESULT: READY FOR LIVE PUBLICATION")


def wait_for_publication():

    deadline = time.monotonic() + 90
    previous = None

    while time.monotonic() < deadline:

        events = rows()

        counts = Counter(
            event["status"] for event in events
        )

        if counts != previous:

            print("Publication progress:", dict(counts))
            previous = counts

        assert len(events) == 14
        assert counts["FAILED"] == 0

        if counts["PUBLISHED"] == 14:
            return events

        time.sleep(1)

    raise TimeoutError("Publication did not complete")


def read_partition(topic, partition, start, count):

    if count == 0:
        return []

    output = kafka(
        "kafka-console-consumer.sh",
        [
            "--bootstrap-server", BOOTSTRAP,
            "--topic", topic,
            "--partition", str(partition),
            "--offset", str(start),
            "--max-messages", str(count),
            "--timeout-ms", "15000",
            "--property", "print.offset=true",
            "--property", "print.key=true",
            "--property", "print.value=true"
        ]
    )

    records = []

    for line in output.splitlines():

        offset_text, key, value = line.split(chr(9), 2)

        assert offset_text.startswith("Offset:"), line

        records.append(dict(
            topic=topic,
            partition=partition,
            offset=int(
                offset_text.removeprefix("Offset:")
            ),
            key=key,
            envelope=json.loads(value)
        ))

    assert len(records) == count

    return records


def timestamp(value):

    return datetime.fromisoformat(
        value.replace("Z", "+00:00")
    )


def after():

    assert BASELINE.exists(), "Run before mode first"

    baseline = json.loads(BASELINE.read_text())

    original = dict(
        (event["event_id"], event)
        for event in baseline["events"]
    )

    events = wait_for_publication()

    published = dict(
        (event["event_id"], event)
        for event in events
    )

    assert published.keys() == original.keys()

    for event_id, event in published.items():

        assert event["status"] == "PUBLISHED"
        assert event["published_at"] is not None
        assert event["kafka_partition"] >= 0
        assert event["kafka_offset"] >= 0
        assert event["last_error"] is None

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
            "aggregate_type",
            "aggregate_id",
            "topic",
            "partition_key",
            "payload",
            "headers",
            "correlation_id",
            "causation_id",
            "occurred_at"
        ]:
            assert event[field] == original[event_id][field]

    print("PASS: Original event identities preserved")
    print("PASS: Publication metadata persisted")
    print("PASS: Claim fields cleared")

    ending_offsets = offsets()

    assert ending_offsets.keys() == baseline["offsets"].keys()

    records = []

    for partition_key, end in sorted(
        ending_offsets.items()
    ):

        start = baseline["offsets"][partition_key]

        count = end - start

        assert count >= 0

        topic, partition = partition_key.rsplit(":", 1)

        print(partition_key, "new messages:", count)

        records.extend(
            read_partition(
                topic,
                int(partition),
                start,
                count
            )
        )

    assert len(records) == 14, len(records)

    seen = Counter()
    distribution = Counter()
    aggregates = defaultdict(list)

    for record in records:

        envelope = record["envelope"]

        event_id = envelope["eventId"]

        seen[event_id] += 1

        event = published[event_id]

        assert record["topic"] == event["topic"]
        assert record["key"] == event["partition_key"]

        assert record["partition"] == event["kafka_partition"]
        assert record["offset"] == event["kafka_offset"]

        assert envelope["eventType"] == event["event_type"]
        assert envelope["eventVersion"] == event["event_version"]

        assert envelope["aggregateType"] == event["aggregate_type"]
        assert envelope["aggregateId"] == event["aggregate_id"]

        assert envelope["correlationId"] == event["correlation_id"]
        assert envelope["causationId"] == event["causation_id"]

        assert envelope["producer"] == event["headers"]["producer"]
        assert envelope["payload"] == event["payload"]

        assert timestamp(
            envelope["occurredAt"]
        ) == timestamp(
            event["occurred_at"]
        )

        distribution[record["topic"]] += 1

        aggregates[
            (
                event["aggregate_type"],
                event["aggregate_id"]
            )
        ].append((
            event["id"],
            record["partition"],
            record["offset"]
        ))

        print(
            "PASS:",
            envelope["eventType"],
            "| partition:", record["partition"],
            "| offset:", record["offset"]
        )

    assert seen.keys() == published.keys()
    assert all(count == 1 for count in seen.values())
    assert distribution == EXPECTED

    for aggregate, entries in aggregates.items():

        entries.sort()

        assert len(set(
            entry[1] for entry in entries
        )) == 1, aggregate

        positions = [
            entry[2] for entry in entries
        ]

        assert all(
            left < right
            for left, right in zip(
                positions,
                positions[1:]
            )
        ), aggregate

    assert sql(
        "SELECT COUNT(*) FROM processed_events;"
    ) == "0"

    assert sql(
        "SELECT COUNT(*) FROM jobs WHERE status = 'ACTIVE';"
    ) == "0"

    print()
    print("===== Live Kafka Verification Summary =====")
    print("Published events:", len(events))
    print("Verified Kafka messages:", len(records))
    print("Unique event UUIDs:", len(seen))
    print("Duplicate messages: 0")
    print("Failed events: 0")
    print("Active claims: 0")
    print("Publication attempts:", sum(
        event["publish_attempts"] for event in events
    ))
    print("Processed consumer events: 0")
    print("Active jobs: 0")
    print("Aggregate ordering: VERIFIED")
    print("Kafka offsets: VERIFIED")
    print("Event payloads: VERIFIED")

    for topic, count in sorted(distribution.items()):
        print(topic + ":", count)

    print("RESULT: LIVE KAFKA PUBLICATION VERIFIED")


if len(sys.argv) != 2:

    raise SystemExit(
        "Usage: verify-kafka-publication.py before|after"
    )

if sys.argv[1] == "before":
    before()

elif sys.argv[1] == "after":
    after()

else:
    raise SystemExit("Invalid verification mode")
