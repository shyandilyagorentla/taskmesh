from pathlib import Path

import re
import subprocess

ROOT = Path(__file__).resolve().parents[1]

MANIFEST = (
    ROOT
    / "common/src/main/resources"
    / "taskmesh-kafka-topics.txt"
)

TOPICS = [
    line.strip()
    for line in MANIFEST.read_text().splitlines()
    if line.strip()
]

EXPECTED_CONFIG = {
    "cleanup.policy": "delete",
    "retention.ms": "259200000",
    "retention.bytes": "268435456",
    "segment.bytes": "67108864",
    "min.insync.replicas": "1"
}

PARTITIONS = 3
REPLICATION_FACTOR = 1

assert len(TOPICS) == 6
assert len(set(TOPICS)) == len(TOPICS)

for topic in TOPICS:

    assert re.fullmatch(
        r"taskmesh\.[a-z-]+\.v1",
        topic
    ), topic


def kafka_topics(*args):

    return subprocess.check_output(
        [
            "docker", "compose", "exec", "-T",
            "kafka",
            "/opt/kafka/bin/kafka-topics.sh",
            "--bootstrap-server", "kafka:19092",
            *args
        ],
        cwd=ROOT,
        text=True,
        timeout=90
    ).strip()


print("===== TaskMesh Kafka Provisioning =====")

existing = set(
    kafka_topics("--list").splitlines()
)

print("PASS: Kafka broker reachable")

for topic in TOPICS:

    if topic not in existing:

        args = [
            "--create",
            "--if-not-exists",
            "--topic", topic,
            "--partitions", str(PARTITIONS),
            "--replication-factor",
            str(REPLICATION_FACTOR)
        ]

        for key, value in EXPECTED_CONFIG.items():

            args.extend(
                ["--config", f"{key}={value}"]
            )

        kafka_topics(*args)

        print("CREATED:", topic)

    else:

        print("EXISTS: ", topic)


print()
print("===== Kafka Topic Verification =====")

description = kafka_topics("--describe")

verified = 0
total_partitions = 0

for topic in TOPICS:

    headers = [
        line.strip()
        for line in description.splitlines()
        if re.search(
            rf"(?:^|\s)Topic:\s*{re.escape(topic)}(?:\s|$)",
            line
        )
        and "PartitionCount:" in line
    ]

    assert len(headers) == 1, (
        "Missing or duplicate topic description",
        topic
    )

    header = headers[0]

    partition_count = int(
        re.search(
            r"PartitionCount:\s*(\d+)",
            header
        ).group(1)
    )

    replication_factor = int(
        re.search(
            r"ReplicationFactor:\s*(\d+)",
            header
        ).group(1)
    )

    assert partition_count == PARTITIONS, (
        topic,
        "Unexpected partition count",
        partition_count
    )

    assert replication_factor == REPLICATION_FACTOR, (
        topic,
        "Unexpected replication factor",
        replication_factor
    )

    config_text = header.split("Configs:", 1)[1]

    configs = {}

    for entry in config_text.split(","):

        if "=" in entry:

            key, value = entry.strip().split("=", 1)

            configs[key] = value

    for key, expected in EXPECTED_CONFIG.items():

        assert configs.get(key) == expected, (
            topic,
            key,
            configs.get(key),
            expected
        )

    partition_lines = [
        line.strip()
        for line in description.splitlines()
        if re.search(
            rf"(?:^|\s)Topic:\s*{re.escape(topic)}(?:\s|$)",
            line
        )
        and re.search(r"Partition:\s*\d+", line)
    ]

    assert len(partition_lines) == PARTITIONS

    for line in partition_lines:

        leader = int(
            re.search(
                r"Leader:\s*(-?\d+)",
                line
            ).group(1)
        )

        assert leader >= 0, (
            "Partition has no active leader",
            line
        )

        isr = re.search(
            r"Isr:\s*(\d+(?:,\d+)*)",
            line
        )

        assert isr is not None, (
            "Missing in-sync replicas",
            line
        )

        assert len(
            isr.group(1).split(",")
        ) == REPLICATION_FACTOR

    verified += 1
    total_partitions += partition_count

    print(
        f"PASS: {topic:32} "
        f"partitions={partition_count} "
        f"replication={replication_factor} "
        "configuration=VALID"
    )

print()
print("Verified topics:", verified)
print("Verified partitions:", total_partitions)
print("RESULT: ALL KAFKA TOPICS VERIFIED")
