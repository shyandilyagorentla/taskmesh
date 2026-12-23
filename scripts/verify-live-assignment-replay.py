from pathlib import Path
from types import SimpleNamespace

import runpy
import sys
import time
import uuid

base = SimpleNamespace(
    **runpy.run_path(
        str(
            Path(__file__).with_name(
                "verify-live-assignments.py"
            )
        )
    )
)


def receipts():

    return dict(
        (row["event_id"], row)
        for row in base.table(
            "worker_assignment_inbox",
            order="event_id"
        )
    )


def wait_for_offsets(state, expected_total):

    deadline = time.monotonic() + 120

    while time.monotonic() < deadline:

        ends = base.end_offsets()

        offsets = dict(
            (worker_id, base.committed_offsets(worker_id))
            for worker_id in state["worker_ids"]
        )

        if (
            sum(ends.values()) == expected_total
            and all(
                all(
                    committed.get(partition) == end
                    for partition, end in ends.items()
                    if end > 0
                )
                for committed in offsets.values()
            )
        ):

            return ends, offsets

        time.sleep(2)

    raise AssertionError(
        "Consumer groups did not reach expected offsets"
    )


def reset():

    state = base.load()

    assert state["phase"] == "VERIFIED"

    first_id, second_id = state["worker_ids"]

    current = base.worker_rows()

    original = state["initial_workers"]

    assert current[first_id]["status"] == "OFFLINE"

    assert (
        current[first_id]["instance_id"]
        == original[first_id]["instance_id"]
    )

    assert current[second_id] == original[second_id]

    assert receipts() == state["receipts"]

    assert sum(base.end_offsets().values()) == 5

    base.assert_no_execution()

    base.assert_development_unchanged(state)

    group = base.GROUP_PREFIX + first_id

    print("Resetting dedicated test group:", group)

    result = base.kafka(
        "kafka-consumer-groups.sh",
        [
            "--group", group,
            "--topic", base.TOPIC,
            "--reset-offsets",
            "--to-earliest",
            "--execute"
        ]
    )

    print(result)

    committed = base.committed_offsets(first_id)

    assert all(
        committed.get(partition) == 0
        for partition, end in base.end_offsets().items()
        if end > 0
    )

    assert all(
        base.committed_offsets(second_id).get(partition)
        == end
        for partition, end in base.end_offsets().items()
        if end > 0
    )

    state["phase"] = "RESET"

    base.save(state)

    print("PASS: Worker 1 gracefully OFFLINE")
    print("PASS: Worker 1 test offsets reset")
    print("PASS: Worker 2 offsets unaffected")
    print("PASS: Original durable receipts preserved")
    print("RESULT: READY FOR WORKER REPLACEMENT")


def replay():

    state = base.load()

    assert state["phase"] == "RESET"

    first_id, second_id = state["worker_ids"]

    initial = state["initial_workers"]

    current = base.worker_rows()

    replacement = current[first_id]

    assert replacement["status"] == "ONLINE"

    assert (
        replacement["id"]
        == initial[first_id]["id"]
    )

    assert (
        replacement["instance_id"]
        != initial[first_id]["instance_id"]
    )

    assert (
        replacement["version"]
        == initial[first_id]["version"] + 3
    )

    assert current[second_id] == initial[second_id]

    ends, offsets = wait_for_offsets(state, 5)

    existing = receipts()

    assert len(existing) == 3

    old_event_id = state["events"][0]["eventId"]

    old_receipt = existing[old_event_id]

    previous = state["receipts"][old_event_id]

    assert old_receipt["status"] == "OBSOLETE"

    assert (
        old_receipt["obsolete_reason"]
        == "WORKER_INSTANCE_REPLACED"
    )

    assert old_receipt["version"] == previous["version"] + 1

    for field, value in previous.items():

        if field not in [
            "status",
            "obsolete_reason",
            "updated_at",
            "version"
        ]:

            assert old_receipt[field] == value, field

    for event_id, row in state["receipts"].items():

        if event_id != old_event_id:

            assert existing[event_id] == row

    base.assert_no_execution()

    base.assert_development_unchanged(state)

    state["replacement_workers"] = current
    state["replay_receipts"] = existing
    state["replay_offsets"] = offsets
    state["phase"] = "REPLAYED"

    base.save(state)

    print("PASS: Original worker registry ID preserved")
    print("PASS: Replacement instance UUID verified")
    print("PASS: Old pending receipt marked OBSOLETE")
    print("PASS: Original five messages replayed")
    print("PASS: No additional receipt rows created")
    print("PASS: Worker 2 unaffected")
    print("PASS: Both executions remain QUEUED")
    print("Broker end offsets:", ends)
    print("Previous instance:", initial[first_id]["instance_id"])
    print("Replacement instance:", replacement["instance_id"])
    print("RESULT: LIVE ASSIGNMENT REPLAY VERIFIED")


def publish_fresh():

    state = base.load()

    assert state["phase"] == "REPLAYED"

    assert receipts() == state["replay_receipts"]

    assert sum(base.end_offsets().values()) == 5

    first_id = state["worker_ids"][0]

    replacement = base.worker_rows()[first_id]

    assert replacement["status"] == "ONLINE"

    assert (
        replacement
        == state["replacement_workers"][first_id]
    )

    fixture = state["fixtures"]

    event = base.assignment(
        fixture["execution_1"],
        fixture["job_id"],
        first_id,
        replacement["instance_id"]
    )

    state["fresh_event"] = event
    state["phase"] = "PUBLISHING_FRESH"

    base.save(state)

    base.send([event, event])

    state["phase"] = "FRESH_PUBLISHED"

    base.save(state)

    print("PASS: Fresh assignment targets replacement UUID")
    print("PASS: Same event published twice")
    print("Fresh event ID:", event["eventId"])
    print("RESULT: REPLACEMENT ASSIGNMENT PUBLISHED")


def verify_fresh():

    state = base.load()

    assert state["phase"] == "FRESH_PUBLISHED"

    ends, offsets = wait_for_offsets(state, 7)

    existing = receipts()

    assert len(existing) == 4

    for event_id, row in state["replay_receipts"].items():

        assert existing[event_id] == row

    event = state["fresh_event"]

    receipt = existing[event["eventId"]]

    payload = event["payload"]

    assert receipt["status"] == "PENDING"

    assert receipt["obsolete_reason"] is None

    assert receipt["version"] == 0

    assert receipt["execution_id"] == payload["executionId"]

    assert receipt["worker_id"] == payload["workerId"]

    assert (
        receipt["worker_instance_id"]
        == payload["workerInstanceId"]
    )

    assert receipt["expected_execution_version"] == 3

    assert sum(
        row["status"] == "PENDING"
        for row in existing.values()
    ) == 2

    assert sum(
        row["status"] == "OBSOLETE"
        for row in existing.values()
    ) == 2

    assert (
        base.worker_rows()
        == state["replacement_workers"]
    )

    base.assert_no_execution()

    base.assert_development_unchanged(state)

    assert sum(
        base.end_offsets(base.RESULT_TOPIC).values()
    ) == 0

    state["final_receipts"] = existing
    state["final_offsets"] = offsets
    state["phase"] = "FRESH_VERIFIED"

    base.save(state)

    print()
    print("===== LIVE REPLACEMENT REPORT =====")
    print("Total Kafka messages: 7")
    print("Unique assignment events: 5")
    print("Durable receipts: 4")
    print("Pending receipts: 2")
    print("Obsolete receipts: 2")
    print("Duplicate receipt rows: 0")
    print("Retired pending receipts reconciled: 1")
    print("Replacement assignments accepted: 1")
    print("Consumer groups caught up: 2")
    print("Execution attempts: 0")
    print("Execution leases: 0")
    print("Worker result messages: 0")
    print("Development database unchanged: YES")
    print("Broker offsets:", ends)
    print("RESULT: LIVE REPLACEMENT AND DEDUPLICATION VERIFIED")


def stopped():

    state = base.load()

    assert state["phase"] == "FRESH_VERIFIED"

    current = base.worker_rows()

    for worker_id in state["worker_ids"]:

        row = current[worker_id]

        previous = state["replacement_workers"][worker_id]

        assert row["status"] == "OFFLINE"

        assert row["id"] == previous["id"]

        assert row["instance_id"] == previous["instance_id"]

        assert row["version"] == previous["version"] + 1

        assert row["active_jobs"] == 0

        assert row["disconnected_at"] is not None

    assert receipts() == state["final_receipts"]

    wait_for_offsets(state, 7)

    base.assert_no_execution()

    base.assert_development_unchanged(state)

    state["stopped_workers"] = current
    state["phase"] = "STOPPED"

    base.save(state)

    print("PASS: Both consumers stopped")
    print("PASS: Both workers gracefully OFFLINE")
    print("PASS: All committed offsets preserved")
    print("PASS: Durable receipts unchanged")
    print("RESULT: SAFE FOR TEST FIXTURE CLEANUP")


def literal(value):

    return "'" + str(value).replace("'", "''") + "'"


def cleanup():

    state = base.load()

    assert state["phase"] == "STOPPED"

    assert base.sql(
        "SELECT current_database();"
    ) == "taskmesh_test"

    assert base.worker_rows() == state["stopped_workers"]

    assert receipts() == state["final_receipts"]

    fixture = state["fixtures"]

    assert base.count("app_users") == 1

    assert base.count("jobs") == 1

    assert base.count("job_executions") == 2

    assert base.count("workers") == 2

    assert base.count("worker_assignment_inbox") == 4

    assert base.sql(
        "SELECT email FROM app_users;"
    ) == fixture["email"]

    assert base.sql(
        "SELECT id FROM jobs;"
    ) == str(fixture["job_id"])

    expected_executions = set([
        fixture["execution_1"],
        fixture["execution_2"]
    ])

    assert set(
        row["execution_id"]
        for row in base.table("job_executions")
    ) == expected_executions

    base.assert_no_execution()

    base.assert_development_unchanged(state)

    worker_ids = ", ".join(
        literal(value)
        for value in state["worker_ids"]
    )

    event_ids = ", ".join(
        literal(str(uuid.UUID(value)))
        for value in state["final_receipts"]
    )

    execution_ids = ", ".join(
        literal(str(uuid.UUID(value)))
        for value in expected_executions
    )

    job_id = int(fixture["job_id"])

    email = literal(fixture["email"])

    base.sql(f"""
        BEGIN;

        DELETE FROM worker_assignment_inbox
        WHERE event_id IN ({event_ids})
          AND worker_id IN ({worker_ids});

        DELETE FROM job_executions
        WHERE execution_id IN ({execution_ids})
          AND job_id = {job_id};

        DELETE FROM jobs
        WHERE id = {job_id}
          AND name = 'Live Assignment Verification';

        DELETE FROM app_users
        WHERE email = {email};

        DELETE FROM workers
        WHERE worker_id IN ({worker_ids})
          AND status = 'OFFLINE'
          AND active_jobs = 0;

        COMMIT;
    """)

    for name in base.TEST_TABLES:

        assert base.count(name) == 0, name

        print("PASS:", name, "= 0")

    base.assert_development_unchanged(state)

    assert sum(base.end_offsets().values()) == 7

    assert sum(
        base.end_offsets(base.RESULT_TOPIC).values()
    ) == 0

    state["phase"] = "COMPLETE"

    base.save(state)

    print()
    print("PASS: All dedicated test fixtures removed")
    print("PASS: Development database preserved")
    print("PASS: Kafka verification history preserved")
    print("PASS: Verification evidence saved")
    print("RESULT: TASK 8.2 LIVE VERIFICATION COMPLETE")


modes = dict(
    reset=reset,
    replay=replay,
    publish_fresh=publish_fresh,
    verify_fresh=verify_fresh,
    stopped=stopped,
    cleanup=cleanup
)

if len(sys.argv) != 2 or sys.argv[1] not in modes:

    raise SystemExit(
        "Usage: verify-live-assignment-replay.py "
        "reset|replay|publish_fresh|verify_fresh|stopped|cleanup"
    )

modes[sys.argv[1]]()
