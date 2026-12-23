from pathlib import Path
from urllib.request import Request, urlopen
from urllib.error import HTTPError

import json
import subprocess
import sys
import time

BASELINE = Path(
    "backend/target/worker-lifecycle-baseline.json"
)

ONLINE_SNAPSHOT = Path(
    "backend/target/workers-initial-online.json"
)

REPLACEMENT_SNAPSHOT = Path(
    "backend/target/workers-replacement-online.json"
)

BASE_URL = "http://127.0.0.1:8093"

WORKERS = ["worker-1", "worker-2"]


def sql(query, database="taskmesh"):

    return subprocess.check_output(
        [
            "docker", "compose", "exec", "-T",
            "postgres", "psql", "-X", "-qAt",
            "-v", "ON_ERROR_STOP=1",
            "-U", "taskmesh_user",
            "-d", database
        ],
        input=query,
        text=True,
        timeout=30
    ).strip()


def table(name):

    return json.loads(sql(
        "SELECT COALESCE("
        "json_agg(row_to_json(t) ORDER BY t.id),"
        "'[]'::json) FROM " + name + " t;"
    ))


def workers():

    return dict(
        (row["worker_id"], row)
        for row in table("workers")
    )


def event_history():

    return dict(
        outbox=table("outbox_events"),
        inbox=table("processed_events")
    )


def save(path, value):

    with path.open("x") as file:

        json.dump(value, file, indent=2)


def load(path):

    return json.loads(path.read_text())


def assert_isolation():

    assert event_history() == load(BASELINE)

    for database in ["taskmesh", "taskmesh_test"]:

        for name in [
            "execution_attempts",
            "execution_leases"
        ]:

            assert sql(
                "SELECT COUNT(*) FROM " + name,
                database
            ) == "0"

    assert sql(
        "SELECT COUNT(*) FROM workers",
        "taskmesh_test"
    ) == "0"

    assert sql("""
        SELECT COUNT(*) FROM jobs
        WHERE status = 'ACTIVE'
    """) == "0"


def wait_for_states(expected):

    deadline = time.monotonic() + 45

    while time.monotonic() < deadline:

        current = workers()

        if set(current) == set(WORKERS):

            states = dict(
                (key, row["status"])
                for key, row in current.items()
            )

            if states == expected:
                return current

        time.sleep(1)

    raise AssertionError(
        "Worker states did not converge: "
        + str(dict(
            (key, row["status"])
            for key, row in workers().items()
        ))
    )


def verify_online(worker):

    assert worker["status"] == "ONLINE"
    assert worker["active_jobs"] == 0
    assert worker["max_concurrent_jobs"] == 2
    assert worker["heartbeat_interval_seconds"] == 10
    assert worker["last_heartbeat_at"] is not None
    assert worker["disconnected_at"] is None

    assert set(worker["supported_job_types"]) == set([
        "SIMULATION",
        "DATA_PROCESSING",
        "REPORT_GENERATION",
        "CHECKSUM",
        "BATCH_PROCESSING",
        "HEALTH_CHECK"
    ])


def health(port):

    with urlopen(
        "http://127.0.0.1:"
        + str(port)
        + "/actuator/health",
        timeout=5
    ) as response:

        result = json.loads(response.read())

    assert result["status"] == "UP"


def credential(worker_id):

    values = dict(
        line.split("=", 1)
        for line in Path(
            ".git/taskmesh-worker-secrets.env"
        ).read_text().splitlines()
    )

    return values[
        "WORKER_1_SECRET"
        if worker_id == "worker-1"
        else "WORKER_2_SECRET"
    ]


def lifecycle_status(
    action,
    worker_id,
    instance_id,
    secret
):

    headers = dict([
        ("Content-Type", "application/json"),
        ("X-TaskMesh-Worker-Id", worker_id),
        ("X-TaskMesh-Worker-Secret", secret)
    ])

    request = Request(
        BASE_URL + "/api/internal/workers/" + action,
        data=json.dumps(
            dict(instanceId=instance_id)
        ).encode(),
        headers=headers,
        method="POST"
    )

    try:

        with urlopen(request, timeout=10) as response:

            return response.status

    except HTTPError as error:

        return error.code


def before():

    assert not workers()

    history = event_history()

    assert len(history["outbox"]) == 15
    assert len(history["inbox"]) == 15

    assert all(
        row["status"] == "PUBLISHED"
        for row in history["outbox"]
    )

    for path in [
        BASELINE,
        ONLINE_SNAPSHOT,
        REPLACEMENT_SNAPSHOT
    ]:

        assert not path.exists(), (
            "Existing lifecycle verification snapshot: "
            + str(path)
        )

    save(BASELINE, history)

    assert_isolation()

    print("PASS: Worker registry initially empty")
    print("PASS: Existing 30 event records captured")
    print("PASS: Development and test databases isolated")
    print("RESULT: READY FOR LIVE WORKER REGISTRATION")


def online():

    current = wait_for_states(dict([
        ("worker-1", "ONLINE"),
        ("worker-2", "ONLINE")
    ]))

    for row in current.values():

        verify_online(row)

    assert (
        current["worker-1"]["instance_id"]
        != current["worker-2"]["instance_id"]
    )

    assert (
        current["worker-1"]["id"]
        != current["worker-2"]["id"]
    )

    for port in [8094, 8095]:

        health(port)

    assert_isolation()

    save(ONLINE_SNAPSHOT, current)

    print("PASS: Two independent workers registered")
    print("PASS: Two distinct process instance UUIDs")
    print("PASS: Both worker HTTP health endpoints UP")
    print("PASS: All six job capabilities registered")
    print("PASS: Combined configured capacity is 4")

    for key, row in current.items():

        print(
            key,
            "registryId=" + str(row["id"]),
            "instanceId=" + row["instance_id"],
            "status=" + row["status"]
        )

    print("RESULT: TWO WORKERS ONLINE")


def offline():

    initial = load(ONLINE_SNAPSHOT)

    current = wait_for_states(dict([
        ("worker-1", "OFFLINE"),
        ("worker-2", "ONLINE")
    ]))

    previous = initial["worker-1"]
    stopped = current["worker-1"]

    assert stopped["id"] == previous["id"]

    assert (
        stopped["instance_id"]
        == previous["instance_id"]
    )

    assert stopped["active_jobs"] == 0
    assert stopped["disconnected_at"] is not None

    assert (
        stopped["version"]
        == previous["version"] + 1
    )

    assert current["worker-2"] == initial["worker-2"]

    health(8095)

    assert_isolation()

    print("PASS: Worker 1 gracefully marked OFFLINE")
    print("PASS: Worker 1 identity preserved")
    print("PASS: Worker 2 unaffected and ONLINE")
    print("RESULT: GRACEFUL SHUTDOWN VERIFIED")


def replaced():

    initial = load(ONLINE_SNAPSHOT)

    current = wait_for_states(dict([
        ("worker-1", "ONLINE"),
        ("worker-2", "ONLINE")
    ]))

    previous = initial["worker-1"]
    replacement = current["worker-1"]

    verify_online(replacement)

    assert replacement["id"] == previous["id"]

    assert (
        replacement["instance_id"]
        != previous["instance_id"]
    )

    assert (
        replacement["version"]
        == previous["version"] + 3
    )

    assert current["worker-2"] == initial["worker-2"]

    old_instance = previous["instance_id"]
    new_instance = replacement["instance_id"]

    worker_secret = credential("worker-1")
    other_secret = credential("worker-2")

    for action in ["ready", "offline"]:

        assert lifecycle_status(
            action,
            "worker-1",
            old_instance,
            worker_secret
        ) == 409

    assert lifecycle_status(
        "offline",
        "worker-1",
        new_instance,
        other_secret
    ) == 401

    assert lifecycle_status(
        "ready",
        "worker-1",
        new_instance,
        worker_secret
    ) == 200

    assert workers() == current

    health(8094)
    health(8095)

    assert_isolation()

    save(REPLACEMENT_SNAPSHOT, current)

    print("PASS: Worker 1 replacement registered")
    print("PASS: Original registry ID preserved")
    print("PASS: New process instance UUID assigned")
    print("PASS: Stale readiness rejected with HTTP 409")
    print("PASS: Stale shutdown rejected with HTTP 409")
    print("PASS: Cross-worker credential rejected with HTTP 401")
    print("PASS: Repeated current readiness is idempotent")
    print("PASS: No unauthorized registry changes")
    print("PASS: Worker 2 remains unaffected")
    print("Previous instance:", old_instance)
    print("Replacement instance:", new_instance)
    print("RESULT: LIVE INCARNATION FENCING VERIFIED")


def final():

    initial = load(REPLACEMENT_SNAPSHOT)

    current = wait_for_states(dict([
        ("worker-1", "OFFLINE"),
        ("worker-2", "OFFLINE")
    ]))

    for worker_id in WORKERS:

        row = current[worker_id]
        previous = initial[worker_id]

        assert row["id"] == previous["id"]

        assert (
            row["instance_id"]
            == previous["instance_id"]
        )

        assert row["active_jobs"] == 0
        assert row["disconnected_at"] is not None

        assert (
            row["version"]
            == previous["version"] + 1
        )

    assert_isolation()

    print()
    print("===== LIVE WORKER LIFECYCLE REPORT =====")
    print("Independent worker identities: 2")
    print("Successful worker incarnations: 3")
    print("Unique worker registry records: 2")
    print("Verified replacement operations: 1")
    print("Rejected stale lifecycle requests: 2")
    print("Rejected cross-worker credentials: 1")
    print("Final online workers: 0")
    print("Final offline workers: 2")
    print("Active executions: 0")
    print("Execution leases: 0")
    print("Historical event records preserved: 30")
    print("RESULT: LIVE WORKER LIFECYCLE VERIFIED")


modes = dict(
    before=before,
    online=online,
    offline=offline,
    replaced=replaced,
    final=final
)

if len(sys.argv) != 2 or sys.argv[1] not in modes:

    raise SystemExit(
        "Usage: verify-worker-lifecycle.py "
        "before|online|offline|replaced|final"
    )

modes[sys.argv[1]]()
