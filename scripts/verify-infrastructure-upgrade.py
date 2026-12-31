import argparse
import base64
import hashlib
import json
import re
import secrets
import subprocess
import time
import traceback
import uuid

from pathlib import Path

NL = chr(10)

parser = argparse.ArgumentParser()

parser.add_argument(
    "--confirm-disposable-environment",
    action="store_true",
)

parser.add_argument("--resume-kafka-run")

parser.add_argument(
    "--candidate-manifest",
    type=Path,
    default=Path(
        ".git/phase25/final-security-integration/candidate-verification.json"
    ),
)

args = parser.parse_args()

if not args.confirm_disposable_environment:
    parser.error("Disposable environment confirmation required")

project = Path(__file__).resolve().parent.parent

previous = (
    project / ".git/phase24/release-verification"
    / "e3cac6fc3c"
)

release = json.loads(
    (previous / "release-summary.json").read_text()
)

assert len(release["stages"]) == 12

assert all(
    item["status"] == "PASSED"
    for item in release["stages"].values()
)

assert release["applicationImageSecurityGatePassed"]
assert release["originalEnvironmentPreserved"]

dump = previous / "release-database.dump"

assert dump.is_file()

assert hashlib.sha256(
    dump.read_bytes()
).hexdigest() == release["stages"][
    "database-backup-and-restore"
]["details"]["backupSha256"]

run_id = uuid.uuid4().hex[:10]

prefix = "taskmesh-upgrade-" + run_id

root = (
    project / ".git/phase24/upgrade-verification"
    / run_id
)

root.mkdir(parents=True, exist_ok=False)

label = "taskmesh.upgrade-rehearsal=" + run_id

password = secrets.token_hex(32)

cluster_id = base64.urlsafe_b64encode(
    secrets.token_bytes(16)
).decode().rstrip("=")

created_volumes = set()
created_containers = set()

results = dict()

cleanup_errors = []

def redact(value):
    return str(value).replace(password, "[REDACTED]")

def run(arguments, timeout=120, data=None):

    result = subprocess.run(
        arguments,
        input=data,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        cwd=project,
        timeout=timeout,
    )

    if result.returncode:
        raise RuntimeError(
            redact(
                result.stderr.decode(errors="replace")
            )[-2500:]
        )

    return result.stdout.decode(
        errors="replace"
    ).strip()

def docker(*arguments, **kwargs):
    return run(["docker", *arguments], **kwargs)

def inspect(name):
    return json.loads(
        docker("inspect", name)
    )[0]

def save(path, document):
    path.write_text(
        json.dumps(document, indent=2) + NL
    )

def original_inventory():

    names = [
        "taskmesh-postgres",
        "taskmesh-redis",
        "taskmesh-kafka",
        "taskmesh-phase22-benchmark-postgres",
        "taskmesh-phase22-benchmark-redis",
        "taskmesh-phase22-benchmark-kafka",
    ]

    inventory = dict()

    for name in names:

        current = inspect(name)

        assert current["State"]["Running"]

        inventory[name] = dict(
            containerId=current["Id"],
            imageId=current["Image"],
        )

    return inventory

def benchmark_sql(sql):

    return docker(
        "exec",
        "-e",
        "PGOPTIONS=-c default_transaction_read_only=on",
        "taskmesh-phase22-benchmark-postgres",
        "psql", "-X", "-v", "ON_ERROR_STOP=1",
        "-U", "taskmesh_benchmark_user",
        "-d", "taskmesh_benchmark",
        "-Atc", sql,
    )

def fingerprint():

    return benchmark_sql(
        "SELECT md5(string_agg("
        "to_jsonb(e)::text, chr(10) ORDER BY e.id"
        ")) FROM job_executions e;"
    )

assert benchmark_sql(
    "SELECT count(*) FROM job_executions;"
) == "221"

originals = original_inventory()

original_fingerprint = fingerprint()

print("[PASS] Original six containers verified")
print("[PASS] Original benchmark fingerprint captured")

candidate_file = (
    project / ".git/phase23/security-audit"
    / "final-image-candidates"
    / str(args.candidate_manifest.resolve())
)

candidates = dict(
    (item["service"], item)
    for item in json.loads(
        candidate_file.read_text()
    )
)

for service in ("postgres", "redis", "kafka"):

    assert candidates[service]["securityCandidatePassed"]

    assert not candidates[service]["highAndCriticalFindings"]

    metadata = json.loads(
        docker(
            "image", "inspect",
            candidates[service]["imageId"],
        )
    )[0]

    assert metadata["Id"] == candidates[service]["imageId"]

print("[PASS] All reviewed image identities verified")

def volume(name):

    name = prefix + "-" + name

    assert name not in created_volumes

    docker(
        "volume", "create",
        "--label", label,
        name,
    )

    created_volumes.add(name)

    return name

def verify_volume(name):

    assert name in created_volumes

    metadata = json.loads(
        docker("volume", "inspect", name)
    )[0]

    assert metadata["Labels"][
        "taskmesh.upgrade-rehearsal"
    ] == run_id

def verify_container(name):

    assert name in created_containers

    metadata = inspect(name)

    assert metadata["Config"]["Labels"][
        "taskmesh.upgrade-rehearsal"
    ] == run_id

    return metadata

def copy_volume(source, destination):

    verify_volume(source)
    verify_volume(destination)

    assert source != destination

    for name in created_containers:

        metadata = verify_container(name)

        if metadata["State"]["Running"]:

            mounted = [
                item.get("Name")
                for item in metadata["Mounts"]
            ]

            assert source not in mounted
            assert destination not in mounted

    docker(
        "run", "--rm",
        "--network", "none",
        "--user", "0",
        "--entrypoint", "/bin/sh",
        "--mount",
        "type=volume,src=" + source
        + ",dst=/source,readonly",
        "--mount",
        "type=volume,src=" + destination
        + ",dst=/target",
        candidates["postgres"]["imageId"],
        "-ec",
        'test -z "$(ls -A /target)" && '
        "cp -a /source/. /target/",
        timeout=180,
    )

    print("[PASS] Offline volume copy created")

def start(service, image_id, data_volume, suffix):

    verify_volume(data_volume)

    name = prefix + "-" + service + "-" + suffix

    arguments = [
        "run", "-d",
        "--name", name,
        "--label", label,
        "--network", "none",
        "--security-opt", "no-new-privileges:true",
    ]

    if service == "postgres":

        arguments.extend([
            "--memory", "384m",
            "--mount",
            "type=volume,src=" + data_volume
            + ",dst=/var/lib/postgresql/data",
            "-e", "POSTGRES_DB=taskmesh_release",
            "-e", "POSTGRES_USER=taskmesh_release_user",
            "-e", "POSTGRES_PASSWORD=" + password,
        ])

    elif service == "redis":

        arguments.extend([
            "--memory", "96m",
            "--mount",
            "type=volume,src=" + data_volume
            + ",dst=/data",
            "-e", "REDISCLI_AUTH=" + password,
        ])

    else:

        arguments.extend([
            "--hostname", "taskmesh-kafka",
            "--add-host",
            "taskmesh-kafka:127.0.0.1",
        ])

        settings = dict(
            CLUSTER_ID=cluster_id,
            KAFKA_NODE_ID="1",
            KAFKA_PROCESS_ROLES="broker,controller",
            KAFKA_LISTENERS=(
                "PLAINTEXT://127.0.0.1:9092,CONTROLLER://127.0.0.1:9093"
            ),
            KAFKA_ADVERTISED_LISTENERS=(
                "PLAINTEXT://127.0.0.1:9092"
            ),
            KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=(
                "PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT"
            ),
            KAFKA_CONTROLLER_LISTENER_NAMES="CONTROLLER",
            KAFKA_INTER_BROKER_LISTENER_NAME="PLAINTEXT",
            KAFKA_CONTROLLER_QUORUM_VOTERS="1@127.0.0.1:9093",
            KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR="1",
            KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR="1",
            KAFKA_TRANSACTION_STATE_LOG_MIN_ISR="1",
            KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS="0",
            KAFKA_AUTO_CREATE_TOPICS_ENABLE="false",
            KAFKA_LOG_DIRS="/var/lib/kafka/data",
            KAFKA_HEAP_OPTS="-Xms128m -Xmx256m",
        )

        arguments.extend([
            "--memory", "768m",
            "--mount",
            "type=volume,src=" + data_volume
            + ",dst=/var/lib/kafka/data",
        ])

        for key, value in settings.items():
            arguments.extend([
                "-e", key + "=" + value
            ])

    arguments.append(image_id)

    if service == "redis":

        arguments.extend([
            "redis-server",
            "--save", "",
            "--appendonly", "no",
            "--dir", "/data",
            "--requirepass", password,
        ])

    docker(*arguments, timeout=180)

    created_containers.add(name)

    metadata = verify_container(name)

    assert metadata["Image"] == image_id

    assert metadata["HostConfig"]["NetworkMode"] == "none"

    print("[STARTED]", service, suffix, flush=True)

    return name

def inside(name, *arguments, **kwargs):

    verify_container(name)

    return docker(
        "exec", "-i", name,
        *arguments,
        **kwargs,
    )

def wait_for(name, action, seconds=150):

    deadline = time.monotonic() + seconds

    last_error = "Not ready"

    while time.monotonic() < deadline:

        metadata = verify_container(name)

        if not metadata["State"]["Running"]:

            raise RuntimeError(
                "Container exited: "
                + name
                + "; exitCode="
                + str(metadata["State"]["ExitCode"])
            )

        try:
            if action():
                return

        except Exception as error:
            last_error = redact(error)

        time.sleep(2)

    raise RuntimeError(
        "Readiness timeout: " + name
        + "; " + last_error
    )

def stop(name):

    metadata = verify_container(name)

    if metadata["State"]["Running"]:

        docker("stop", "-t", "60", name, timeout=90)

    metadata = verify_container(name)

    assert not metadata["State"]["Running"]

    assert not metadata["State"]["OOMKilled"]

    assert metadata["State"]["ExitCode"] in (0, 143)

    print("[PASS] Service stopped:", name)

def postgres(name, sql):

    return inside(
        name,
        "psql", "-X", "-v", "ON_ERROR_STOP=1",
        "-U", "taskmesh_release_user",
        "-d", "taskmesh_release",
        "-Atc", sql,
    )

def postgres_snapshot(name):

    tables = postgres(
        name,
        "SELECT tablename FROM pg_tables "
        "WHERE schemaname = 'public' "
        "ORDER BY tablename;",
    ).splitlines()

    assert len(tables) == 20

    snapshot = dict()

    for table in tables:

        assert re.fullmatch(
            "[a-z_][a-z0-9_]*", table
        )

        snapshot[table] = postgres(
            name,
            "SELECT count(*)::text || '|' || "
            "md5(coalesce(string_agg("
            "to_jsonb(t)::text, chr(10) "
            "ORDER BY to_jsonb(t)::text), '')) "
            "FROM public." + table + " t;",
        )

    return snapshot

def redis(name, *arguments):

    return inside(
        name, "redis-cli", "--raw", *arguments
    )

def kafka(name, tool, *arguments, **kwargs):

    return inside(
        name,
        "/opt/kafka/bin/" + tool + ".sh",
        "--bootstrap-server", "localhost:9092",
        *arguments,
        **kwargs,
    )

topic = "upgrade-verification"

def kafka_produce(name, value):

    inside(
        name,
        "/opt/kafka/bin/kafka-console-producer.sh",
        "--bootstrap-server", "localhost:9092",
        "--topic", topic,
        data=(value + NL).encode(),
        timeout=60,
    )

def kafka_read(name, expected):

    value = kafka(
        name,
        "kafka-console-consumer",
        "--topic", topic,
        "--from-beginning",
        "--max-messages", str(len(expected)),
        "--timeout-ms", "20000",
        timeout=60,
    )

    assert value.splitlines() == expected

def kafka_offset(name, expected):

    observed = kafka(
        name,
        "kafka-get-offsets",
        "--topic", topic,
        "--time", "-1",
        timeout=30,
    )

    assert observed.strip() == (
        topic + ":0:" + str(expected)
    ), observed

def kafka_metadata(name):

    output = kafka(
        name,
        "kafka-features",
        "describe",
        timeout=30,
    )

    match = re.search(
        r"Feature:\s*metadata[.]version"
        r".*?FinalizedVersionLevel:\s*(\S+)",
        output,
    )

    assert match, output

    return match.group(1)

def ready(service, name):

    if service == "postgres":

        wait_for(
            name,
            lambda: postgres(
                name, "SELECT 1;"
            ) == "1",
        )

    elif service == "redis":

        wait_for(
            name,
            lambda: redis(name, "PING") == "PONG",
        )

    else:

        wait_for(
            name,
            lambda: kafka(
                name,
                "kafka-topics",
                "--list",
                timeout=15,
            ) is not None,
        )

def version(service, name):

    if service == "postgres":

        return inside(name, "postgres", "--version")

    if service == "redis":

        return inside(name, "redis-server", "--version")

    return inside(
        name,
        "/opt/kafka/bin/kafka-topics.sh",
        "--version",
        timeout=30,
    )

def verify_service(service):

    original_image = originals[
        "taskmesh-phase22-benchmark-" + service
    ]["imageId"]

    reviewed_image = candidates[service]["imageId"]

    live = volume(service + "-data")

    rollback = volume(service + "-rollback")

    original = start(
        service, original_image, live, "original"
    )

    ready(service, original)

    original_version = version(service, original)

    print("Original version:", original_version)

    if service == "postgres":

        inside(
            original,
            "pg_restore",
            "-U", "taskmesh_release_user",
            "-d", "taskmesh_release",
            "--no-owner",
            "--exit-on-error",
            data=dump.read_bytes(),
            timeout=180,
        )

        assert postgres(
            original,
            "SELECT count(*) FROM job_executions;",
        ) == "1"

        baseline = postgres_snapshot(original)

    elif service == "redis":

        assert redis(
            original, "SET", "upgrade-original", "42"
        ) == "OK"

        assert redis(original, "SAVE") == "OK"

        baseline = "42"

    else:

        kafka(
            original,
            "kafka-topics",
            "--create",
            "--topic", topic,
            "--partitions", "1",
            "--replication-factor", "1",
        )

        kafka_produce(original, "before-upgrade")

        kafka_read(original, ["before-upgrade"])

        kafka_offset(original, 1)

        baseline = kafka_metadata(original)

    stop(original)

    copy_volume(live, rollback)

    upgraded = start(
        service, reviewed_image, live, "upgraded"
    )

    ready(service, upgraded)

    upgraded_version = version(service, upgraded)

    print("Reviewed version:", upgraded_version)

    if service == "postgres":

        assert postgres_snapshot(upgraded) == baseline

        postgres(
            upgraded,
            "CREATE TABLE public.release_upgrade_probe "
            "(id integer PRIMARY KEY); "
            "INSERT INTO public.release_upgrade_probe "
            "VALUES (42);",
        )

        assert postgres(
            upgraded,
            "SELECT id FROM public.release_upgrade_probe;",
        ) == "42"

    elif service == "redis":

        assert redis(
            upgraded, "GET", "upgrade-original"
        ) == baseline

        assert redis(
            upgraded, "SET", "upgrade-new", "43"
        ) == "OK"

        assert redis(
            upgraded, "GET", "upgrade-new"
        ) == "43"

        assert redis(upgraded, "SAVE") == "OK"

    else:

        assert kafka_metadata(upgraded) == baseline

        kafka_read(upgraded, ["before-upgrade"])

        kafka_offset(upgraded, 1)

        kafka_produce(upgraded, "after-upgrade")

        kafka_read(
            upgraded,
            ["before-upgrade", "after-upgrade"],
        )

        kafka_offset(upgraded, 2)

    print("[PASS] Existing data preserved")
    print("[PASS] New write verified")

    stop(upgraded)

    restored = start(
        service,
        original_image,
        rollback,
        "rollback",
    )

    ready(service, restored)

    assert version(service, restored) == original_version

    if service == "postgres":

        assert postgres_snapshot(restored) == baseline

        assert postgres(
            restored,
            "SELECT to_regclass("
            "'public.release_upgrade_probe'"
            ") IS NULL;",
        ) == "t"

    elif service == "redis":

        assert redis(
            restored, "GET", "upgrade-original"
        ) == baseline

        assert redis(
            restored, "EXISTS", "upgrade-new"
        ) == "0"

    else:

        assert kafka_metadata(restored) == baseline

        kafka_read(restored, ["before-upgrade"])

        kafka_offset(restored, 1)

    stop(restored)

    print("[PASS] Pre-upgrade rollback data verified")

    result = dict(
        originalVersion=original_version,
        reviewedVersion=upgraded_version,
        originalImageId=original_image,
        reviewedImageId=reviewed_image,
        disposableVolumeUpgradePassed=True,
        existingDataPreserved=True,
        newWritesVerified=True,
        rollbackPassed=True,
        preUpgradeSnapshotRestored=True,
        postUpgradeWritesExcludedFromRollback=True,
    )

    if service == "postgres":
        result["tablesCompared"] = len(baseline)
        result["originalTableFingerprints"] = baseline

    if service == "kafka":
        result["metadataVersionPreserved"] = baseline
        result["metadataUpgradeFinalized"] = False

    return result

def cleanup_service(service):

    for name in sorted(created_containers.copy()):

        if not name.startswith(
            prefix + "-" + service + "-"
        ):
            continue

        try:

            verify_container(name)

            captured = subprocess.run(
                ["docker", "logs", "--tail", "150", name],
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                errors="replace",
                timeout=30,
            )

            (root / (name + ".log")).write_text(
                redact(captured.stdout)
            )

        except Exception:
            pass

        try:

            verify_container(name)

            docker("rm", "-f", "-v", name)

            created_containers.remove(name)

        except Exception as error:

            cleanup_errors.append(
                redact(error)
            )

    for name in sorted(created_volumes.copy()):

        if not name.startswith(
            prefix + "-" + service + "-"
        ):
            continue

        try:

            verify_volume(name)

            docker("volume", "rm", name)

            created_volumes.remove(name)

        except Exception as error:

            cleanup_errors.append(
                redact(error)
            )

services_to_verify = (
    "postgres", "redis", "kafka"
)

if args.resume_kafka_run:

    assert re.fullmatch(
        "[a-f0-9]{10}",
        args.resume_kafka_run,
    )

    previous_root = (
        project / ".git/phase24/upgrade-verification"
        / args.resume_kafka_run
    )

    previous_summary = json.loads(
        (
            previous_root / "upgrade-summary.json"
        ).read_text()
    )

    assert previous_summary[
        "successfulReleaseRun"
    ] == "e3cac6fc3c"

    assert previous_summary[
        "originalEnvironmentPreserved"
    ]

    assert previous_summary[
        "disposableResourcesRemoved"
    ]

    assert not previous_summary["cleanupErrors"]

    previous_services = previous_summary["services"]

    assert previous_services["kafka"]["status"] == "FAILED"

    for service in ("postgres", "redis"):

        previous_result = previous_services[service]

        assert previous_result["status"] == "PASSED"

        details = previous_result["details"]

        assert details["disposableVolumeUpgradePassed"]
        assert details["existingDataPreserved"]
        assert details["newWritesVerified"]
        assert details["rollbackPassed"]
        assert details["preUpgradeSnapshotRestored"]

        assert details["originalImageId"] == originals[
            "taskmesh-phase22-benchmark-" + service
        ]["imageId"]

        assert details["reviewedImageId"] == candidates[
            service
        ]["imageId"]

        results[service] = dict(
            previous_result,
            evidenceReusedFrom=args.resume_kafka_run,
        )

        print(
            "[PASS] Preserved successful evidence:",
            service,
        )

    services_to_verify = ("kafka",)

    print("[PASS] Kafka-only rehearsal selected")


try:

    for service in services_to_verify:

        print(
            NL + "===== " + service.upper()
            + " UPGRADE AND ROLLBACK =====",
            flush=True,
        )

        try:

            results[service] = dict(
                status="PASSED",
                details=verify_service(service),
            )

        except Exception as error:

            results[service] = dict(
                status="FAILED",
                errorType=type(error).__name__,
                errorMessage=redact(error),
            )

            (root / (service + "-error.log")).write_text(
                redact(traceback.format_exc())
            )

            print("[FAIL]", service, redact(error))

        finally:

            cleanup_service(service)

            save(root / "upgrade-results.json", results)

        if cleanup_errors:
            break

finally:

    for service in ("postgres", "redis", "kafka"):

        cleanup_service(service)

    preserved = False

    try:

        assert original_inventory() == originals

        assert fingerprint() == original_fingerprint

        assert benchmark_sql(
            "SELECT count(*) FROM job_executions;"
        ) == "221"

        assert benchmark_sql(
            "SELECT count(*) FROM execution_leases "
            "WHERE status = 'ACTIVE' "
            "OR released_at IS NULL;"
        ) == "0"

        preserved = True

    except Exception as error:

        cleanup_errors.append(redact(error))

    all_passed = (
        len(results) == 3
        and all(
            item["status"] == "PASSED"
            for item in results.values()
        )
        and preserved
        and not cleanup_errors
        and not created_containers
        and not created_volumes
    )

    summary = dict(
        successfulReleaseRun="e3cac6fc3c",
        resumedFrom=args.resume_kafka_run,
        existingVolumeUpgradeVerified=all_passed,
        rollbackVerified=all_passed,
        originalEnvironmentPreserved=preserved,
        disposableResourcesRemoved=(
            not created_containers
            and not created_volumes
        ),
        cleanupErrors=cleanup_errors,
        services=results,
        deterministicWorkerCoverageVerified=False,
        releaseReady=False,
        productionDeploymentApproved=False,
    )

    save(root / "upgrade-summary.json", summary)

    sections = [
        "===== INFRASTRUCTURE UPGRADE SUMMARY =====",
        json.dumps(summary, indent=2),
    ]

    for path in sorted(root.glob("*-error.log")):

        sections.extend([
            "===== " + path.name + " =====",
            path.read_text(),
        ])


    for logfile in sorted(root.glob("*-kafka-*.log")):

        sections.extend([
            "===== " + logfile.name + " =====",
            logfile.read_text(errors="replace"),
        ])

    sections.extend([
        "===== LOCAL EVIDENCE DIRECTORY =====",
        str(root),
    ])

    destination = (
        Path.home() / "Downloads"
        / "TaskMesh-Infrastructure-Upgrade.txt"
    )

    destination.write_text(
        (NL * 2).join(sections)
    )

    destination.chmod(0o600)

    print(NL + json.dumps(summary, indent=2))

    print("[PASS] Upgrade evidence exported:", destination)
