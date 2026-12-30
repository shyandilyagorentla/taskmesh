import hashlib
import json
import os
import shutil
import subprocess
import time
import traceback
import uuid

import xml.etree.ElementTree as ET

from pathlib import Path

NL = chr(10)

os.umask(0o077)

project = Path(__file__).resolve().parent.parent

os.chdir(project)

run_id = uuid.uuid4().hex[:10]

root = (
    project / ".git/phase24/coverage-stability"
    / run_id
)

root.mkdir(parents=True, exist_ok=False)

target_classes = dict(
    WorkerExecutionClaimClient=46,
    WorkerHeartbeatHttpClient=91,
    WorkerHeartbeatRuntime=41,
    WorkerResultReportingClient=67,
)

new_tests = dict(
    WorkerExecutionClaimClientTest=(
        "shouldHandleControlledTransportFailuresWithoutRetry"
    ),
    WorkerHeartbeatHttpClientTest=(
        "shouldHandleControlledTransportFailuresWithBoundedRetries"
    ),
    WorkerResultReportingClientTest=(
        "shouldHandleControlledTransportFailuresWithStableReportIdentity"
    ),
    WorkerHeartbeatRuntimeTest=(
        "shouldSuppressFinalHeartbeatWhenInterruptedAfterTermination"
    ),
)

report = dict(
    runId=run_id,
    plannedWorkerRuns=3,
    plannedFullRegressionRuns=1,
    workerRuns=[],
    fullRegression=None,
    deterministicWorkerCoverageVerified=False,
    originalEnvironmentPreserved=False,
    releaseReady=False,
    productionDeploymentApproved=False,
)

original_inventory = None

original_fingerprint = None

def save_json(path, data):

    path.write_text(
        json.dumps(data, indent=2) + NL
    )

def capture(arguments):

    return subprocess.check_output(
        arguments,
        text=True,
        cwd=project,
    ).strip()

def execute(arguments, name):

    logfile = root / (name + ".log")

    print(
        NL + "===== " + name.upper() + " =====",
        flush=True,
    )

    with logfile.open("w") as output:

        process = subprocess.Popen(
            arguments,
            cwd=project,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            errors="replace",
        )

        for line in process.stdout:

            output.write(line)

            output.flush()

            if (
                "Tests run:" in line
                or "BUILD SUCCESS" in line
                or "BUILD FAILURE" in line
                or "[ERROR]" in line
            ):

                print(line, end="", flush=True)

        code = process.wait()

    if code:

        raise RuntimeError(
            name + " failed with exit code "
            + str(code)
        )

def original_containers():

    result = dict()

    for name in (
        "taskmesh-postgres",
        "taskmesh-redis",
        "taskmesh-kafka",
        "taskmesh-phase22-benchmark-postgres",
        "taskmesh-phase22-benchmark-redis",
        "taskmesh-phase22-benchmark-kafka",
    ):

        item = json.loads(
            capture(["docker", "inspect", name])
        )[0]

        assert item["State"]["Running"]

        result[name] = dict(
            containerId=item["Id"],
            imageId=item["Image"],
        )

    return result

def benchmark_sql(sql):

    return capture([
        "docker", "exec",
        "-e",
        "PGOPTIONS=-c default_transaction_read_only=on",
        "taskmesh-phase22-benchmark-postgres",
        "psql", "-X", "-v", "ON_ERROR_STOP=1",
        "-U", "taskmesh_benchmark_user",
        "-d", "taskmesh_benchmark",
        "-Atc", sql,
    ])

def fingerprint():

    return benchmark_sql(
        "SELECT md5(string_agg("
        "to_jsonb(e)::text, chr(10) ORDER BY e.id"
        ")) FROM job_executions e;"
    )

def verify_test_reports(module):

    paths = []

    for directory in (
        "surefire-reports",
        "failsafe-reports",
    ):

        paths.extend(
            sorted(
                (
                    project / module
                    / "target" / directory
                ).glob("TEST-*.xml")
            )
        )

    assert paths, module

    totals = dict(
        tests=0,
        failures=0,
        errors=0,
        skipped=0,
    )

    verified = set()

    for path in paths:

        suite = ET.parse(path).getroot()

        for key in totals:

            totals[key] += int(
                suite.get(key, "0")
            )

        suite_name = suite.get("name", "").rsplit(
            ".", 1
        )[-1]

        if module == "worker":

            expected = new_tests.get(suite_name)

            if expected:

                for case in suite.findall("testcase"):

                    if case.get("name") != expected:
                        continue

                    assert case.find("failure") is None
                    assert case.find("error") is None
                    assert case.find("skipped") is None

                    verified.add(expected)

    assert totals["failures"] == 0
    assert totals["errors"] == 0
    assert totals["skipped"] == 0

    minimum = dict(
        common=396,
        backend=2317,
        worker=344,
    )

    assert totals["tests"] >= minimum[module]

    if module == "worker":

        assert verified == set(new_tests.values()), (
            "New deterministic regression tests missing"
        )

        totals["deterministicTestsVerified"] = sorted(
            verified
        )

    return totals

def counters(element):

    result = dict()

    for counter in element.findall("counter"):

        covered = int(counter.get("covered"))

        missed = int(counter.get("missed"))

        result[counter.get("type")] = dict(
            covered=covered,
            missed=missed,
            total=covered + missed,
        )

    return result

def coverage(name):

    source = (
        project / "worker/target/site/jacoco/jacoco.xml"
    )

    assert source.is_file()

    destination = root / (name + "-jacoco.xml")

    shutil.copy2(source, destination)

    document = ET.parse(destination).getroot()

    module = counters(document)

    branch = module["BRANCH"]

    assert branch["total"] == 1379, (
        "Production branch inventory unexpectedly changed"
    )

    assert branch["covered"] >= 1046, (
        "Worker branch coverage below committed baseline"
    )

    classes = dict()

    target_details = dict()

    target_lines = dict()

    for package in document.findall("package"):

        for item in package.findall("class"):

            classname = item.get("name")

            item_counters = counters(item)

            classes[classname] = item_counters

            simple_name = classname.rsplit("/", 1)[-1]

            if simple_name in target_classes:

                target_details[simple_name] = (
                    item_counters
                )

        for item in package.findall("sourcefile"):

            filename = item.get("name")

            if filename.removesuffix(
                ".java"
            ) not in target_classes:

                continue

            key = package.get("name") + "/" + filename

            target_lines[key] = dict(
                (
                    line.get("nr"),
                    dict(
                        covered=int(line.get("cb", "0")),
                        missed=int(line.get("mb", "0")),
                    ),
                )
                for line in item.findall("line")
                if (
                    int(line.get("cb", "0"))
                    + int(line.get("mb", "0"))
                ) > 0
            )

    assert len(target_details) == 4
    assert len(target_lines) == 4

    for classname, minimum in target_classes.items():

        covered = target_details[classname][
            "BRANCH"
        ]["covered"]

        assert covered >= minimum, (
            classname
            + " below previously verified coverage"
        )

        print(
            "[PASS]",
            classname,
            "covered branches:",
            covered,
        )

    result = dict(
        module=module,
        targetClasses=target_details,
        targetBranchLines=target_lines,
        allClassCounters=classes,
        branchCoveragePercent=round(
            branch["covered"] * 100 / branch["total"],
            6,
        ),
        reportSha256=hashlib.sha256(
            destination.read_bytes()
        ).hexdigest(),
    )

    save_json(
        root / (name + "-coverage.json"),
        result,
    )

    print(
        "[PASS] Worker branch coverage:",
        result["branchCoveragePercent"],
        "%",
    )

    return result

def verify_production_sources():

    subprocess.run([
        "git", "diff", "--quiet", "HEAD", "--",
        "common/src/main",
        "backend/src/main",
        "worker/src/main",
        "pom.xml",
        "common/pom.xml",
        "backend/pom.xml",
        "worker/pom.xml",
        "scripts/check-java-coverage.py",
    ], check=True)

    assert not capture([
        "git", "ls-files",
        "--others", "--exclude-standard",
        "--",
        "common/src/main",
        "backend/src/main",
        "worker/src/main",
    ])

def compare_runs(runs):

    reference = runs[0]["coverage"]

    differences = []

    for item in runs[1:]:

        current = item["coverage"]

        changed = []

        for name in sorted(
            set(reference["allClassCounters"])
            | set(current["allClassCounters"])
        ):

            previous = reference[
                "allClassCounters"
            ].get(name, dict()).get("BRANCH")

            observed = current[
                "allClassCounters"
            ].get(name, dict()).get("BRANCH")

            if previous != observed:

                changed.append(dict(
                    classname=name,
                    reference=previous,
                    observed=observed,
                ))

        if (
            changed
            or reference["targetBranchLines"]
                != current["targetBranchLines"]
            or reference["module"]["BRANCH"]
                != current["module"]["BRANCH"]
        ):

            differences.append(dict(
                run=item["name"],
                changedClasses=changed,
                affectedSourceLinesIdentical=(
                    reference["targetBranchLines"]
                    == current["targetBranchLines"]
                ),
                moduleBranchCountersIdentical=(
                    reference["module"]["BRANCH"]
                    == current["module"]["BRANCH"]
                ),
            ))

    return differences

try:

    head = capture(["git", "rev-parse", "HEAD"])

    report["sourceCheckpoint"] = head

    subprocess.run([
        "git", "merge-base", "--is-ancestor",
        "38fe23ca2dac83c9776762a47d96a39a9a0861d8",
        head,
    ], check=True)

    subprocess.run([
        "git", "diff", "--quiet",
        "38fe23ca2dac83c9776762a47d96a39a9a0861d8", "HEAD", "--",
        "common/src/main",
        "backend/src/main",
        "worker/src/main",
        "scripts/check-java-coverage.py",
    ], check=True)

    verify_production_sources()

    original_inventory = original_containers()

    original_fingerprint = fingerprint()

    assert benchmark_sql(
        "SELECT count(*) FROM job_executions;"
    ) == "221"

    print("[PASS] Original environment verified")

    maven = [
        "./mvnw",
        "-B",
        "-Dstyle.color=never",
        "-Pcoverage",
    ]

    # Exactly three predeclared independent runs.
    for index in range(1, 4):

        name = "worker-regression-" + str(index)

        begin = time.monotonic()

        try:

            execute(
                maven + [
                    "-pl", "worker",
                    "-am",
                    "clean", "verify",
                ],
                name,
            )

            item = dict(
                name=name,
                status="PASSED",
                durationSeconds=round(
                    time.monotonic() - begin, 3
                ),
                common=verify_test_reports("common"),
                worker=verify_test_reports("worker"),
                coverage=coverage(name),
            )

            report["workerRuns"].append(item)

            print("[PASS]", name)

        except Exception as error:

            report["workerRuns"].append(dict(
                name=name,
                status="FAILED",
                error=str(error),
            ))

            (root / (name + "-error.log")).write_text(
                traceback.format_exc()
            )

            print("[FAIL]", name, str(error))

        save_json(
            root / "coverage-stability-summary.json",
            report,
        )

    assert len(report["workerRuns"]) == 3

    assert all(
        item["status"] == "PASSED"
        for item in report["workerRuns"]
    ), "One or more planned worker regressions failed"

    worker_differences = compare_runs(
        report["workerRuns"]
    )

    report["workerRunDifferences"] = worker_differences

    # Full independent reactor verification.
    execute(
        maven + ["clean", "verify"],
        "complete-java-regression",
    )

    modules = dict(
        (module, verify_test_reports(module))
        for module in ("common", "backend", "worker")
    )

    full = dict(
        name="complete-java-regression",
        status="PASSED",
        modules=modules,
        totalJavaTests=sum(
            item["tests"]
            for item in modules.values()
        ),
        coverage=coverage(
            "complete-java-regression"
        ),
    )

    report["fullRegression"] = full

    execute(
        [
            "python3",
            "scripts/check-java-coverage.py",
            "--output",
            str(root / "java-coverage.json"),
        ],
        "java-coverage-gates",
    )

    report["javaCoverageGatesPassed"] = True

    all_runs = report["workerRuns"] + [full]

    differences = compare_runs(all_runs)

    report["allRunDifferences"] = differences

    assert not worker_differences, (
        "Worker coverage differs between planned runs"
    )

    assert not differences, (
        "Coverage differs in complete reactor regression"
    )

    verify_production_sources()

    report["deterministicWorkerCoverageVerified"] = True

    print("[PASS] Three independent worker runs agree")
    print("[PASS] Complete reactor branch coverage agrees")
    print("[PASS] Four affected source-file branch maps agree")
    print("[PASS] All original coverage gates passed")
    print("[PASS] Production Java sources unchanged")

except Exception as error:

    report["error"] = str(error)

    (root / "verification-error.log").write_text(
        traceback.format_exc()
    )

    print("[FAIL]", str(error))

finally:

    try:

        assert original_inventory is not None

        assert original_containers() == original_inventory

        assert fingerprint() == original_fingerprint

        assert benchmark_sql(
            "SELECT count(*) FROM job_executions;"
        ) == "221"

        assert benchmark_sql(
            "SELECT count(*) FROM execution_leases "
            "WHERE status = 'ACTIVE' "
            "OR released_at IS NULL;"
        ) == "0"

        report["originalEnvironmentPreserved"] = True

        report["benchmarkExecutionsPreserved"] = 221

        report["activeLeases"] = 0

        print("[PASS] Original six containers unchanged")
        print("[PASS] All 221 benchmark records unchanged")

    except Exception as error:

        report["preservationError"] = str(error)

    report["deterministicWorkerCoverageVerified"] = (
        report["deterministicWorkerCoverageVerified"]
        and report["originalEnvironmentPreserved"]
    )

    save_json(
        root / "coverage-stability-summary.json",
        report,
    )

    # Keep full class counters and source-line maps
    # in private local evidence, not the exported summary.
    compact = json.loads(json.dumps(report))

    items = compact["workerRuns"].copy()

    if compact["fullRegression"]:

        items.append(compact["fullRegression"])

    for item in items:

        if "coverage" in item:

            item["coverage"].pop(
                "allClassCounters", None
            )

            item["coverage"].pop(
                "targetBranchLines", None
            )

    sections = [
        "===== WORKER COVERAGE STABILITY SUMMARY =====",
        json.dumps(compact, indent=2),
    ]

    for path in sorted(root.glob("*error.log")):

        sections.extend([
            "===== " + path.name + " =====",
            path.read_text(),
        ])

    if not report["deterministicWorkerCoverageVerified"]:

        for path in sorted(root.glob("*.log")):

            sections.extend([
                "===== " + path.name + " TAIL =====",
                NL.join(
                    path.read_text(
                        errors="replace"
                    ).splitlines()[-100:]
                ),
            ])

    sections.extend([
        "===== LOCAL GIT STATUS =====",
        capture(["git", "status", "--short"]),
        "===== LOCAL EVIDENCE DIRECTORY =====",
        str(root),
    ])

    destination = (
        Path.home()
        / "Downloads"
        / "TaskMesh-Worker-Coverage-Stability.txt"
    )

    destination.write_text(
        (NL * 2).join(sections)
    )

    destination.chmod(0o600)

    print(NL + json.dumps(compact, indent=2))

    print("[PASS] Evidence exported:", destination)

raise SystemExit(
    0 if report["deterministicWorkerCoverageVerified"]
    else 1
)
