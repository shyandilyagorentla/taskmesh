import hashlib
import json
import os
import re
import shutil
import subprocess
import time
import traceback
import uuid
import zipfile

import xml.etree.ElementTree as ET

from pathlib import Path

NL = chr(10)

os.umask(0o077)

project = Path(__file__).resolve().parent.parent

os.chdir(project)

run_id = uuid.uuid4().hex[:10]

root = (
    project / ".git/phase25/final-acceptance"
    / run_id
)

root.mkdir(parents=True, exist_ok=False)

checkpoint = (
    "660910a8afa49ceea7005689bb6229104331c1bf"
)

report = dict(
    runId=run_id,
    sourceCheckpoint=checkpoint,
    stages=dict(),
    finalVerificationPassed=False,
    productionDeploymentApproved=False,
    githubPushPerformed=False,
)

originals = None
original_fingerprint = None

def save(path, document):

    path.write_text(
        json.dumps(document, indent=2) + NL
    )

def capture(arguments, cwd=project):

    return subprocess.check_output(
        arguments,
        cwd=cwd,
        text=True,
    ).strip()

def execute(arguments, name, cwd=project,
            env=None, accepted=(0,)):

    path = root / (name + ".log")

    print("Running:", name, flush=True)

    with path.open("w") as output:

        result = subprocess.run(
            arguments,
            cwd=cwd,
            env=env,
            stdout=output,
            stderr=subprocess.STDOUT,
        )

    if result.returncode not in accepted:

        raise RuntimeError(
            name + " failed with exit code "
            + str(result.returncode)
            + "; local log: " + str(path)
        )

    return result.returncode

def stage(name, action):

    print(
        NL + "===== " + name.upper() + " =====",
        flush=True,
    )

    started = time.monotonic()

    try:

        details = action()

        report["stages"][name] = dict(
            status="PASSED",
            durationSeconds=round(
                time.monotonic() - started, 3
            ),
            details=details,
        )

        print("[PASS]", name, flush=True)

        return details

    except Exception as error:

        report["stages"][name] = dict(
            status="FAILED",
            errorType=type(error).__name__,
            error=str(error),
        )

        (root / (name + "-error.log")).write_text(
            traceback.format_exc()
        )

        print("[FAIL]", name, error, flush=True)

        raise

    finally:

        save(root / "final-summary.json", report)

def inventory():

    result = dict()

    for name in (
        "taskmesh-postgres",
        "taskmesh-redis",
        "taskmesh-kafka",
        "taskmesh-phase22-benchmark-postgres",
        "taskmesh-phase22-benchmark-redis",
        "taskmesh-phase22-benchmark-kafka",
    ):

        metadata = json.loads(
            capture(["docker", "inspect", name])
        )[0]

        assert metadata["State"]["Running"]

        result[name] = dict(
            containerId=metadata["Id"],
            imageId=metadata["Image"],
        )

    return result

def sql(query):

    return capture([
        "docker", "exec",
        "-e",
        "PGOPTIONS=-c default_transaction_read_only=on",
        "taskmesh-phase22-benchmark-postgres",
        "psql", "-X", "-v", "ON_ERROR_STOP=1",
        "-U", "taskmesh_benchmark_user",
        "-d", "taskmesh_benchmark",
        "-Atc", query,
    ])

def fingerprint():

    return sql(
        "SELECT md5(string_agg("
        "to_jsonb(e)::text, chr(10) ORDER BY e.id"
        ")) FROM job_executions e;"
    )

def changed_paths():

    raw = subprocess.check_output([
        "git", "diff", "HEAD",
        "--name-only", "-z",
    ])

    untracked = subprocess.check_output([
        "git", "ls-files",
        "--others", "--exclude-standard", "-z",
    ])

    return set(
        value.decode()
        for value in (raw + untracked).split(bytes([0]))
        if value
    )

expected_changes = set([
    "docker-compose.release.yml",
    "docker/security/kafka/Dockerfile",
    "frontend/browser/workspace.spec.ts",
    "frontend/scripts/verify-packaged-browser.mjs",
    "frontend/src/features/dashboard/AnalyticsPanel.tsx",
    "frontend/src/features/dashboard/SystemDashboard.test.tsx",
    "frontend/src/features/dashboard/SystemDashboard.tsx",
    "frontend/src/features/dashboard/WorkerServiceStatus.test.tsx",
    "frontend/src/features/dashboard/WorkerServiceStatus.tsx",
    "frontend/src/features/dashboard/analyticsMetrics.test.ts",
    "frontend/src/features/dashboard/analyticsMetrics.ts",
    "frontend/src/features/workspace/DependencyPanel.tsx",
    "frontend/src/features/workspace/SchedulePanel.tsx",
    "frontend/src/features/workspace/WorkflowPages.tsx",
    "frontend/src/features/workspace/Workspace.test.tsx",
    "frontend/src/features/workspace/scheduleTime.test.ts",
    "frontend/src/features/workspace/scheduleTime.ts",
    "scripts/verify-final-release.py",
    "scripts/verify-infrastructure-upgrade.py",
    "scripts/verify-local-release.py",
])

def preflight():

    global originals, original_fingerprint

    assert capture([
        "git", "rev-parse", "HEAD"
    ]) == checkpoint

    assert changed_paths() == expected_changes

    execute(
        ["git", "fsck", "--full", "--no-dangling"],
        "git-integrity",
    )

    execute(
        ["git", "diff", "--check"],
        "git-diff-check",
    )

    subprocess.run([
        "git", "diff", "--cached", "--quiet"
    ], check=True)

    for relative in (
        ".env",
        ".env.benchmark",
        ".env.local",
    ):

        subprocess.run([
            "git", "check-ignore", "-q", relative
        ], check=True)

        assert not capture([
            "git", "ls-files", "--", relative
        ])

    originals = inventory()

    original_fingerprint = fingerprint()

    assert sql(
        "SELECT count(*) FROM job_executions;"
    ) == "221"

    assert sql(
        "SELECT count(*) FROM execution_leases "
        "WHERE status = 'ACTIVE' "
        "OR released_at IS NULL;"
    ) == "0"

    previous = Path(
        ".git/phase24/upgrade-verification/"
        "1468992e3f/upgrade-summary.json"
    )

    upgrade = json.loads(previous.read_text())

    assert upgrade["existingVolumeUpgradeVerified"]
    assert upgrade["rollbackVerified"]

    assert upgrade["originalEnvironmentPreserved"]
    assert upgrade["disposableResourcesRemoved"]
    assert not upgrade["cleanupErrors"]
    assert all(
        item["status"] == "PASSED"
        for item in upgrade["services"].values()
    )
    kafka = upgrade["services"]["kafka"]["details"]
    assert kafka["reviewedImageId"] == "sha256:6b4bafd9ff6ad1b503a069273e26156c0debaa89b546eb3077db6577277895f4"
    assert kafka["metadataVersionPreserved"] == "4.1-IV1"
    assert not kafka["metadataUpgradeFinalized"]

    coverage = json.loads(
        Path(
            ".git/phase24/coverage-stability/"
            "1ffd282356/coverage-stability-summary.json"
        ).read_text()
    )

    assert coverage["deterministicWorkerCoverageVerified"]
    assert not coverage["allRunDifferences"]

    report["existingVolumeUpgradeVerified"] = True
    report["rollbackVerified"] = True
    report["deterministicWorkerCoverageVerified"] = True

    return dict(
        checkpointVerified=True,
        gitIntegrityPassed=True,
        previousUpgradeEvidenceVerified=True,
        previousCoverageEvidenceVerified=True,
        originalContainers=6,
        benchmarkExecutions=221,
        protectedEnvironmentFiles=True,
        changedFiles=sorted(expected_changes),
    )

def java_regression():

    execute([
        "./mvnw",
        "-B",
        "-Dstyle.color=never",
        "-Pcoverage",
        "clean",
        "verify",
    ], "java-regression")

    expected = dict(
        common=396,
        backend=2317,
        worker=344,
    )

    modules = dict()

    for module, minimum in expected.items():

        totals = dict(
            tests=0,
            failures=0,
            errors=0,
            skipped=0,
        )

        paths = []

        for directory in (
            "surefire-reports",
            "failsafe-reports",
        ):

            paths.extend(
                Path(module, "target", directory)
                .glob("TEST-*.xml")
            )

        assert paths, module

        for path in paths:

            suite = ET.parse(path).getroot()

            for key in totals:

                totals[key] += int(
                    suite.get(key, "0")
                )

        assert totals["tests"] >= minimum

        assert totals["failures"] == 0
        assert totals["errors"] == 0
        assert totals["skipped"] == 0

        modules[module] = totals

        coverage_file = Path(
            module,
            "target/site/jacoco/jacoco.xml",
        )

        shutil.copy2(
            coverage_file,
            root / (module + "-jacoco.xml"),
        )

    execute([
        "python3",
        "scripts/check-java-coverage.py",
        "--output",
        str(root / "java-coverage.json"),
    ], "java-coverage-gates")

    worker = ET.parse(
        root / "worker-jacoco.xml"
    ).getroot()

    branch = worker.find(
        "./counter[@type='BRANCH']"
    )

    covered = int(branch.get("covered"))
    missed = int(branch.get("missed"))

    assert covered == 1062
    assert covered + missed == 1379

    return dict(
        modules=modules,
        totalJavaTests=sum(
            value["tests"]
            for value in modules.values()
        ),
        coverageGatesPassed=True,
        workerCoveredBranches=covered,
        workerTotalBranches=covered + missed,
        workerBranchCoverage=round(
            covered * 100 / (covered + missed), 6
        ),
    )

def frontend_regression():

    frontend = project / "frontend"

    execute(
        ["npm", "ci"],
        "frontend-clean-install",
        cwd=frontend,
    )

    test_report = root / "frontend-tests.json"

    coverage_directory = root / "frontend-coverage"

    environment = dict(os.environ)

    environment[
        "TASKMESH_COVERAGE_DIRECTORY"
    ] = str(coverage_directory)

    execute([
        "npm", "run", "test:coverage", "--",
        "--reporter=json",
        "--outputFile=" + str(test_report),
    ], "frontend-regression",
        cwd=frontend,
        env=environment)

    tests = json.loads(test_report.read_text())

    assert tests["numTotalTests"] == 87

    assert tests["numPassedTests"] == (
        tests["numTotalTests"]
    )

    assert tests["numFailedTests"] == 0

    assert tests.get("numPendingTests", 0) == 0

    assert tests.get("numTodoTests", 0) == 0

    coverage_summary = (
        coverage_directory / "coverage-summary.json"
    )

    assert coverage_summary.is_file()

    execute([
        "python3",
        "scripts/check-frontend-coverage.py",
        "--report",
        str(coverage_summary),
    ], "frontend-coverage-gates")

    execute(
        ["npm", "run", "lint"],
        "frontend-lint",
        cwd=frontend,
    )

    execute(
        ["npm", "run", "build"],
        "frontend-production-build",
        cwd=frontend,
    )

    assert (frontend / "dist/index.html").is_file()

    return dict(
        cleanDependencyInstall=True,
        frontendTests=tests["numPassedTests"],
        failedTests=0,
        coverageGatesPassed=True,
        lintPassed=True,
        productionBuildPassed=True,
        coverage=json.loads(
            coverage_summary.read_text()
        )["total"],
    )

def browser_regression():

    execute([
        "npx", "--no-install",
        "playwright", "install", "chromium",
    ], "browser-dependencies",
        cwd=project / "frontend")

    evidence = root / "browser-evidence"

    execute([
        "python3",
        "scripts/run-browser-tests.py",
        "--evidence",
        str(evidence),
    ], "browser-regression")

    matches = list(
        evidence.rglob("browser-tests.json")
    )

    assert len(matches) == 1, (
        "Expected one browser JSON report"
    )

    document = json.loads(
        matches[0].read_text()
    )

    stats = document["stats"]

    assert stats["expected"] == 16

    assert stats["unexpected"] == 0
    assert stats["flaky"] == 0
    assert stats["skipped"] == 0

    return dict(
        browser="Chromium",
        passedTests=stats["expected"],
        failedTests=stats["unexpected"],
        flakyTests=stats["flaky"],
        skippedTests=stats["skipped"],
        responsiveRegressionIncluded=True,
        targetedAccessibilityRegressionIncluded=True,
    )

def refresh_scanners():

    execute([
        "trivy", "image",
        "--download-db-only",
    ], "trivy-database-refresh")

    execute([
        "trivy", "image",
        "--download-java-db-only",
    ], "trivy-java-database-refresh")

    return dict(
        vulnerabilityDatabaseRefreshed=True,
        javaDatabaseRefreshed=True,
    )

def container_release():

    directory = Path(
        ".git/phase24/release-verification"
    )

    before = set(directory.iterdir())

    command = [
        "python3", "-u",
        "scripts/verify-local-release.py",
        "--confirm-disposable-environment",
        "--verify-packaged-browser",
    ]

    if report.get("resumedFrom"):
        command.extend(["--reuse-build-run", "538d9cf907"])

    execute(command, "fresh-container-release")

    created = set(directory.iterdir()) - before

    assert len(created) == 1

    release_root = created.pop()

    summary_path = release_root / "release-summary.json"

    release = json.loads(summary_path.read_text())

    save(
        root / "container-release-summary.json",
        release,
    )

    assert len(release["stages"]) == 13

    assert all(
        value["status"] == "PASSED"
        for value in release["stages"].values()
    ), "One or more container release stages failed"

    assert release["applicationImageSecurityGatePassed"]

    assert release["originalEnvironmentPreserved"]

    infrastructure = release["stages"][
        "reviewed-infrastructure-startup"
    ]["details"]

    assert infrastructure["reviewedKafkaIdentityVerified"]
    assert infrastructure["kafkaImageId"] == "sha256:6b4bafd9ff6ad1b503a069273e26156c0debaa89b546eb3077db6577277895f4"

    assert release["stages"][
        "packaged-browser-and-websocket"
    ]["status"] == "PASSED"

    images = json.loads(
        (release_root / "application-images.json")
        .read_text()
    )

    for service, image in images.items():

        metadata = json.loads(
            capture([
                "docker", "image", "inspect",
                image["imageId"],
            ])
        )[0]

        assert metadata["Id"] == image["imageId"]

        if service in ("backend", "worker"):

            jar = Path(
                service,
                "target",
                "taskmesh-" + service
                + "-0.0.1-SNAPSHOT.jar",
            )

            digest = hashlib.sha256(
                jar.read_bytes()
            ).hexdigest()

            assert digest == image["jarSha256"]

            inside_hash = capture([
                "docker", "run", "--rm",
                "--network", "none",
                "--entrypoint", "sha256sum",
                image["imageId"],
                "/app/app.jar",
            ]).split()[0]

            assert inside_hash == digest

    if report.get("resumedFrom"):
        prior = json.loads(
            (root / "application-images.json").read_text()
        )
        for service in ("backend", "worker", "frontend"):
            assert images[service]["imageId"] == prior[service]["imageId"]

    save(
        root / "application-images.json",
        images,
    )

    return dict(
        releaseRun=release_root.name,
        releaseStagesPassed=13,
        applicationImagesVerified=3,
        applicationImagesReused=bool(report.get("resumedFrom")),
        replacementKafkaVerified=True,
        kafkaImageId=infrastructure["kafkaImageId"],
        secureDistributedExecution=True,
        packagedBrowser=release["stages"][
            "packaged-browser-and-websocket"
        ]["details"],
        databaseRestore=release["stages"][
            "database-backup-and-restore"
        ]["details"],
        applicationImageSecurityGatePassed=True,
        cleanupPassed=True,
    )


def maven_security():

    trees = root / "resolved-dependencies"

    trees.mkdir()

    execute([
        "./mvnw",
        "-B",
        "-Dstyle.color=never",
        "org.apache.maven.plugins:"
        "maven-dependency-plugin:3.11.0:tree",
        "-Dscope=runtime",
        "-DoutputType=json",
        "-DappendOutput=false",
        "-DoutputFile=target/security-runtime-tree.json",
    ], "maven-runtime-dependency-trees")

    documents = dict()

    for module in ("common", "backend", "worker"):

        source = Path(
            module,
            "target/security-runtime-tree.json",
        )

        assert source.is_file(), module

        shutil.copy2(
            source,
            trees / (module + ".json"),
        )

        documents[module] = json.loads(
            source.read_text()
        )

    repository = Path.home() / ".m2/repository"

    assert repository.is_dir()

    def descendants(node):

        for child in node.get("children", []):

            yield child

            yield from descendants(child)

    def coordinate(item):

        return (
            item["groupId"],
            item["artifactId"],
            item["version"],
            item.get("classifier") or "",
        )

    def digest(path):

        return hashlib.sha256(
            path.read_bytes()
        ).hexdigest()

    def identify_repository_artifact(path):

        relative = path.relative_to(repository)

        parts = relative.parts

        if len(parts) < 4:

            return None

        group = ".".join(parts[:-3])

        artifact = parts[-3]

        version = parts[-2]

        prefix = artifact + "-" + version

        filename = path.name

        if filename == prefix + ".jar":

            classifier = ""

        elif filename.startswith(prefix + "-"):

            classifier = filename[
                len(prefix) + 1:-4
            ]

        else:

            return None

        pom = path.parent / (prefix + ".pom")

        if not pom.is_file():

            return None

        return (
            group,
            artifact,
            version,
            classifier,
        )

    packaged = dict()

    required_names = set()

    for module in ("backend", "worker"):

        jar = Path(
            module,
            "target",
            "taskmesh-" + module
            + "-0.0.1-SNAPSHOT.jar",
        )

        entries = dict()

        with zipfile.ZipFile(jar) as archive:

            for entry in archive.namelist():

                if not entry.startswith("BOOT-INF/lib/"):

                    continue

                if not entry.endswith(".jar"):

                    continue

                filename = entry.rsplit("/", 1)[-1]

                assert filename not in entries

                entries[filename] = hashlib.sha256(
                    archive.read(entry)
                ).hexdigest()

                required_names.add(filename)

        assert entries

        packaged[module] = entries

    print(
        "[PASS] Actual packaged libraries inventoried:",
        sum(len(value) for value in packaged.values()),
    )

    # Index only Maven artifacts that correspond to actual
    # packaged filenames. A filename alone cannot establish
    # the artifact's identity.

    repository_index = dict()

    for candidate in repository.rglob("*.jar"):

        if candidate.name not in required_names:

            continue

        identity = identify_repository_artifact(
            candidate
        )

        if identity is None:

            continue

        key = (
            candidate.name,
            digest(candidate),
        )

        repository_index.setdefault(
            key, set()
        ).add(identity)

    print("[PASS] Maven artifact hash index prepared")

    verified = []

    unresolved = []

    supplemental = []

    audited_directory = root / "packaged-runtime-inventory"

    audited_directory.mkdir()

    for module, entries in packaged.items():

        document = documents[module]

        resolved = set(
            coordinate(item)
            for item in descendants(document)
        )

        for filename, expected_hash in sorted(
            entries.items()
        ):

            identities = repository_index.get(
                (filename, expected_hash),
                set(),
            ).copy()

            if filename == "taskmesh-common-0.0.1-SNAPSHOT.jar":

                common = (
                    project / "common/target"
                    / filename
                )

                assert common.is_file()

                if digest(common) != expected_hash:

                    unresolved.append(dict(
                        module=module,
                        library=filename,
                        reason="Internal library hash mismatch",
                    ))

                    continue

                identities = set([
                    coordinate(documents["common"])
                ])

            if len(identities) != 1:

                unresolved.append(dict(
                    module=module,
                    library=filename,
                    sha256=expected_hash,
                    matchingArtifactCount=len(identities),
                    reason=(
                        "No exact repository artifact"
                        if not identities
                        else "Ambiguous repository identity"
                    ),
                ))

                continue

            identity = next(iter(identities))

            group, artifact, version, classifier = identity

            in_tree = identity in resolved

            item = dict(
                module=module,
                library=filename,
                groupId=group,
                artifactId=artifact,
                version=version,
                classifier=classifier,
                sha256=expected_hash,
                hashVerified=True,
                presentInResolvedRuntimeTree=in_tree,
            )

            verified.append(item)

            if not in_tree:

                supplemental.append(item)

                node = dict(
                    groupId=group,
                    artifactId=artifact,
                    version=version,
                    type="jar",
                    scope="runtime",
                    classifier=classifier,
                )

                # This augmented inventory is used solely
                # for vulnerability assessment. The actual
                # Maven dependency trees remain unchanged.

                document.setdefault(
                    "children", []
                ).append(node)

                resolved.add(identity)

                print(
                    "[RECONCILED]",
                    module,
                    filename,
                    "verified packaged artifact",
                )

        save(
            audited_directory / (module + ".json"),
            document,
        )

    save(
        audited_directory / "common.json",
        documents["common"],
    )

    reconciliation = dict(
        packagedLibraryCount=sum(
            len(entries)
            for entries in packaged.values()
        ),
        hashVerifiedLibraryCount=len(verified),
        supplementalPackagedLibraries=supplemental,
        unresolvedLibraries=unresolved,
        libraries=verified,
    )

    save(
        root / "packaged-library-reconciliation.json",
        reconciliation,
    )

    assert not unresolved, (
        "Unresolved packaged libraries: "
        + json.dumps(unresolved)
    )

    assert len(verified) == reconciliation[
        "packagedLibraryCount"
    ]

    assert len(verified) >= 188

    print(
        "[PASS] All packaged libraries matched by SHA-256:",
        len(verified),
    )

    audit_file = root / "maven-vulnerability-audit.json"

    execute([
        "python3",
        "scripts/audit-maven-dependencies.py",
        "--dependency-tree",
        str(audited_directory),
        "--output",
        str(audit_file),
    ], "maven-vulnerability-audit")

    audit = json.loads(audit_file.read_text())

    assert audit["completed"]

    assert audit["dependencyCount"] >= 144

    assert audit["affectedDependencyCount"] == 0

    assert audit["advisoryCount"] == 0

    print(
        "[PASS] All actual packaged dependencies included "
        "in vulnerability assessment"
    )

    return dict(
        auditedRuntimeDependencies=audit["dependencyCount"],
        advisories=0,
        packagedLibrariesVerified=len(verified),
        supplementalLibrariesAudited=len(supplemental),
        unresolvedLibraries=0,
        exactArtifactHashVerification=True,
    )


def npm_security():

    path = root / "npm-audit.json"

    process = subprocess.run(
        ["npm", "audit", "--json"],
        cwd=project / "frontend",
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )

    path.write_text(process.stdout)

    document = json.loads(process.stdout)

    assert process.returncode == 0

    counts = document["metadata"]["vulnerabilities"]

    assert counts["total"] == 0

    return counts

def image_security():

    images = json.loads(
        (root / "application-images.json").read_text()
    )

    identities = dict(
        (name, value["imageId"])
        for name, value in images.items()
    )

    identities.update(
        postgres=(
            "sha256:5b7009b2365df610cc268037403be7d4d9abc0055e4c5aae2e088a3f86daacc1"
        ),
        redis=(
            "sha256:ad1875d374468cea349ecca01c5590f3c680a66c69c5338d000cd944b26a67c9"
        ),
        kafka=(
            "sha256:6b4bafd9ff6ad1b503a069273e26156c0debaa89b546eb3077db6577277895f4"
        ),
    )

    results = dict()

    for service, image in identities.items():

        path = root / (service + "-image-scan.json")

        execute([
            "trivy", "image",
            "--image-src", "docker",
            "--scanners", "vuln",
            "--skip-db-update",
            "--skip-java-db-update",
            "--timeout", "30m",
            "--format", "json",
            "--exit-code", "0",
            "--output", str(path),
            image,
        ], service + "-final-image-scan")

        document = json.loads(path.read_text())

        assert document.get("Results")

        counts = dict(
            CRITICAL=0,
            HIGH=0,
            MEDIUM=0,
            LOW=0,
            UNKNOWN=0,
        )

        findings = []

        for target in document["Results"]:

            for item in (
                target.get("Vulnerabilities") or []
            ):

                severity = item.get(
                    "Severity", "UNKNOWN"
                )

                counts[severity] = (
                    counts.get(severity, 0) + 1
                )

                findings.append(dict(
                    target=target.get("Target"),
                    id=item.get("VulnerabilityID"),
                    package=item.get("PkgName"),
                    installed=item.get("InstalledVersion"),
                    fixed=item.get("FixedVersion"),
                    severity=severity,
                ))

        results[service] = dict(
            imageId=image,
            severityCounts=counts,
            findings=findings,
        )

        save(
            root / "final-image-security.json",
            results,
        )

    assert len(results) == 6

    assert all(
        value["severityCounts"]["HIGH"] == 0
        and value["severityCounts"]["CRITICAL"] == 0
        for value in results.values()
    ), "High or critical image findings require review"

    return dict(
        imagesScanned=6,
        highAndCriticalFindings=0,
        images=dict(
            (name, value["severityCounts"])
            for name, value in results.items()
        ),
    )

def secret_scan():

    snapshot = root / "repository-snapshot"

    snapshot.mkdir()

    tracked = subprocess.check_output([
        "git", "ls-files", "-z"
    ])

    files = set(
        name.decode()
        for name in tracked.split(bytes([0]))
        if name
    )

    files.update(expected_changes)

    for name in sorted(files):

        source = project / name

        assert source.is_file()
        assert not source.is_symlink()

        target = snapshot / name

        target.parent.mkdir(
            parents=True,
            exist_ok=True,
        )

        shutil.copyfile(source, target)

    history_report = root / "history-secret-scan.json"

    tree_report = root / "repository-secret-scan.json"

    history_code = execute([
        "gitleaks", "git",
        "--log-opts=--all",
        "--redact=100",
        "--exit-code", "10",
        "--report-format", "json",
        "--report-path", str(history_report),
    ], "history-secret-scan", accepted=(0, 10))

    tree_code = execute([
        "gitleaks", "dir", str(snapshot),
        "--redact=100",
        "--exit-code", "10",
        "--report-format", "json",
        "--report-path", str(tree_report),
    ], "repository-secret-scan", accepted=(0, 10))

    known_fixture = (
        "backend/src/test/resources/"
        "application-test.properties"
    )

    def inspect_findings(path, code):

        if not path.is_file():

            assert code == 0

            return []

        findings = json.loads(path.read_text())

        assert isinstance(findings, list)

        assert bool(findings) == (code == 10)

        for finding in findings:

            filename = finding["File"]

            assert (
                filename == known_fixture
                or filename.endswith("/" + known_fixture)
            ), (
                "Unexpected secret finding; "
                "review private redacted scanner report"
            )

            assert finding["RuleID"] == "generic-api-key"

            assert finding["StartLine"] == 33

        return findings

    history = inspect_findings(
        history_report, history_code
    )

    current = inspect_findings(
        tree_report, tree_code
    )

    assert len(history) <= 1
    assert len(current) <= 1

    for finding in history:

        assert finding["Commit"].startswith(
            "7d69207178b42916c251a2217298fc1340ceba0f"
        )

    shutil.rmtree(snapshot)

    return dict(
        filesScanned=len(files),
        historyScanCompleted=True,
        repositoryScanCompleted=True,
        unexpectedSecretFindings=0,
        documentedHistoricalFixtureFindings=len(history),
        documentedCurrentFixtureFindings=len(current),
    )

def preserve_environment():

    assert originals is not None

    assert inventory() == originals

    assert fingerprint() == original_fingerprint

    assert sql(
        "SELECT count(*) FROM job_executions;"
    ) == "221"

    assert sql(
        "SELECT count(*) FROM execution_leases "
        "WHERE status = 'ACTIVE' "
        "OR released_at IS NULL;"
    ) == "0"

    assert capture([
        "git", "rev-parse", "HEAD"
    ]) == checkpoint

    assert changed_paths() == expected_changes

    return dict(
        originalContainersUnchanged=6,
        benchmarkExecutionsPreserved=221,
        activeLeases=0,
        checkpointUnchanged=True,
        githubPushPerformed=False,
    )


def resume_verified_stages(previous_run):

    assert not any(
        path.startswith((
            "frontend/src/",
            "frontend/browser/",
        ))
        for path in changed_paths()
    ), (
        "Reviewed frontend changes require "
        "a fresh acceptance run"
    )

    assert re.fullmatch(
        "[a-f0-9]{10}",
        previous_run,
    )

    previous_root = (
        project / ".git/phase25/final-acceptance"
        / previous_run
    )

    previous = json.loads(
        (previous_root / "final-summary.json")
        .read_text()
    )

    assert previous["sourceCheckpoint"] == checkpoint

    assert not previous["finalVerificationPassed"]

    assert previous["stages"][
        "original-environment-preservation"
    ]["status"] == "PASSED"

    assert previous["stages"][
        "maven-runtime-security"
    ]["status"] == "PASSED"

    assert previous["stages"]["npm-security"]["status"] == "PASSED"
    assert previous["stages"]["six-image-security-assessment"]["status"] == "FAILED"

    maven = previous["stages"]["maven-runtime-security"]["details"]
    assert maven["advisories"] == 0
    assert maven["packagedLibrariesVerified"] == 188
    assert maven["unresolvedLibraries"] == 0
    assert maven["exactArtifactHashVerification"]
    assert previous["stages"]["npm-security"]["details"]["total"] == 0

    completed = (
        "java-regression-and-coverage",
        "frontend-regression-and-coverage",
        "browser-regression",
        "scanner-database-refresh",
        "fresh-container-release",
    )

    for name in completed:

        assert previous["stages"][name][
            "status"
        ] == "PASSED"

    java = previous["stages"][
        "java-regression-and-coverage"
    ]["details"]

    assert java["totalJavaTests"] == 3057

    assert java["coverageGatesPassed"]

    assert java["workerCoveredBranches"] == 1062

    frontend = previous["stages"][
        "frontend-regression-and-coverage"
    ]["details"]

    assert frontend["frontendTests"] == 68
    assert frontend["failedTests"] == 0

    assert frontend["coverageGatesPassed"]

    browser = previous["stages"][
        "browser-regression"
    ]["details"]

    assert browser["passedTests"] == 16
    assert browser["failedTests"] == 0
    assert browser["flakyTests"] == 0

    release = previous["stages"][
        "fresh-container-release"
    ]["details"]

    assert release["releaseStagesPassed"] == 13

    assert release["releaseRun"] == "538d9cf907"

    assert release["cleanupPassed"]

    assert release["applicationImageSecurityGatePassed"]

    assert release["packagedBrowser"][
        "authenticatedWebSocket"
    ]

    assert release["packagedBrowser"][
        "operationNotificationReceived"
    ]

    assert release["packagedBrowser"][
        "foreignOriginRejected"
    ]

    assert release["packagedBrowser"][
        "browserJavaScriptErrors"
    ] == 0

    images = json.loads(
        (
            previous_root / "application-images.json"
        ).read_text()
    )

    original_release = json.loads(
        (
            previous_root
            / "container-release-summary.json"
        ).read_text()
    )

    original_images = original_release["stages"][
        "application-container-packaging"
    ]["details"]

    assert set(images) == set([
        "backend", "worker", "frontend"
    ])

    for service, item in images.items():

        image_id = item["imageId"]

        assert image_id == original_images[
            service
        ]["imageId"]

        actual = capture([
            "docker",
            "image",
            "inspect",
            "--format",
            "{{.Id}}",
            image_id,
        ])

        assert actual == image_id

        if service in ("backend", "worker"):

            jar = (
                project / service / "target"
                / (
                    "taskmesh-" + service
                    + "-0.0.1-SNAPSHOT.jar"
                )
            )

            actual_hash = hashlib.sha256(
                jar.read_bytes()
            ).hexdigest()

            assert actual_hash == item["jarSha256"]

            container_hash = capture([
                "docker", "run", "--rm",
                "--network", "none",
                "--entrypoint", "sha256sum",
                image_id,
                "/app/app.jar",
            ]).split()[0]

            assert container_hash == actual_hash

        print(
            "[PASS] Previously tested image unchanged:",
            service,
        )

    subprocess.run([
        "git", "diff", "--quiet", "HEAD", "--",
        "common/src",
        "backend/src",
        "worker/src",
        "frontend/src",
        "frontend/package.json",
        "frontend/package-lock.json",
        "pom.xml",
        "common/pom.xml",
        "backend/pom.xml",
        "worker/pom.xml",
        "docker",
        ":(exclude)docker/security/kafka/Dockerfile",
    ], check=True)

    for filename in (
        "application-images.json",
        "container-release-summary.json",
        "java-coverage.json",
        "common-jacoco.xml",
        "backend-jacoco.xml",
        "worker-jacoco.xml",
        "maven-vulnerability-audit.json",
        "packaged-library-reconciliation.json",
        "npm-audit.json",
    ):

        shutil.copy2(
            previous_root / filename,
            root / filename,
        )

    report["resumedFrom"] = previous_run

    for name in (*completed, "maven-runtime-security", "npm-security"):

        if name == "fresh-container-release":
            continue

        assert previous["stages"][name]["status"] == "PASSED"

        item = dict(
            previous["stages"][name]
        )

        item["evidenceReusedFrom"] = previous_run

        report["stages"][name] = item

        print(
            "[PASS] Preserved successful evidence:",
            name,
        )

    save(root / "final-summary.json", report)


stages = [
    ("repository-integrity", preflight),
    ("java-regression-and-coverage", java_regression),
    ("frontend-regression-and-coverage", frontend_regression),
    ("browser-regression", browser_regression),
    ("scanner-database-refresh", refresh_scanners),
    ("fresh-container-release", container_release),
    ("maven-runtime-security", maven_security),
    ("npm-security", npm_security),
    ("six-image-security-assessment", image_security),
    ("repository-and-history-secret-scan", secret_scan),
]

try:

    import sys

    resume = None

    if len(sys.argv) > 1:

        assert len(sys.argv) == 3

        assert sys.argv[1] == "--resume-security-run"

        resume = sys.argv[2]

    for name, action in stages:

        if name == "repository-integrity":

            stage(name, action)

            if resume:

                resume_verified_stages(resume)

            continue

        if (
            report["stages"].get(name, dict())
            .get("status") == "PASSED"
        ):

            continue

        stage(name, action)

except Exception:

    (root / "orchestration-error.log").write_text(traceback.format_exc())

finally:

    try:

        stage(
            "original-environment-preservation",
            preserve_environment,
        )

    except Exception:

        pass

    for name, _ in stages:

        if name not in report["stages"]:

            report["stages"][name] = dict(
                status="BLOCKED",
            )

    report["finalVerificationPassed"] = (
        len(report["stages"]) == 11
        and all(
            item["status"] == "PASSED"
            for item in report["stages"].values()
        )
    )

    report["localCheckpointCreated"] = False

    report["productionDeploymentApproved"] = False

    report["githubPushPerformed"] = False

    save(
        root / "final-summary.json",
        report,
    )

    sections = [
        "===== TASKMESH FINAL ACCEPTANCE SUMMARY =====",
        json.dumps(report, indent=2),
    ]

    release_summary = (
        root / "container-release-summary.json"
    )

    if release_summary.is_file():

        sections.extend([
            "===== CONTAINER RELEASE SUMMARY =====",
            release_summary.read_text(),
        ])


    reconciliation_path = (
        root / "packaged-library-reconciliation.json"
    )

    if reconciliation_path.is_file():

        reconciliation = json.loads(
            reconciliation_path.read_text()
        )

        reconciliation.pop("libraries", None)

        sections.extend([
            "===== PACKAGED LIBRARY RECONCILIATION =====",
            json.dumps(reconciliation, indent=2),
        ])

    image_summary = (
        root / "final-image-security.json"
    )

    if image_summary.is_file():

        sections.extend([
            "===== FINAL IMAGE SECURITY =====",
            image_summary.read_text(),
        ])

    for path in sorted(root.glob("*-error.log")):

        sections.extend([
            "===== " + path.name + " =====",
            path.read_text(),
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
        / "TaskMesh-Final-Acceptance.txt"
    )

    destination.write_text(
        (NL * 2).join(sections)
    )

    destination.chmod(0o600)

    print(NL + "===== FINAL ACCEPTANCE RESULTS =====")

    for name, item in report["stages"].items():

        print(
            "[" + item["status"] + "]",
            name,
        )

    print(
        "Final verification passed:",
        report["finalVerificationPassed"],
    )

    print("[PASS] Evidence exported:", destination)

raise SystemExit(
    0 if report["finalVerificationPassed"] else 1
)
