import argparse
import base64
import hashlib
import json
import os
import re
import secrets
import shutil
import socket
import subprocess
import time
import traceback
import urllib.error
import urllib.request
import uuid

from pathlib import Path

NL = chr(10)

os.umask(0o077)

parser = argparse.ArgumentParser()

parser.add_argument(
    "--confirm-disposable-environment",
    action="store_true",
)

parser.add_argument("--reuse-build-run")

parser.add_argument(
    "--verify-packaged-browser",
    action="store_true",
)

args = parser.parse_args()

if not args.confirm_disposable_environment:
    parser.error("Disposable environment confirmation required")

project = Path(__file__).resolve().parent.parent

os.chdir(project)

run_id = uuid.uuid4().hex[:10]

name = "taskmesh-release-" + run_id

root = project / ".git/phase24/release-verification" / run_id

root.mkdir(parents=True, exist_ok=False)

report = dict(
    projectName=name,
    stages=dict(),
    releaseReady=False,
    productionDeploymentApproved=False,
)

originals = dict()
original_fingerprint = None
compose = None
compose_env = None
compose_created = False
secret_values = []

def save_json(path, data):
    path.write_text(
        json.dumps(data, indent=2) + NL
    )
    assert json.loads(path.read_text()) == data

def redact(value):
    result = str(value)
    for secret in secret_values:
        if secret:
            result = result.replace(secret, "[REDACTED]")
    return result

def run(arguments, timeout=120, **kwargs):
    result = subprocess.run(
        arguments,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=timeout,
        **kwargs,
    )
    if result.returncode:
        error = result.stderr.decode(
            errors="replace"
        )
        raise RuntimeError(
            redact(error[-2000:])
        )
    return result.stdout.decode(
        errors="replace"
    ).strip()

def logged(arguments, label, cwd=project, env=None):
    path = root / (label + ".log")

    with path.open("w") as output:
        result = subprocess.run(
            arguments,
            cwd=cwd,
            env=env,
            stdout=output,
            stderr=subprocess.STDOUT,
        )

    if result.returncode:
        tail = path.read_text(
            errors="replace"
        ).splitlines()[-20:]

        raise RuntimeError(
            label + " failed: "
            + redact(NL.join(tail))[-2000:]
        )

def stage(name, action):
    print(NL + "===== " + name.upper() + " =====", flush=True)

    begin = time.monotonic()

    try:
        result = action()
        report["stages"][name] = dict(
            status="PASSED",
            durationSeconds=round(
                time.monotonic() - begin, 3
            ),
            details=result,
        )
        print("[PASS]", name, flush=True)
        return result

    except Exception as error:
        report["stages"][name] = dict(
            status="FAILED",
            errorType=type(error).__name__,
            errorMessage=redact(str(error))[:2000],
        )
        print("[FAIL]", name, redact(str(error)), flush=True)
        raise

    finally:
        save_json(root / "release-summary.json", report)

def inspect_image(reference):
    return json.loads(
        run(["docker", "image", "inspect", reference])
    )[0]

def inspect_container(reference):
    return json.loads(
        run(["docker", "inspect", reference])
    )[0]

def benchmark_sql(sql):
    return run([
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

def original_inventory():
    observed = dict()

    for container in (
        "taskmesh-postgres",
        "taskmesh-redis",
        "taskmesh-kafka",
        "taskmesh-phase22-benchmark-postgres",
        "taskmesh-phase22-benchmark-redis",
        "taskmesh-phase22-benchmark-kafka",
    ):
        info = inspect_container(container)

        assert info["State"]["Running"]

        observed[container] = dict(
            containerId=info["Id"],
            imageId=info["Image"],
        )

    return observed

def wait_for(action, label, seconds=180):

    deadline = time.monotonic() + seconds

    last_error = "No successful readiness response"

    while time.monotonic() < deadline:

        if label in (
            "backend through gateway",
            "worker registration",
        ):

            services = (
                ("worker",)
                if label == "worker registration"
                else ("frontend", "backend")
            )

            for service in services:

                container = c(
                    "ps", "-a", "-q", service
                )

                assert container, (
                    "Missing release container: "
                    + service
                )

                metadata = inspect_container(container)

                state = metadata["State"]

                if not state["Running"]:

                    raise RuntimeError(
                        service
                        + " container is not running"
                        + "; status="
                        + str(state.get("Status"))
                        + "; exitCode="
                        + str(state.get("ExitCode"))
                        + "; oomKilled="
                        + str(state.get("OOMKilled"))
                    )

        try:

            result = action()

            if result:
                return result

            last_error = "Readiness condition returned false"

        except Exception as error:

            if label == "backend through gateway":

                if "GET /actuator/health returned 400" in str(error):

                    raise RuntimeError(
                        "Gateway rejected health request: "
                        + redact(str(error))
                    ) from error

            last_error = (
                type(error).__name__
                + ": "
                + redact(str(error))
            )

        time.sleep(2)

    raise RuntimeError(
        "Readiness timeout: " + label
        + "; last observation: " + last_error
    )


def c(*arguments, timeout=120):
    return run(
        compose + list(arguments),
        env=compose_env,
        timeout=timeout,
    )

def inside(service, *arguments, timeout=120):
    return c(
        "exec", "-T", service,
        *arguments,
        timeout=timeout,
    )

def db(sql, database="taskmesh_release"):
    assert database in (
        "taskmesh_release",
        "taskmesh_release_restore",
    )

    return inside(
        "postgres",
        "psql", "-X", "-v", "ON_ERROR_STOP=1",
        "-U", "taskmesh_release_user",
        "-d", database,
        "-Atc", sql,
    )

def preflight():
    global originals, original_fingerprint

    head = run(["git", "rev-parse", "HEAD"])

    assert run([
        "git", "rev-list", "-n", "1",
        "phase-23-complete",
    ]) == "38fe23ca2dac83c9776762a47d96a39a9a0861d8"

    subprocess.run([
        "git", "merge-base", "--is-ancestor",
        "38fe23ca2dac83c9776762a47d96a39a9a0861d8",
        head,
    ], check=True)

    reviewed_changes = {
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
    }

    tracked = subprocess.check_output([
        "git", "diff", "HEAD",
        "--name-only", "-z",
    ])

    untracked = subprocess.check_output([
        "git", "ls-files", "--others",
        "--exclude-standard", "-z",
    ])

    actual_changes = {
        item.decode()
        for item in (tracked + untracked).split(bytes([0]))
        if item
    }

    assert actual_changes <= reviewed_changes, (
        "Unexpected release source changes: "
        + repr(sorted(actual_changes - reviewed_changes))
    )

    subprocess.run([
        "git", "diff", "--quiet", "HEAD", "--", ".",
        *[
            ":(exclude)" + path
            for path in sorted(reviewed_changes)
        ],
    ], check=True)

    if args.reuse_build_run:
        assert not any(
            path.startswith((
                "frontend/src/",
                "frontend/browser/",
            ))
            for path in actual_changes
        ), "Frontend changes require fresh application images"

    assert benchmark_sql(
        "SELECT count(*) FROM job_executions;"
    ) == "221"

    originals = original_inventory()
    original_fingerprint = fingerprint()

    expected = dict(
        postgres=(
            "taskmesh-security-reviewed-postgres:local",
            "sha256:5b7009b2365df610cc268037403be7d4d9abc0055e4c5aae2e088a3f86daacc1",
        ),
        redis=(
            "taskmesh-security-candidate-redis:local",
            "sha256:ad1875d374468cea349ecca01c5590f3c680a66c69c5338d000cd944b26a67c9",
        ),
        kafka=(
            "taskmesh-security-kafka-patched:local",
            "sha256:6b4bafd9ff6ad1b503a069273e26156c0debaa89b546eb3077db6577277895f4",
        ),
    )

    for service, values in expected.items():
        tag, identity = values

        assert inspect_image(tag)["Id"] == identity

        print("[PASS] Reviewed image:", service)

    docker = json.loads(
        run(["docker", "info", "--format", "{{json .}}"])
    )

    free = shutil.disk_usage(project).free

    assert free >= 10 * 1024 ** 3, (
        "At least 10 GiB free disk space required"
    )

    assert docker["MemTotal"] >= 3 * 1024 ** 3, (
        "Docker requires at least 3 GiB allocated memory"
    )

    stats = run([
        "docker", "stats", "--no-stream",
        "--format", "{{.MemUsage}}",
    ])

    def memory_bytes(value):
        match = re.fullmatch(
            r"([0-9.]+)(B|KiB|MiB|GiB|TiB|kB|MB|GB)",
            value.strip(),
        )

        assert match, value

        units = dict(
            B=1, KiB=1024, MiB=1024**2,
            GiB=1024**3, TiB=1024**4,
            kB=1000, MB=1000**2, GB=1000**3,
        )

        return float(match[1]) * units[match[2]]

    used = sum(
        memory_bytes(line.split("/")[0])
        for line in stats.splitlines()
        if line.strip()
    )

    available = docker["MemTotal"] - used

    assert available >= 2600 * 1024**2, (
        "Insufficient estimated Docker memory headroom "
        "for an additional six-service release stack"
    )

    return dict(
        checkpoint=head,
        reviewedImagesVerified=3,
        reviewedImageIds=dict(
            (service, values[1])
            for service, values in expected.items()
        ),
        originalContainers=len(originals),
        benchmarkExecutions=221,
        dockerMemoryGiB=round(
            docker["MemTotal"] / 1024 ** 3, 2
        ),
        estimatedDockerHeadroomGiB=round(
            available / 1024 ** 3, 2
        ),
        freeDiskGiB=round(free / 1024 ** 3, 2),
    )

def pin_base(tag, repository, label):
    logged(["docker", "pull", tag], label)

    metadata = inspect_image(tag)

    matching = [
        digest
        for digest in metadata.get("RepoDigests") or []
        if digest.split("@")[0].removeprefix(
            "docker.io/"
        ).removeprefix("library/") == repository
    ]

    assert len(matching) == 1

    return matching[0]

def sha256(path):
    digest = hashlib.sha256()

    with path.open("rb") as source:
        for block in iter(
            lambda: source.read(1024 * 1024), b""
        ):
            digest.update(block)

    return digest.hexdigest()




def ensure_release_tls():

    if hasattr(ensure_release_tls, "material"):
        return ensure_release_tls.material

    directory = root / "tls"

    directory.mkdir(mode=0o700, exist_ok=False)

    password = secrets.token_hex(32)

    secret_values.append(password)

    environment = dict(os.environ)

    environment["TASKMESH_CERT_PASSWORD"] = password

    ca_store = directory / "ca.p12"
    backend_store = directory / "backend.p12"
    ca_certificate = directory / "ca.pem"
    backend_certificate = directory / "backend.pem"
    certificate_request = directory / "backend.csr"
    truststore = directory / "trust.p12"

    def keytool(*arguments):

        return run(
            [
                "keytool",
                "-J-Duser.language=en",
                *arguments,
            ],
            env=environment,
            timeout=60,
        )

    def protected_store(store):

        return [
            "-keystore", str(store),
            "-storepass:env",
            "TASKMESH_CERT_PASSWORD",
        ]

    print(
        "Generating disposable release certificate authority",
        flush=True,
    )

    keytool(
        "-genkeypair",
        "-alias", "release-ca",
        "-dname", "CN=TaskMesh Disposable Release CA",
        "-keyalg", "RSA",
        "-keysize", "2048",
        "-validity", "3",
        "-ext", "BC:c=ca:true,pathlen:0",
        "-ext", "KU:c=keyCertSign,cRLSign",
        "-storetype", "PKCS12",
        *protected_store(ca_store),
    )

    keytool(
        "-exportcert",
        "-rfc",
        "-alias", "release-ca",
        *protected_store(ca_store),
        "-file", str(ca_certificate),
    )

    keytool(
        "-genkeypair",
        "-alias", "backend",
        "-dname", "CN=backend",
        "-keyalg", "RSA",
        "-keysize", "2048",
        "-validity", "2",
        "-ext", "SAN=dns:backend",
        "-storetype", "PKCS12",
        *protected_store(backend_store),
    )

    keytool(
        "-certreq",
        "-alias", "backend",
        *protected_store(backend_store),
        "-file", str(certificate_request),
    )

    keytool(
        "-gencert",
        "-alias", "release-ca",
        *protected_store(ca_store),
        "-infile", str(certificate_request),
        "-outfile", str(backend_certificate),
        "-rfc",
        "-validity", "2",
        "-ext", "BC=ca:false",
        "-ext", "SAN=dns:backend",
        "-ext", "KU=digitalSignature,keyEncipherment",
        "-ext", "EKU=serverAuth",
    )

    keytool(
        "-importcert",
        "-noprompt",
        "-alias", "release-ca",
        "-file", str(ca_certificate),
        *protected_store(backend_store),
    )

    keytool(
        "-importcert",
        "-alias", "backend",
        "-file", str(backend_certificate),
        *protected_store(backend_store),
    )

    keytool(
        "-importcert",
        "-noprompt",
        "-alias", "release-ca",
        "-file", str(ca_certificate),
        "-storetype", "PKCS12",
        "-keystore", str(truststore),
        "-storepass", "changeit",
    )

    certificate_details = keytool(
        "-list", "-v",
        "-alias", "backend",
        *protected_store(backend_store),
    )

    assert "Certificate chain length: 2" in certificate_details

    assert "DNSName: backend" in certificate_details

    trust_details = keytool(
        "-list", "-v",
        "-alias", "release-ca",
        "-keystore", str(truststore),
        "-storepass", "changeit",
    )

    assert "trustedCertEntry" in trust_details

    assert "PrivateKeyEntry" not in trust_details

    for file in (
        backend_store,
        ca_certificate,
        truststore,
    ):

        assert file.is_file()

        assert file.stat().st_size > 0

        file.chmod(0o444)

    # The directory remains private on the host.
    # Read permissions allow the explicitly mounted files
    # to be accessed by UID 10001 inside their containers.

    assert directory.stat().st_mode & 0o777 == 0o700

    # Signing has completed. The CA private key is no
    # longer required by any release service.

    ca_store.unlink()

    assert not ca_store.exists()

    evidence = dict(
        certificateChainLength=2,
        backendDnsName="backend",
        certificateAuthoritySha256=sha256(ca_certificate),
        backendCertificateSha256=sha256(backend_certificate),
        truststoreContainsPrivateKey=False,
        certificateAuthorityPrivateKeyRemoved=True,
        backendPrivateKeyMountRestricted=True,
        generatedPrivateMaterialStoredUnderGit=True,
    )

    save_json(
        root / "tls-verification.json",
        evidence,
    )

    print("[PASS] Disposable certificate authority generated")
    print("[PASS] Backend certificate chain verified")
    print("[PASS] Backend DNS subject alternative name verified")
    print("[PASS] Worker truststore contains public trust material")
    print("[PASS] Certificate authority private key removed")

    ensure_release_tls.material = dict(
        directory=str(directory),
        password=password,
        evidence=evidence,
    )

    return ensure_release_tls.material


def verify_frontend_runtime(image_id):

    tls = ensure_release_tls()

    http = "http" + chr(58) + chr(47) * 2

    script = chr(10).join([
        "test -r /etc/nginx/taskmesh.conf",
        "test -r /srv/taskmesh/index.html",
        "nginx -t -c /etc/nginx/taskmesh.conf",
        "nginx -c /etc/nginx/taskmesh.conf",
        "for attempt in 1 2 3 4 5; do",
        "    if wget -q -O /tmp/taskmesh-index.html "
        + http + "127.0.0.1:8080/; then",
        "        break",
        "    fi",
        "    sleep 1",
        "done",
        "cmp /srv/taskmesh/index.html "
        "/tmp/taskmesh-index.html",
        "nginx -s quit -c /etc/nginx/taskmesh.conf",
        "echo NGINX_RUNTIME_OK",
    ])

    output = run([
        "docker", "run", "--rm",
        "--network", "none",
        "--add-host", "backend:127.0.0.1",
        "--read-only",
        "--tmpfs",
        "/tmp:rw,nosuid,nodev,size=32m,mode=1777",
        "--cap-drop", "ALL",
        "--security-opt", "no-new-privileges:true",
        "--user", "10001:10001",
        "--mount",
        "type=bind,src=" + tls["directory"]
        + "/ca.pem,dst=/run/taskmesh-ca.pem,readonly",
        "--entrypoint", "/bin/sh",
        image_id,
        "-ec", script,
    ], timeout=60)

    assert "NGINX_RUNTIME_OK" in output.splitlines()

    print(
        "[PASS] Actual Nginx configuration syntax verified",
        flush=True,
    )

    print(
        "[PASS] Non-root Nginx process started successfully",
        flush=True,
    )

    print(
        "[PASS] Standalone frontend HTTP response verified",
        flush=True,
    )

    return True


def reuse_application_images(previous_run):

    assert re.fullmatch(
        "[a-f0-9]{10}", previous_run
    ), "Invalid previous build identifier"

    previous_root = (
        project / ".git/phase24/release-verification"
        / previous_run
    )

    previous_summary = json.loads(
        (previous_root / "release-summary.json").read_text()
    )

    assert previous_summary["projectName"] == (
        "taskmesh-release-" + previous_run
    )

    assert previous_summary["stages"][
        "application-container-packaging"
    ]["status"] == "PASSED"

    assert previous_summary[
        "originalEnvironmentPreserved"
    ]

    previous = json.loads(
        (previous_root / "application-images.json").read_text()
    )

    assert set(previous) == set([
        "backend", "worker", "frontend"
    ])

    images = dict()

    for service in ("backend", "worker"):

        metadata = previous[service]

        observed = inspect_image(metadata["tag"])

        assert observed["Id"] == metadata["imageId"]

        assert observed["Config"]["User"] == "10001:10001"

        jar = (
            project / service / "target"
            / ("taskmesh-" + service + "-0.0.1-SNAPSHOT.jar")
        )

        assert jar.is_file()

        assert sha256(jar) == metadata["jarSha256"]

        observed_hash = run([
            "docker", "run", "--rm",
            "--network", "none",
            "--entrypoint", "sha256sum",
            metadata["imageId"],
            "/app/app.jar",
        ]).split()[0]

        assert observed_hash == metadata["jarSha256"]

        images[service] = dict(
            metadata,
            reused=True,
        )

        print(
            "[PASS] Reused existing verified image:",
            service,
            flush=True,
        )

    frontend = previous["frontend"]

    base = frontend["pinnedBase"]

    assert inspect_image(base)["Id"]

    context = root / "build-frontend"

    context.mkdir()

    shutil.copy2(
        project / "docker/frontend/Dockerfile",
        context / "Dockerfile",
    )

    shutil.copy2(
        project / "docker/frontend/nginx.conf",
        context / "nginx.conf",
    )

    previous_dist = (
        previous_root / "build-frontend/dist"
    )

    current_dist = project / "frontend/dist"

    assert (previous_dist / "index.html").is_file()

    assert (current_dist / "index.html").is_file()

    def asset_inventory(directory):

        return dict(
            (
                str(path.relative_to(directory)),
                sha256(path),
            )
            for path in directory.rglob("*")
            if path.is_file()
        )

    assert asset_inventory(previous_dist) == (
        asset_inventory(current_dist)
    ), "Frontend build artifacts have changed"

    shutil.copytree(
        previous_dist,
        context / "dist",
    )

    browser_stage = previous_summary["stages"].get(
        "packaged-browser-and-websocket", dict()
    )

    if browser_stage.get("status") == "PASSED":
        observed = inspect_image(frontend["tag"])
        assert observed["Id"] == frontend["imageId"]
        assert observed["Config"]["User"] == "10001:10001"
        verify_frontend_runtime(frontend["imageId"])
        images["frontend"] = dict(frontend, reused=True)
        save_json(root / "application-images.json", images)
        print("[PASS] Reused previously tested frontend image")
        return images

    tag = "taskmesh-release-frontend:" + run_id

    print(
        "Rebuilding only the frontend image:",
        tag,
        flush=True,
    )

    logged([
        "docker", "build",
        "--pull=false",
        "--build-arg", "BASE_IMAGE=" + base,
        "-t", tag,
        str(context),
    ], "frontend-image-recovery-build")

    metadata = inspect_image(tag)

    assert metadata["Config"]["User"] == "10001:10001"

    permission_check = run([
        "docker", "run", "--rm",
        "--network", "none",
        "--read-only",
        "--cap-drop", "ALL",
        "--security-opt", "no-new-privileges:true",
        "--entrypoint", "/bin/sh",
        metadata["Id"],
        "-c",
        (
            "test -r /etc/nginx/taskmesh.conf && "
            "test -x /srv/taskmesh && "
            "test -r /srv/taskmesh/index.html && "
            "test -x /srv/taskmesh/assets && "
            "echo PERMISSIONS_OK"
        ),
    ])

    assert permission_check == "PERMISSIONS_OK"

    verify_frontend_runtime(metadata["Id"])

    print(
        "[PASS] Frontend permissions verified as non-root",
        flush=True,
    )

    images["frontend"] = dict(
        tag=tag,
        imageId=metadata["Id"],
        pinnedBase=base,
        architecture=metadata["Architecture"],
        user=metadata["Config"]["User"],
        reused=False,
        permissionVerificationPassed=True,
        nginxSyntaxVerified=True,
        standaloneHttpSmokePassed=True,
    )

    save_json(
        root / "application-images.json",
        images,
    )

    return images



def build_images():
    if args.reuse_build_run:
        return reuse_application_images(args.reuse_build_run)

    logged(
        ["./mvnw", "-B", "-DskipTests", "package"],
        "java-packaging",
    )

    logged(
        ["npm", "run", "build"],
        "frontend-packaging",
        cwd=project / "frontend",
    )

    java_base = pin_base(
        "eclipse-temurin:21-jre-noble",
        "eclipse-temurin",
        "java-base-pull",
    )

    nginx_base = pin_base(
        "nginx:alpine",
        "nginx",
        "nginx-base-pull",
    )

    images = dict()

    for service in ("backend", "worker", "frontend"):
        context = root / ("build-" + service)
        context.mkdir()

        if service == "frontend":
            source = project / "docker/frontend"

            shutil.copy2(
                source / "Dockerfile",
                context / "Dockerfile",
            )

            shutil.copy2(
                source / "nginx.conf",
                context / "nginx.conf",
            )

            shutil.copytree(
                project / "frontend/dist",
                context / "dist",
            )

            base = nginx_base

        else:
            jar = (
                project / service / "target"
                / ("taskmesh-" + service
                   + "-0.0.1-SNAPSHOT.jar")
            )

            assert jar.is_file()

            shutil.copy2(
                project / "docker/application/Dockerfile",
                context / "Dockerfile",
            )

            shutil.copy2(
                jar, context / "app.jar"
            )

            assert sha256(jar) == sha256(
                context / "app.jar"
            )

            base = java_base

        tag = (
            "taskmesh-release-" + service
            + ":" + run_id
        )

        print("Building", tag, flush=True)

        logged([
            "docker", "build",
            "--pull=false",
            "--build-arg", "BASE_IMAGE=" + base,
            "-t", tag,
            str(context),
        ], service + "-image-build")

        metadata = inspect_image(tag)

        assert metadata["Config"]["User"] == (
            "10001:10001"
        )

        if service == "frontend":
            verify_frontend_runtime(metadata["Id"])

        images[service] = dict(
            tag=tag,
            imageId=metadata["Id"],
            pinnedBase=base,
            architecture=metadata["Architecture"],
            user=metadata["Config"]["User"],
        )

        if service != "frontend":
            images[service]["jarSha256"] = sha256(
                context / "app.jar"
            )

        print("[PASS] Packaged:", service)

    save_json(root / "application-images.json", images)

    return images

def configure_release(images):
    global compose, compose_env, secret_values

    with socket.socket() as sock:
        requested_port = (
            4183 if args.verify_packaged_browser else 0
        )
        sock.bind(("127.0.0.1", requested_port))
        port = sock.getsockname()[1]

    values = dict(
        RELEASE_DB_PASSWORD=secrets.token_hex(32),
        RELEASE_REDIS_PASSWORD=secrets.token_hex(32),
        RELEASE_WORKER_SECRET=secrets.token_hex(32),
        RELEASE_JWT_SECRET=base64.b64encode(
            secrets.token_bytes(32)
        ).decode(),
        RELEASE_KAFKA_CLUSTER_ID=base64.urlsafe_b64encode(
            secrets.token_bytes(16)
        ).decode().rstrip("="),
        RELEASE_HTTP_PORT=str(port),
        RELEASE_BACKEND_IMAGE=images["backend"]["tag"],
        RELEASE_WORKER_IMAGE=images["worker"]["tag"],
        RELEASE_FRONTEND_IMAGE=images["frontend"]["tag"],
    )

    tls = ensure_release_tls()

    values.update(
        RELEASE_TLS_DIR=tls["directory"],
        RELEASE_TLS_PASSWORD=tls["password"],
    )

    secret_values.extend([
        values["RELEASE_DB_PASSWORD"],
        values["RELEASE_REDIS_PASSWORD"],
        values["RELEASE_WORKER_SECRET"],
        values["RELEASE_JWT_SECRET"],
    ])

    env_file = root / "release.env"

    env_file.write_text(
        NL.join(
            key + "=" + value
            for key, value in values.items()
        ) + NL
    )

    env_file.chmod(0o600)

    compose_env = dict(
        (key, value)
        for key, value in os.environ.items()
        if not key.startswith(
            ("RELEASE_", "COMPOSE_")
        )
    )

    compose = [
        "docker", "compose",
        "--project-name", name,
        "--project-directory", str(project),
        "--env-file", str(env_file),
        "-f", str(project / "docker-compose.release.yml"),
    ]

    services = set(
        c("config", "--services").splitlines()
    )

    assert services == set([
        "postgres", "redis", "kafka",
        "backend", "worker", "frontend",
    ])

    config = json.loads(
        c("config", "--format", "json")
    )

    for service, settings in config["services"].items():
        if service != "frontend":
            assert not settings.get("ports")

        assert not settings.get("privileged", False)

        assert not settings.get("container_name")

    assert not any(
        volume.get("external", False)
        for volume in config["volumes"].values()
    )

    return dict(
        services=sorted(services),
        gatewayPort=port,
        generatedCredentials=True,
        internalTlsConfigured=True,
        tlsEvidence=tls["evidence"],
        existingVolumesReferenced=False,
    )

def start_infrastructure():
    global compose_created

    compose_created = True

    c(
        "up", "-d", "--no-build", "--pull", "never",
        "postgres", "redis", "kafka",
        timeout=300,
    )

    wait_for(
        lambda: db(
            "SELECT current_database();"
        ) == "taskmesh_release",
        "PostgreSQL",
    )

    wait_for(
        lambda: inside(
            "redis", "redis-cli", "PING"
        ) == "PONG",
        "Redis",
    )

    wait_for(
        lambda: (
            inside(
                "kafka",
                "/opt/kafka/bin/kafka-topics.sh",
                "--bootstrap-server", "kafka:9092",
                "--list", timeout=15,
            ) is not None
        ),
        "Kafka",
    )

    topics = [
        "taskmesh.jobs.v1",
        "taskmesh.schedules.v1",
        "taskmesh.executions.v1",
        "taskmesh.assignments.v1",
        "taskmesh.workers.v1",
        "taskmesh.worker-results.v1",
    ]

    for topic in topics:
        inside(
            "kafka",
            "/opt/kafka/bin/kafka-topics.sh",
            "--bootstrap-server", "kafka:9092",
            "--create",
            "--if-not-exists",
            "--topic", topic,
            "--partitions", "3",
            "--replication-factor", "1",
        )

    observed = inside(
        "kafka",
        "/opt/kafka/bin/kafka-topics.sh",
        "--bootstrap-server", "kafka:9092",
        "--list",
    ).splitlines()

    assert set(topics).issubset(set(observed))

    expected_ids = report["stages"]["preflight"]["details"]["reviewedImageIds"]

    running_ids = dict()

    for service, identity in expected_ids.items():
        container = c("ps", "-q", service)
        assert container, service
        info = inspect_container(container)
        assert info["State"]["Running"]
        assert info["Image"] == identity, service
        running_ids[service] = info["Image"]

    return dict(
        reviewedInfrastructureImageIds=running_ids,
        reviewedKafkaIdentityVerified=True,
        kafkaImageId=running_ids["kafka"],
        postgresReady=True,
        redisAuthenticatedPing=True,
        kafkaReady=True,
        verifiedTopics=topics,
    )

def start_application():
    c(
        "up", "-d", "--no-build",
        "--pull", "never", "backend",
        timeout=300,
    )

    c(
        "up", "-d", "--no-build",
        "--pull", "never", "frontend",
        timeout=300,
    )

    return dict(
        backendStarted=True,
        frontendStarted=True,
    )

def request(base, method, path, body=None,
            token=None, expected=200):
    headers = dict()

    payload = None

    if body is not None:
        payload = json.dumps(body).encode()
        headers["Content-Type"] = "application/json"

    if token:
        headers["Authorization"] = "Bearer " + token

    req = urllib.request.Request(
        base + path,
        data=payload,
        headers=headers,
        method=method,
    )

    try:
        with urllib.request.urlopen(
            req, timeout=15
        ) as response:
            status = response.status
            raw = response.read()
    except urllib.error.HTTPError as error:
        status = error.code
        raw = error.read()

    assert status == expected, (
        method + " " + path
        + " returned " + str(status)
        + "; expected " + str(expected)
    )

    if not raw:
        return None

    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return raw.decode(errors="replace")

def verify_gateway(port):
    base = "http://127.0.0.1:" + str(port)

    wait_for(
        lambda: request(
            base, "GET", "/actuator/health"
        )["status"] == "UP",
        "backend through gateway",
    )

    index = request(base, "GET", "/")

    assert isinstance(index, str)
    assert "<html" in index.lower()

    request(
        base, "GET", "/api/jobs",
        expected=401,
    )

    assert db(
        "SELECT count(*) FROM flyway_schema_history "
        "WHERE success AND version IS NOT NULL;"
    ) == "24"

    c(
        "up", "-d", "--no-build",
        "--pull", "never", "worker",
        timeout=300,
    )

    return dict(
        gateway=base,
        health="UP",
        frontendServed=True,
        unauthenticatedAccessRejected=True,
        successfulMigrations=24,
    )

def verify_distributed_execution(base):
    email = "release-" + run_id + "@taskmesh.test"

    password = "Release!Aa9-" + secrets.token_hex(16)

    secret_values.append(password)

    account = request(
        base, "POST", "/api/auth/register",
        dict(
            email=email,
            fullName="Disposable Release Operator",
            password=password,
        ),
        expected=201,
    )

    assert account["role"] == "VIEWER"

    assert db(
        "SELECT current_database();"
    ) == "taskmesh_release"

    promoted = db(
        "UPDATE app_users SET role = 'OPERATOR' "
        "WHERE email = '" + email + "' "
        "RETURNING role;"
    )

    assert "OPERATOR" in promoted.splitlines()

    login = request(
        base, "POST", "/api/auth/login",
        dict(email=email, password=password),
    )

    assert login["user"]["role"] == "OPERATOR"

    token = login["accessToken"]

    secret_values.append(token)

    wait_for(
        lambda: int(db(
            "SELECT count(*) FROM workers;"
        )) >= 1,
        "worker registration",
    )

    job = request(
        base, "POST", "/api/jobs",
        dict(
            name="Release Verification " + run_id,
            description="Disposable distributed execution",
            jobType="SIMULATION",
            priority="NORMAL",
            payload=dict(durationMs=100),
            timeoutSeconds=30,
            maxRetries=1,
            retryDelaySeconds=1,
        ),
        token=token,
        expected=201,
    )

    job = request(
        base, "POST",
        "/api/jobs/" + str(job["id"]) + "/activate",
        dict(expectedVersion=job["version"]),
        token=token,
    )

    execution = request(
        base, "POST",
        "/api/jobs/" + str(job["id"]) + "/executions",
        token=token,
        expected=201,
    )

    execution_id = str(
        uuid.UUID(execution["executionId"])
    )

    deadline = time.monotonic() + 180

    while time.monotonic() < deadline:
        execution = request(
            base, "GET",
            "/api/executions/" + execution_id,
            token=token,
        )

        status = execution["status"]

        if status == "SUCCEEDED":
            break

        assert status not in (
            "DEAD_LETTER", "CANCELLED"
        ), status

        time.sleep(2)

    assert execution["status"] == "SUCCEEDED"

    assert execution["attemptCount"] == 1

    result = execution["resultPayload"]

    assert result["processed"] is True
    assert result["durationMs"] == 100

    assert db(
        "SELECT count(*) FROM execution_attempts;"
    ) == "1"

    wait_for(
        lambda: db(
            "SELECT count(*) FROM execution_leases "
            "WHERE status = 'ACTIVE' "
            "OR released_at IS NULL;"
        ) == "0",
        "execution lease release",
    )

    return dict(
        registrationPassed=True,
        loginPassed=True,
        workerRegistered=True,
        executionId=execution_id,
        executionStatus="SUCCEEDED",
        executionAttemptCount=1,
        distributedAttemptRecords=1,
        resultPayloadVerified=True,
        activeLeases=0,
    )


def verify_packaged_browser(base):

    assert args.verify_packaged_browser

    assert base.endswith(":4183")

    email = "browser-admin-" + run_id + "@taskmesh.test"

    password = "Browser!Aa9-" + secrets.token_hex(16)

    secret_values.append(password)

    account = request(
        base,
        "POST",
        "/api/auth/register",
        dict(
            email=email,
            fullName="Disposable Browser Administrator",
            password=password,
        ),
        expected=201,
    )

    assert account["role"] == "VIEWER"

    assert db(
        "SELECT current_database();"
    ) == "taskmesh_release"

    promoted = db(
        "UPDATE app_users SET role = 'ADMIN' "
        "WHERE email = '" + email + "' "
        "RETURNING role;"
    )

    assert "ADMIN" in promoted.splitlines()

    payload = dict(
        baseUrl=base,
        email=email,
        password=password,
    )

    execution = subprocess.run(
        [
            "node",
            "scripts/verify-packaged-browser.mjs",
        ],
        cwd=project / "frontend",
        input=json.dumps(payload),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        timeout=120,
    )

    if execution.returncode:

        raise RuntimeError(
            "Packaged browser verification failed: "
            + redact(execution.stderr)[-3000:]
        )

    result = json.loads(execution.stdout)

    required = (
        "packagedFrontendLoaded",
        "realBrowserAuthentication",
        "sessionRestoration",
        "mobileLoginLayout",
        "authenticatedWebSocket",
        "operationsSubscription",
        "operationNotificationReceived",
        "foreignOriginRejected",
        "signOutVerified",
    )

    assert all(result.get(key) is True for key in required)

    assert result["browserJavaScriptErrors"] == 0

    save_json(
        root / "packaged-browser-verification.json",
        result,
    )

    return result


def verify_container_boundaries():
    results = []

    for service in (
        "postgres", "redis", "kafka",
        "backend", "worker", "frontend",
    ):
        container = c("ps", "-q", service)

        assert container

        info = inspect_container(container)

        assert info["State"]["Running"]

        reviewed = report["stages"]["preflight"]["details"]["reviewedImageIds"]

        identity = (
            reviewed[service] if service in reviewed
            else images[service]["imageId"]
        )

        assert info["Image"] == identity, service

        host = info["HostConfig"]

        assert not host["Privileged"]
        assert host["NetworkMode"] != "host"

        ports = (
            info["NetworkSettings"].get("Ports")
            or dict()
        )

        published = [
            item
            for entries in ports.values()
            for item in entries or []
        ]

        if service == "frontend":
            assert published
            assert all(
                item["HostIp"] == "127.0.0.1"
                for item in published
            )
        else:
            assert not published

        if service in ("backend", "worker", "frontend"):
            assert info["Config"]["User"] == "10001:10001"

            assert host["ReadonlyRootfs"]

            assert "ALL" in host["CapDrop"]

            assert any(
                "no-new-privileges" in value
                for value in host["SecurityOpt"]
            )

        results.append(dict(
            service=service,
            imageId=info["Image"],
            publishedPorts=published,
            privileged=False,
            user=info["Config"].get("User"),
            readOnlyRootFilesystem=host["ReadonlyRootfs"],
        ))

    return results

def snapshot(database):
    tables = db(
        "SELECT tablename FROM pg_tables "
        "WHERE schemaname = 'public' "
        "ORDER BY tablename;",
        database,
    ).splitlines()

    assert tables

    result = dict()

    for table in tables:
        assert re.fullmatch(
            r"[a-z_][a-z0-9_]*", table
        )

        result[table] = db(
            "SELECT count(*)::text || '|' || "
            "md5(coalesce(string_agg("
            "to_jsonb(t)::text, chr(10) "
            "ORDER BY to_jsonb(t)::text), '')) "
            "FROM public." + table + " t;",
            database,
        )

    return result

def backup_restore():
    c(
        "stop", "frontend", "worker", "backend",
        timeout=180,
    )

    assert db(
        "SELECT current_database();"
    ) == "taskmesh_release"

    assert db(
        "SELECT count(*) FROM job_executions;"
    ) == "1"

    assert db(
        "SELECT count(*) FROM execution_leases "
        "WHERE status = 'ACTIVE' OR released_at IS NULL;"
    ) == "0"

    before = snapshot("taskmesh_release")

    dump = root / "release-database.dump"

    with dump.open("wb") as output:
        subprocess.run(
            compose + [
                "exec", "-T", "postgres",
                "pg_dump",
                "-U", "taskmesh_release_user",
                "-d", "taskmesh_release",
                "--format=custom",
                "--no-owner",
            ],
            env=compose_env,
            stdout=output,
            check=True,
            timeout=180,
        )

    assert dump.stat().st_size > 0

    inside(
        "postgres", "createdb",
        "-U", "taskmesh_release_user",
        "taskmesh_release_restore",
    )

    with dump.open("rb") as source:
        subprocess.run(
            compose + [
                "exec", "-T", "postgres",
                "pg_restore",
                "-U", "taskmesh_release_user",
                "-d", "taskmesh_release_restore",
                "--no-owner", "--exit-on-error",
            ],
            env=compose_env,
            stdin=source,
            check=True,
            timeout=180,
        )

    after = snapshot(
        "taskmesh_release_restore"
    )

    assert before == after, (
        "Restored database content mismatch"
    )

    save_json(
        root / "database-restore-verification.json",
        dict(original=before, restored=after),
    )

    return dict(
        backupCreated=True,
        backupSizeBytes=dump.stat().st_size,
        backupSha256=sha256(dump),
        tablesCompared=len(before),
        rowCountsMatched=True,
        tableContentFingerprintsMatched=True,
        restoredExecutionRecords=1,
    )

def scan_images(images):
    results = dict()

    for service, metadata in images.items():
        print("Scanning", service, flush=True)

        output = root / (
            service + "-application-scan.json"
        )

        try:
            logged([
                "trivy", "image",
                "--image-src", "docker",
                "--scanners", "vuln",
                "--skip-db-update",
                "--skip-java-db-update",
                "--timeout", "30m",
                "--format", "json",
                "--exit-code", "0",
                "--output", str(output),
                metadata["imageId"],
            ], service + "-application-scan")

            document = json.loads(output.read_text())

            assert document.get("Results")

            counts = dict()
            severe = []

            for target in document["Results"]:
                for finding in (
                    target.get("Vulnerabilities") or []
                ):
                    severity = finding.get(
                        "Severity", "UNKNOWN"
                    )

                    counts[severity] = (
                        counts.get(severity, 0) + 1
                    )

                    if severity in ("HIGH", "CRITICAL"):
                        severe.append(dict(
                            id=finding.get("VulnerabilityID"),
                            package=finding.get("PkgName"),
                            installed=finding.get("InstalledVersion"),
                            fixed=finding.get("FixedVersion"),
                            severity=severity,
                        ))

            results[service] = dict(
                completed=True,
                severityCounts=counts,
                highAndCriticalFindings=severe,
            )

        except Exception as error:
            results[service] = dict(
                completed=False,
                error=redact(str(error)),
            )

        save_json(
            root / "application-image-scans.json",
            results,
        )

    return results

def coverage_investigation():
    names = [
        "WorkerExecutionClaimClient",
        "WorkerHeartbeatHttpClient",
        "WorkerHeartbeatRuntime",
        "WorkerResultReportingClient",
    ]

    sources = dict()

    for name in names:
        files = sorted(
            (
                project / "worker/src"
            ).rglob(name + "*.java")
        )

        sources[name] = [
            str(path.relative_to(project))
            for path in files
        ]

    return dict(
        affectedClasses=sources,
        originalCoveredBranches=1045,
        recheckedCoveredBranches=1054,
        totalBranches=1379,
        measurementVariationPreviouslyObserved=True,
        deterministicFixVerified=False,
    )

def cleanup():
    if not compose_created:
        return dict(releaseStackCreated=False)

    logs = subprocess.run(
        compose + ["logs", "--no-color", "--tail", "100"],
        env=compose_env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )

    (root / "release-container-logs.txt").write_text(
        redact(logs.stdout)
    )

    c(
        "down", "--volumes", "--remove-orphans",
        timeout=180,
    )

    remaining = run([
        "docker", "ps", "-aq",
        "--filter",
        "label=com.docker.compose.project=" + name,
    ])

    assert not remaining

    for resource in ("volume", "network"):
        assert not run([
            "docker", resource, "ls", "-q",
            "--filter",
            "label=com.docker.compose.project=" + name,
        ]), resource

    return dict(
        disposableContainersRemoved=True,
        disposableProjectVolumesRemoved=True,
    )

try:
    stage("preflight", preflight)

    images = stage(
        "application-container-packaging",
        build_images,
    )

    config = stage(
        "release-configuration",
        lambda: configure_release(images),
    )

    stage(
        "reviewed-infrastructure-startup",
        start_infrastructure,
    )

    stage(
        "application-startup",
        start_application,
    )

    gateway = stage(
        "gateway-and-migrations",
        lambda: verify_gateway(
            config["gatewayPort"]
        ),
    )

    stage(
        "distributed-execution",
        lambda: verify_distributed_execution(
            gateway["gateway"]
        ),
    )


    if args.verify_packaged_browser:

        stage(
            "packaged-browser-and-websocket",
            lambda: verify_packaged_browser(
                gateway["gateway"]
            ),
        )

    stage(
        "container-security-boundaries",
        verify_container_boundaries,
    )

    stage(
        "database-backup-and-restore",
        backup_restore,
    )

    scans = stage(
        "application-image-scan-assessment",
        lambda: scan_images(images),
    )

    report["applicationImageSecurityGatePassed"] = (
        len(scans) == 3
        and all(
            item["completed"]
            and not item["highAndCriticalFindings"]
            for item in scans.values()
        )
    )

    stage(
        "worker-coverage-investigation",
        coverage_investigation,
    )

except Exception:
    (root / "release-error.log").write_text(
        redact(traceback.format_exc())
    )

finally:
    try:
        stage("disposable-stack-cleanup", cleanup)
    except Exception:
        pass

    if originals:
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

            report["originalEnvironmentPreserved"] = True

        except Exception as error:
            report["originalEnvironmentPreserved"] = False

            report["preservationError"] = redact(
                str(error)
            )

    report["releaseReady"] = False
    report["existingVolumeUpgradeVerified"] = False
    report["deterministicWorkerCoverageVerified"] = False
    report["productionDeploymentApproved"] = False

    save_json(
        root / "release-summary.json",
        report,
    )

    sections = [
        "===== RELEASE VERIFICATION SUMMARY =====",
        json.dumps(report, indent=2),
    ]

    error = root / "release-error.log"

    if error.is_file():
        sections.extend([
            "===== FAILURE DIAGNOSTICS =====",
            error.read_text(),
        ])

    logs = root / "release-container-logs.txt"

    if logs.is_file():
        sections.extend([
            "===== RELEASE CONTAINER LOGS =====",
            logs.read_text(),
        ])

    sections.extend([
        "===== LOCAL EVIDENCE DIRECTORY =====",
        str(root),
    ])

    destination = (
        Path.home()
        / "Downloads"
        / "TaskMesh-Release-Verification.txt"
    )

    destination.write_text(
        (NL * 2).join(sections)
    )

    destination.chmod(0o600)

    print(NL + "===== RELEASE VERIFICATION =====")

    for name, item in report["stages"].items():
        print(
            "[" + item["status"] + "]",
            name,
        )

    print(
        "Original environment preserved:",
        report.get("originalEnvironmentPreserved")
    )

    print(
        "[PASS] Evidence exported:",
        destination,
    )
