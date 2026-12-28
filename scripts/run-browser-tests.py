#!/usr/bin/env python3

from pathlib import Path
import argparse
import base64
import json
import os
import secrets
import socket
import subprocess
import time
import urllib.error
import urllib.request
import uuid

ROOT = Path(__file__).resolve().parents[1]

def check(condition, message):
    if not condition:
        raise RuntimeError(message)

def docker(*args, input_text=None):
    process = subprocess.run(
        ["docker", *args],
        input=input_text,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )

    if process.returncode != 0:
        raise RuntimeError(
            "Docker operation failed: " + args[0]
        )

    return process.stdout.strip()

def wait_until(operation, timeout, description):
    deadline = time.monotonic() + timeout

    while time.monotonic() < deadline:

        try:
            result = operation()

            if result:
                return result

        except (
            RuntimeError,
            OSError,
            urllib.error.URLError,
        ):
            pass

        time.sleep(1)

    raise RuntimeError(
        "Timed out waiting for " + description
    )

def request(base, path, data=None, headers=None):
    values = {
        "Accept": "application/json",
        "Content-Type": "application/json"
    }

    if headers:
        values.update(headers)

    body = (
        json.dumps(data).encode()
        if data is not None
        else None
    )

    req = urllib.request.Request(
        base + path,
        data=body,
        headers=values,
    )

    with urllib.request.urlopen(req, timeout=15) as response:
        content = response.read()

        return json.loads(content) if content else {}

def inspect_image(container):
    image = docker(
        "inspect", "--format", "{{.Image}}", container
    )

    check(
        image.startswith("sha256:"),
        "Unable to identify infrastructure image"
    )

    return image

def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--evidence",
        required=True,
        type=Path,
    )

    args = parser.parse_args()

    evidence = args.evidence.resolve()

    evidence.mkdir(parents=True, exist_ok=True)

    # Never reuse a running development frontend.
    with socket.socket() as probe:
        try:
            probe.bind(("127.0.0.1", 5183))
        except OSError:
            raise RuntimeError(
                "Stop the existing frontend on port 5183"
            )

    jar = (
        ROOT / "backend/target/"
        "taskmesh-backend-0.0.1-SNAPSHOT.jar"
    )

    test_properties = (
        ROOT / "backend/src/test/resources/"
        "application-test.properties"
    )

    check(jar.is_file(), "Build the backend JAR first")
    check(test_properties.is_file(), "Missing test configuration")

    postgres_image = inspect_image("taskmesh-postgres")
    redis_image = inspect_image("taskmesh-redis")

    suffix = uuid.uuid4().hex[:12]

    namespace = "taskmesh-browser-" + suffix

    network = namespace + "-network"
    postgres = namespace + "-postgres"
    redis = namespace + "-redis"
    backend = namespace + "-backend"

    db_name = "taskmesh_browser"
    db_user = "browser_test"
    db_password = secrets.token_urlsafe(32)

    browser_password = secrets.token_urlsafe(24)
    worker_secret = secrets.token_hex(32)

    signing_key = base64.b64encode(
        secrets.token_bytes(32)
    ).decode()

    label = "taskmesh.browser.run=" + suffix

    containers = []
    network_created = False

    manifest = {
        "namespace": namespace,
        "database": db_name,
        "postgresImage": postgres_image,
        "redisImage": redis_image,
        "backendImage": "eclipse-temurin:21-jre",
        "existingInfrastructureModified": False,
        "existingApplicationDatabaseUsed": False,
        "kafkaEnabled": False,
        "localExecutionEnabled": True,
    }

    def launch(name, alias, image, arguments, command=()):

        container_id = docker(
            "run", "-d",
            "--name", name,
            "--label", label,
            "--network", network,
            "--network-alias", alias,
            *arguments,
            image,
            *command,
        )

        containers.append((name, container_id))

        return container_id

    def save_logs():

        for name, container_id in containers:

            result = subprocess.run(
                ["docker", "logs", container_id],
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
            )

            output = result.stdout

            # Remove explicitly generated disposable credentials.
            for secret in (
                db_password,
                signing_key,
                browser_password,
                worker_secret,
            ):
                output = output.replace(secret, "[REDACTED]")

            (evidence / (name + ".log")).write_text(output)

    success = False

    try:

        docker(
            "network", "create",
            "--label", label,
            network
        )

        network_created = True

        launch(
            postgres, "postgres", postgres_image,
            [
                "--memory", "768m",
                "-e", f"POSTGRES_DB={db_name}",
                "-e", f"POSTGRES_USER={db_user}",
                "-e", f"POSTGRES_PASSWORD={db_password}",
            ],
        )

        launch(
            redis, "redis", redis_image,
            ["--memory", "256m"],
        )

        wait_until(
            lambda: docker(
                "exec", postgres,
                "pg_isready",
                "-U", db_user,
                "-d", db_name,
            ),
            60, "isolated PostgreSQL"
        )

        wait_until(
            lambda: docker(
                "exec", redis,
                "redis-cli", "ping"
            ) == "PONG",
            30, "isolated Redis"
        )

        print("[PASS] Disposable PostgreSQL and Redis ready", flush=True)

        jdbc = (
            "jdbc:postgresql://postgres:5432/"
            + db_name
        )

        settings = {
            "spring.profiles.active": "test",
            "spring.config.additional-location":
                "file:/runtime/application-test.properties",
            "server.port": "8093",
            "server.address": "0.0.0.0",

            "spring.datasource.url": jdbc,
            "spring.datasource.hikari.jdbc-url": jdbc,
            "spring.datasource.username": db_user,
            "spring.datasource.password": db_password,

            "spring.flyway.url": jdbc,
            "spring.flyway.user": db_user,
            "spring.flyway.password": db_password,
            "spring.flyway.enabled": "true",
            "spring.flyway.clean-disabled": "true",
            "spring.flyway.locations": "classpath:db/migration",

            "spring.jpa.hibernate.ddl-auto": "validate",

            "spring.data.redis.host": "redis",
            "spring.data.redis.port": "6379",
            "spring.data.redis.url": "redis://redis:6379/0",
            "spring.data.redis.password": "",

            "spring.kafka.bootstrap-servers": "127.0.0.1:1",
            "spring.kafka.listener.auto-startup": "false",
            "spring.kafka.admin.auto-create": "false",

            "taskmesh.security.jwt.secret": signing_key,
            "taskmesh.security.rate-limit.namespace": namespace,
            "taskmesh.security.rate-limit.window-seconds": "60",
            "taskmesh.security.rate-limit.login-ip-limit": "200",
            "taskmesh.security.rate-limit.login-account-limit": "100",
            "taskmesh.security.rate-limit.registration-ip-limit": "100",

            "taskmesh.kafka.lifecycle-consumer.enabled": "false",
            "taskmesh.outbox.publisher.enabled": "false",

            "taskmesh.execution.enabled": "true",
            "taskmesh.execution.poll-interval-ms": "250",
            "taskmesh.execution.distributed.enabled": "false",
            "taskmesh.execution.distributed.runtime.enabled": "false",
            "taskmesh.execution.distributed.runtime.scheduling.enabled": "false",

            "taskmesh.worker.presence.enabled": "false",
            "taskmesh.worker.presence.reconciliation.enabled": "false",
            "taskmesh.worker.registration.credentials":
                "browser-worker:" + worker_secret,

            "taskmesh.scheduler.enabled": "true",
            "taskmesh.workflow.scheduler.enabled": "true",

            "taskmesh.realtime.enabled": "true",
            "taskmesh.observability.sampling.enabled": "false",
        }

        command = [
            "java",
            "-Xms128m",
            "-Xmx512m",
            "-XX:ActiveProcessorCount=2",
            "-jar", "/runtime/taskmesh.jar",
        ]

        command.extend(
            f"--{key}={value}"
            for key, value in settings.items()
        )

        launch(
            backend, "backend", "eclipse-temurin:21-jre",
            [
                "--memory", "1200m",
                "-p", "127.0.0.1::8093",

                "--mount",
                "type=bind,source=" + str(jar)
                + ",target=/runtime/taskmesh.jar,readonly",

                "--mount",
                "type=bind,source=" + str(test_properties)
                + ",target=/runtime/application-test.properties,readonly",
            ],
            command,
        )

        port_output = docker(
            "port", backend, "8093/tcp"
        )

        check(
            port_output.startswith("127.0.0.1:"),
            "Unexpected browser backend binding"
        )

        port = int(port_output.rsplit(":", 1)[1])

        check(port != 8093, "Unsafe backend port")

        base = f"http://127.0.0.1:{port}"

        wait_until(
            lambda: request(base, "/api/system/info"),
            120, "isolated TaskMesh backend"
        )

        manifest["backendPort"] = port

        print("[PASS] Isolated backend started", flush=True)

        # Validate the identity of the disposable database
        # before performing any fixture updates.

        def sql(statement):

            check(
                postgres.startswith("taskmesh-browser-"),
                "Refusing SQL against non-browser infrastructure"
            )

            return docker(
                "exec", postgres,
                "psql", "-X", "-qAt",
                "-v", "ON_ERROR_STOP=1",
                "-U", db_user,
                "-d", db_name,
                "-c", statement,
            )

        check(
            sql("SELECT current_database()") == db_name,
            "Disposable database identity mismatch"
        )

        check(
            sql(
                "SELECT COUNT(*) FROM flyway_schema_history "
                "WHERE success = true AND version IS NOT NULL"
            ) == "24",
            "Isolated database migration inventory mismatch"
        )

        check(
            sql("SELECT COUNT(*) FROM app_users") == "0",
            "Disposable database is not empty"
        )

        for role, name, address in [
            (
                "ADMIN",
                "Browser Administrator",
                "admin@taskmesh-browser.test",
            ),
            (
                "OPERATOR",
                "Browser Operator",
                "operator@taskmesh-browser.test",
            ),
            (
                "VIEWER",
                "Browser Viewer",
                "viewer@taskmesh-browser.test",
            ),
            (
                "VIEWER",
                "Browser Managed User",
                "managed@taskmesh-browser.test",
            ),
        ]:

            account = request(
                base, "/api/auth/register",
                {
                    "email": address,
                    "fullName": name,
                    "password": browser_password,
                },
            )

            check(
                account["role"] == "VIEWER",
                "Public registration role mismatch"
            )

            identifier = int(account["id"])

            if role != "VIEWER":

                # Test fixture bootstrap only.
                # Production authorization is not changed.

                sql(
                    "UPDATE app_users "
                    f"SET role = '{role}', "
                    "version = version + 1, "
                    "updated_at = CURRENT_TIMESTAMP "
                    f"WHERE id = {identifier}"
                )

            check(
                sql(
                    "SELECT role FROM app_users "
                    f"WHERE id = {identifier}"
                ) == role,
                "Browser fixture role mismatch"
            )

        worker_instance = str(uuid.uuid4())

        worker_headers = {
            "X-TaskMesh-Worker-Id": "browser-worker",
            "X-TaskMesh-Worker-Secret": worker_secret,
        }

        request(
            base,
            "/api/internal/workers/register",
            {
                "workerId": "browser-worker",
                "instanceId": worker_instance,
                "workerName": "Browser test worker",
                "hostname": "browser-fixture",
                "softwareVersion": "0.0.1-test",
                "maxConcurrentJobs": 2,
                "heartbeatIntervalSeconds": 60,
                "supportedJobTypes": ["SIMULATION"],
            },
            worker_headers,
        )

        request(
            base,
            "/api/internal/workers/ready",
            {"instanceId": worker_instance},
            worker_headers,
        )

        print("[PASS] Real authentication and worker fixtures", flush=True)
        print("[PASS] Disposable database contains 24 migrations", flush=True)

        env = os.environ.copy()

        env.update({
            "TASKMESH_BROWSER_EVIDENCE": str(evidence),
            "TASKMESH_BROWSER_PASSWORD": browser_password,
            "TASKMESH_E2E_BACKEND_PORT": str(port),
        })

        subprocess.run(
            ["npm", "run", "test:browser"],
            cwd=ROOT / "frontend",
            env=env,
            check=True,
        )

        report = json.loads(
            (evidence / "browser-tests.json").read_text()
        )

        stats = report["stats"]

        check(stats["expected"] == 16,
              "Unexpected browser test inventory")

        check(stats["unexpected"] == 0,
              "Browser test failures")

        check(stats["skipped"] == 0,
              "Skipped browser tests")

        check(stats["flaky"] == 0,
              "Flaky browser tests")

        manifest["browserTests"] = stats["expected"]
        manifest["browserFailures"] = stats["unexpected"]
        manifest["browserSkipped"] = stats["skipped"]
        manifest["browserFlaky"] = stats["flaky"]

        success = True

        print("[PASS] All 16 real browser tests", flush=True)

    finally:

        save_logs()

        cleanup_errors = []

        # Delete only containers created by this exact run.
        # Never use docker system prune or docker compose down.

        for name, container_id in reversed(containers):

            result = subprocess.run(
                ["docker", "rm", "-f", "-v", container_id],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )

            if result.returncode != 0:
                cleanup_errors.append(name)

        if network_created:

            result = subprocess.run(
                ["docker", "network", "rm", network],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )

            if result.returncode != 0:
                cleanup_errors.append(network)

        manifest["cleanupErrors"] = cleanup_errors
        manifest["temporaryInfrastructureRemoved"] = not cleanup_errors

        manifest["status"] = (
            "VERIFIED"
            if success and not cleanup_errors
            else "FAILED"
        )

        (evidence / "environment.json").write_text(
            json.dumps(manifest, indent=2) + "\n"
        )

        check(
            not cleanup_errors,
            "Disposable environment cleanup failed: "
            + ", ".join(cleanup_errors)
        )

        print("[PASS] Disposable browser infrastructure removed", flush=True)

if __name__ == "__main__":
    main()
