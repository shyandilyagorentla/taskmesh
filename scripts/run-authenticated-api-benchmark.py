#!/usr/bin/env python3

"""Bounded authenticated API benchmark for TaskMesh."""

import argparse
import json
import math
import os
import statistics
import subprocess
import threading
import time
import uuid

from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import (
    Request,
    ProxyHandler,
    HTTPRedirectHandler,
    build_opener,
)


BASE_URL = "http://127.0.0.1:18093"

CONTAINER = "taskmesh-phase22-benchmark-postgres"

DATABASE = "taskmesh_benchmark"

DATABASE_USER = "taskmesh_benchmark_user"

CREDENTIAL_FILE = (
    Path.home()
    / ".taskmesh-benchmark"
    / "phase22"
    / "accounts.json"
)

JOB_COUNT = 100

READS_PER_PROFILE = 1000

READ_CONCURRENCY = (5, 10, 20)

THREAD_LOCAL = threading.local()


def require(condition, message):

    if not condition:
        raise RuntimeError(message)


def utc_now():

    return datetime.now(timezone.utc).isoformat()


class RejectRedirects(HTTPRedirectHandler):

    def redirect_request(self, *args, **kwargs):

        return None


def opener():

    if not hasattr(THREAD_LOCAL, "opener"):

        THREAD_LOCAL.opener = build_opener(
            ProxyHandler({}),
            RejectRedirects(),
        )

    return THREAD_LOCAL.opener


def request(
    method,
    path,
    body=None,
    token=None,
    expected_status=200,
):

    headers = {
        "Accept": "application/json",
    }

    if token:
        headers["Authorization"] = f"Bearer {token}"

    data = None

    if body is not None:

        headers["Content-Type"] = "application/json"

        data = json.dumps(body).encode("utf-8")

    req = Request(
        BASE_URL + path,
        data=data,
        headers=headers,
        method=method,
    )

    started = time.perf_counter()

    try:

        with opener().open(req, timeout=15) as response:

            status = response.status
            raw = response.read()

    except HTTPError as error:

        raise RuntimeError(
            f"{method} {path}: HTTP {error.code}"
        ) from None

    require(
        status == expected_status,
        f"{method} {path}: unexpected HTTP {status}",
    )

    payload = json.loads(raw) if raw else {}

    latency = (
        time.perf_counter() - started
    ) * 1000

    return payload, latency


def database(sql):

    result = subprocess.run(
        [
            "docker",
            "exec",
            "-i",
            CONTAINER,
            "psql",
            "-X",
            "-qAt",
            "-v",
            "ON_ERROR_STOP=1",
            "-U",
            DATABASE_USER,
            "-d",
            DATABASE,
        ],
        input=sql,
        text=True,
        capture_output=True,
        check=True,
        timeout=30,
    )

    return result.stdout.strip()


def health():

    payload, _ = request(
        "GET",
        "/actuator/health",
    )

    require(
        payload["status"] == "UP",
        "Benchmark backend is unhealthy",
    )

    print("[PASS] Backend health: UP")


def authenticate():

    require(
        CREDENTIAL_FILE.exists(),
        "Benchmark credential file missing",
    )

    require(
        CREDENTIAL_FILE.stat().st_mode & 0o077 == 0,
        "Credential file permissions are unsafe",
    )

    accounts = json.loads(
        CREDENTIAL_FILE.read_text()
    )

    account = accounts["operator"]

    payload, latency = request(
        "POST",
        "/api/auth/login",
        body={
            "email": account["email"],
            "password": account["password"],
        },
    )

    require(
        payload["user"]["role"] == "OPERATOR",
        "Benchmark operator role mismatch",
    )

    require(
        payload["user"]["enabled"] is True,
        "Benchmark operator is disabled",
    )

    require(
        payload["expiresIn"] >= 300,
        "Token lifetime insufficient for benchmark",
    )

    print(
        f"[PASS] Operator authenticated: "
        f"{latency:.2f} ms"
    )

    return (
        payload["accessToken"],
        int(payload["user"]["id"]),
    )


def percentile(values, percent):

    ordered = sorted(values)

    index = max(
        0,
        math.ceil(len(ordered) * percent / 100) - 1,
    )

    return ordered[index]


def summarize(results):

    successful = [
        item
        for item in results
        if item["success"]
    ]

    latencies = [
        item["latencyMilliseconds"]
        for item in successful
    ]

    total = len(results)

    errors = total - len(successful)

    report = {
        "requests": total,
        "successful": len(successful),
        "errors": errors,
        "errorRatePercent": round(
            errors * 100 / total,
            4,
        ),
    }

    if latencies:

        report["latencyMilliseconds"] = {
            "min": round(min(latencies), 3),
            "mean": round(
                statistics.mean(latencies),
                3,
            ),
            "p50": round(
                percentile(latencies, 50),
                3,
            ),
            "p95": round(
                percentile(latencies, 95),
                3,
            ),
            "p99": round(
                percentile(latencies, 99),
                3,
            ),
            "max": round(max(latencies), 3),
        }

    return report


def write_json(path, data):

    path.write_text(
        json.dumps(data, indent=2) + "\n"
    )


def execute_stage(
    output,
    name,
    tasks,
    concurrency,
    operation,
    write=False,
):

    print(f"\n===== {name.upper()} =====")

    print("Concurrency:", concurrency)

    print("Requests:", len(tasks))

    started_at = utc_now()

    started = time.perf_counter()

    results = []

    def invoke(task):

        try:

            result = operation(task)

            result["success"] = True

            return result

        except Exception as error:

            return {
                "success": False,
                "operation": task["operation"],
                "errorType": type(error).__name__,
                "error": str(error)[:300],
            }

    with ThreadPoolExecutor(
        max_workers=concurrency
    ) as executor:

        futures = [
            executor.submit(invoke, task)
            for task in tasks
        ]

        for completed, future in enumerate(
            as_completed(futures),
            start=1,
        ):

            results.append(future.result())

            if (
                completed % 100 == 0
                or completed == len(tasks)
            ):

                print(
                    f"Progress: "
                    f"{completed}/{len(tasks)}",
                    flush=True,
                )

    elapsed = time.perf_counter() - started

    summary = summarize(results)

    summary.update({
        "name": name,
        "concurrency": concurrency,
        "startedAt": started_at,
        "finishedAt": utc_now(),
        "durationSeconds": round(elapsed, 3),
        "requestsPerSecond": round(
            len(results) / elapsed,
            3,
        ),
    })

    groups = {}

    for item in results:

        groups.setdefault(
            item["operation"], []
        ).append(item)

    summary["operations"] = {
        key: summarize(items)
        for key, items in sorted(groups.items())
    }

    summary["errorSamples"] = [
        item
        for item in results
        if not item["success"]
    ][:10]

    p95_limit = 1000 if write else 500

    p99_limit = 2000 if write else 1000

    passed = (
        summary["errors"] == 0
        and all(
            group["latencyMilliseconds"]["p95"]
                <= p95_limit
            and group["latencyMilliseconds"]["p99"]
                <= p99_limit
            for group in summary["operations"].values()
        )
    )

    summary["acceptanceCriteriaPassed"] = passed

    write_json(
        output / f"{name}.json",
        summary,
    )

    print(json.dumps(summary, indent=2))

    require(
        passed,
        f"Stage failed acceptance criteria: {name}",
    )

    print(f"[PASS] {name}")

    return results, summary


WORKLOADS = (
    (
        "SIMULATION",
        {
            "durationMs": 100,
            "failureMode": "NONE",
        },
    ),
    (
        "DATA_PROCESSING",
        {
            "operation": "SUM",
            "values": [1, 2, 3, 4, 5],
        },
    ),
    (
        "REPORT_GENERATION",
        {
            "title": "Benchmark report",
            "values": [10, 20, 30, 40, 50],
        },
    ),
    (
        "CHECKSUM",
        {
            "input": "TaskMesh benchmark",
            "algorithm": "SHA-256",
        },
    ),
    (
        "BATCH_PROCESSING",
        {
            "operation": "UPPERCASE",
            "items": ["taskmesh", "benchmark"],
        },
    ),
    (
        "HEALTH_CHECK",
        {
            "check": "ALL",
        },
    ),
)


def create_configuration(prefix, index):

    job_type, payload = WORKLOADS[
        index % len(WORKLOADS)
    ]

    return {
        "name": f"{prefix}-{index:04d}",
        "description": "Isolated performance benchmark job",
        "jobType": job_type,
        "priority": "NORMAL",
        "payload": payload,
        "timeoutSeconds": 30,
        "maxRetries": 0,
        "retryDelaySeconds": 1,
    }


def create_job(token, operator_id, task):

    configuration = task["configuration"]

    payload, latency = request(
        "POST",
        "/api/jobs",
        body=configuration,
        token=token,
        expected_status=201,
    )

    require(
        payload["name"] == configuration["name"],
        "Created job name mismatch",
    )

    require(
        payload["createdBy"] == operator_id,
        "Created job ownership mismatch",
    )

    require(
        payload["jobType"] == configuration["jobType"],
        "Created job type mismatch",
    )

    require(
        int(payload["id"]) > 0,
        "Invalid job ID",
    )

    return {
        "operation": "createJob",
        "latencyMilliseconds": latency,
        "jobId": int(payload["id"]),
        "name": payload["name"],
        "jobType": payload["jobType"],
    }


def read_job(token, operator_id, task):

    if task["operation"] == "getJob":

        job_id = task["jobId"]

        payload, latency = request(
            "GET",
            f"/api/jobs/{job_id}",
            token=token,
        )

        require(
            payload["id"] == job_id
            and payload["createdBy"] == operator_id,
            "Job retrieval identity mismatch",
        )

    else:

        payload, latency = request(
            "GET",
            "/api/jobs?page=0&size=20",
            token=token,
        )

        require(
            payload["totalElements"] == JOB_COUNT,
            "Unexpected job count in paginated response",
        )

        require(
            len(payload["content"]) == 20,
            "Unexpected page size",
        )

        require(
            all(
                job["createdBy"] == operator_id
                for job in payload["content"]
            ),
            "Unexpected job ownership",
        )

    return {
        "operation": task["operation"],
        "latencyMilliseconds": latency,
    }


def main():

    parser = argparse.ArgumentParser(
        description=__doc__
    )

    parser.add_argument(
        "--confirm-isolated-target",
        action="store_true",
        required=True,
    )

    parser.add_argument(
        "--output-directory",
        type=Path,
        required=True,
    )

    args = parser.parse_args()

    output = args.output_directory

    output.mkdir(
        parents=True,
        exist_ok=False,
    )

    print("===== VERIFY BENCHMARK SAFETY =====")

    require(
        database(
            "SELECT current_database(), current_user;"
        ) == f"{DATABASE}|{DATABASE_USER}",
        "Benchmark database identity mismatch",
    )

    require(
        database(
            "SELECT count(*) FROM app_users;"
        ) == "2",
        "Unexpected benchmark account inventory",
    )

    require(
        database(
            "SELECT count(*) FROM jobs;"
        ) == "0",
        "Benchmark already contains jobs. "
        "Do not rerun automatically.",
    )

    require(
        database(
            "SELECT count(*) FROM job_executions;"
        ) == "0",
        "Benchmark already contains executions",
    )

    require(
        database(
            "SELECT count(*) FROM job_schedules;"
        ) == "0",
        "Benchmark already contains schedules",
    )

    health()

    token, operator_id = authenticate()

    profile, _ = request(
        "GET",
        "/api/users/me",
        token=token,
    )

    require(
        profile["id"] == operator_id,
        "Operator identity mismatch",
    )

    run_id = uuid.uuid4().hex[:12]

    prefix = f"benchmark-{run_id}"

    report = {
        "schemaVersion": 1,
        "startedAt": utc_now(),
        "runId": run_id,
        "database": DATABASE,
        "target": BASE_URL,
        "operatorId": operator_id,
        "stages": [],
    }

    jobs = []

    create_tasks = [
        {
            "operation": "createJob",
            "configuration": create_configuration(
                prefix,
                index,
            ),
        }
        for index in range(JOB_COUNT)
    ]

    for name, tasks, concurrency in (
        (
            "job-create-smoke",
            create_tasks[:1],
            1,
        ),
        (
            "job-create-concurrent",
            create_tasks[1:],
            5,
        ),
    ):

        results, summary = execute_stage(
            output,
            name,
            tasks,
            concurrency,
            lambda task: create_job(
                token,
                operator_id,
                task,
            ),
            write=True,
        )

        jobs.extend(results)

        report["stages"].append(summary)

        health()

    job_ids = sorted(
        item["jobId"]
        for item in jobs
    )

    require(
        len(job_ids) == JOB_COUNT
        and len(set(job_ids)) == JOB_COUNT,
        "Missing or duplicate job IDs",
    )

    write_json(
        output / "created-jobs.json",
        jobs,
    )

    print("\n===== VERIFY DATABASE PERSISTENCE =====")

    rows = database("""
        SELECT id, created_by, name
        FROM jobs
        ORDER BY id;
    """).splitlines()

    expected = {
        f"{item['jobId']}|{operator_id}|{item['name']}"
        for item in jobs
    }

    require(
        len(rows) == JOB_COUNT
        and set(rows) == expected,
        "API and database job inventory mismatch",
    )

    print("[PASS] All 100 jobs persisted correctly")

    for concurrency in READ_CONCURRENCY:

        tasks = []

        for index in range(READS_PER_PROFILE // 2):

            tasks.append({
                "operation": "getJob",
                "jobId": job_ids[
                    index % JOB_COUNT
                ],
            })

            tasks.append({
                "operation": "listJobs",
            })

        _, summary = execute_stage(
            output,
            f"authenticated-read-{concurrency}",
            tasks,
            concurrency,
            lambda task: read_job(
                token,
                operator_id,
                task,
            ),
        )

        report["stages"].append(summary)

        health()

    print("\n===== FINAL DATABASE VERIFICATION =====")

    final_rows = database("""
        SELECT id, created_by, name
        FROM jobs
        ORDER BY id;
    """).splitlines()

    require(
        rows == final_rows,
        "Job inventory changed during read workload",
    )

    require(
        database(
            "SELECT count(*) FROM job_executions;"
        ) == "0",
        "Unexpected execution creation",
    )

    require(
        database(
            "SELECT count(*) FROM job_schedules;"
        ) == "0",
        "Unexpected schedule creation",
    )

    print("[PASS] Exactly 100 benchmark jobs")
    print("[PASS] No executions created")
    print("[PASS] No schedules created")

    health()

    report.update({
        "finishedAt": utc_now(),
        "jobsCreated": len(job_ids),
        "totalRequests": sum(
            stage["requests"]
            for stage in report["stages"]
        ),
        "totalSuccessful": sum(
            stage["successful"]
            for stage in report["stages"]
        ),
        "totalErrors": sum(
            stage["errors"]
            for stage in report["stages"]
        ),
        "databasePersistenceVerified": True,
        "jobInventoryUnchangedDuringReads": True,
        "acceptanceCriteriaPassed": True,
    })

    write_json(
        output / "comparative-summary.json",
        report,
    )

    print("\n===== COMPARATIVE SUMMARY =====")

    for stage in report["stages"]:

        latency = stage["latencyMilliseconds"]

        print(
            f"{stage['name']}: "
            f"{stage['requests']} requests, "
            f"{stage['requestsPerSecond']} req/s, "
            f"P95={latency['p95']} ms, "
            f"P99={latency['p99']} ms, "
            f"errors={stage['errors']}"
        )

    print("\nTotal requests:", report["totalRequests"])

    print("Successful:", report["totalSuccessful"])

    print("Errors:", report["totalErrors"])

    print("Evidence:", output)

    print(
        "[PASS] Authenticated API benchmark completed"
    )


if __name__ == "__main__":

    main()
