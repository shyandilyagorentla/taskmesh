#!/usr/bin/env python3

"""Bounded local job execution benchmark."""

import argparse
import importlib.util
import json
import statistics
import time
import uuid

from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from pathlib import Path


SPEC = importlib.util.spec_from_file_location(
    "authenticated_benchmark",
    Path(__file__).with_name(
        "run-authenticated-api-benchmark.py"
    ),
)

api = importlib.util.module_from_spec(SPEC)

SPEC.loader.exec_module(api)

JOB_COUNT = 100

CONCURRENCY = 5

COMPLETION_TIMEOUT = 240

FAILURE_STATUSES = {
    "FAILED",
    "TIMED_OUT",
    "DEAD_LETTER",
    "CANCELLED",
}


def require(condition, message):

    if not condition:
        raise RuntimeError(message)


def parallel(tasks, operation, label):

    results = []

    with ThreadPoolExecutor(
        max_workers=CONCURRENCY
    ) as executor:

        futures = [
            executor.submit(operation, task)
            for task in tasks
        ]

        for index, future in enumerate(
            as_completed(futures),
            start=1,
        ):

            results.append(future.result())

            if index % 10 == 0 or index == len(tasks):

                print(
                    f"{label}: {index}/{len(tasks)}",
                    flush=True,
                )

    return results


def get_all_jobs(token):

    jobs = []

    for page in range(5):

        payload, _ = api.request(
            "GET",
            f"/api/jobs?page={page}&size=20",
            token=token,
        )

        require(
            payload["totalElements"] == JOB_COUNT,
            "Unexpected benchmark job count",
        )

        jobs.extend(payload["content"])

    require(
        len(jobs) == JOB_COUNT
        and len({job["id"] for job in jobs}) == JOB_COUNT,
        "Invalid benchmark job inventory",
    )

    return sorted(jobs, key=lambda job: job["id"])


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

    require(
        api.BASE_URL == "http://127.0.0.1:18093",
        "Unexpected benchmark target",
    )

    require(
        api.database(
            "SELECT current_database(), current_user;"
        ) == "taskmesh_benchmark|taskmesh_benchmark_user",
        "Database identity mismatch",
    )

    require(
        api.database(
            "SELECT count(*) FROM job_executions;"
        ) == "0",
        "Executions already exist; reconcile before rerunning",
    )

    api.health()

    token, operator_id = api.authenticate()

    jobs = get_all_jobs(token)

    require(
        all(
            job["createdBy"] == operator_id
            and job["status"] == "DRAFT"
            and job["name"].startswith("benchmark-")
            for job in jobs
        ),
        "Unexpected benchmark job ownership or status",
    )

    print("\n===== BENCHMARK JOB INVENTORY =====")

    print(
        json.dumps(
            dict(Counter(
                job["jobType"] for job in jobs
            )),
            indent=2,
        )
    )

    api.write_json(
        output / "initial-jobs.json",
        jobs,
    )

    print("\n===== ACTIVATE BENCHMARK JOBS =====")

    def activate(job):

        result, latency = api.request(
            "POST",
            f"/api/jobs/{job['id']}/activate",
            body={
                "expectedVersion": job["version"],
            },
            token=token,
        )

        require(
            result["id"] == job["id"]
            and result["status"] == "ACTIVE",
            "Job activation verification failed",
        )

        return {
            "jobId": result["id"],
            "jobType": result["jobType"],
            "latencyMilliseconds": latency,
        }

    active = parallel(
        jobs,
        activate,
        "Activated",
    )

    api.write_json(
        output / "activated-jobs.json",
        active,
    )

    print("[PASS] All 100 jobs activated")

    api.health()

    print("\n===== SUBMIT LOCAL EXECUTIONS =====")

    started_at = api.utc_now()

    started = time.perf_counter()

    def submit(job):

        result, latency = api.request(
            "POST",
            f"/api/jobs/{job['jobId']}/executions",
            token=token,
            expected_status=201,
        )

        require(
            result["jobId"] == job["jobId"],
            "Execution job identity mismatch",
        )

        require(
            result["triggeredBy"] == operator_id,
            "Execution ownership mismatch",
        )

        execution_id = str(
            uuid.UUID(result["executionId"])
        )

        record = {
            "executionId": execution_id,
            "jobId": job["jobId"],
            "jobType": job["jobType"],
            "submissionLatencyMilliseconds": latency,
        }

        # Preserve each successful submission independently.
        api.write_json(
            output / f"submitted-{execution_id}.json",
            record,
        )

        return record

    submitted = parallel(
        active,
        submit,
        "Submitted",
    )

    submission_seconds = time.perf_counter() - started

    require(
        len({
            item["executionId"]
            for item in submitted
        }) == JOB_COUNT,
        "Duplicate execution identifiers",
    )

    api.write_json(
        output / "submitted-executions.json",
        submitted,
    )

    print("[PASS] Exactly 100 unique executions submitted")

    print(
        f"Submission throughput: "
        f"{JOB_COUNT / submission_seconds:.2f}/s"
    )

    print("\n===== WAIT FOR EXECUTION COMPLETION =====")

    pending = {
        item["executionId"]: item
        for item in submitted
    }

    completed = {}

    deadline = time.monotonic() + COMPLETION_TIMEOUT

    last_progress = 0

    def inspect(execution_id):

        result, _ = api.request(
            "GET",
            f"/api/executions/{execution_id}",
            token=token,
        )

        require(
            result["executionId"] == execution_id,
            "Execution retrieval identity mismatch",
        )

        return result

    with ThreadPoolExecutor(
        max_workers=CONCURRENCY
    ) as executor:

        while pending:

            require(
                time.monotonic() < deadline,
                f"Completion deadline exceeded: "
                f"{len(pending)} executions pending",
            )

            results = list(
                executor.map(
                    inspect,
                    list(pending),
                )
            )

            for result in results:

                execution_id = result["executionId"]

                require(
                    result["jobId"]
                    == pending[execution_id]["jobId"],
                    "Execution job ownership mismatch",
                )

                status = result["status"]

                if status in FAILURE_STATUSES:

                    api.write_json(
                        output / f"failed-{execution_id}.json",
                        result,
                    )

                    raise RuntimeError(
                        f"Execution {execution_id}: {status}"
                    )

                if status != "SUCCEEDED":
                    continue

                require(
                    result["attemptCount"] == 1,
                    "Unexpected execution attempt count",
                )

                require(
                    result["startedAt"] is not None
                    and result["completedAt"] is not None,
                    "Execution timestamps missing",
                )

                require(
                    result["resultPayload"] is not None,
                    "Successful execution has no result",
                )

                completed[execution_id] = result

                del pending[execution_id]

                api.write_json(
                    output / f"completed-{execution_id}.json",
                    result,
                )

            if (
                len(completed) != last_progress
                or not pending
            ):

                print(
                    f"Completed: {len(completed)}/{JOB_COUNT} "
                    f"| Pending: {len(pending)}",
                    flush=True,
                )

                last_progress = len(completed)

            if pending:
                time.sleep(1)

    observed_seconds = time.perf_counter() - started

    print("[PASS] All 100 executions succeeded")

    print("\n===== VERIFY DATABASE EXECUTION STATE =====")

    counts = api.database("""
        SELECT status, count(*)
        FROM job_executions
        GROUP BY status
        ORDER BY status;
    """)

    print(counts)

    require(
        counts == "SUCCEEDED|100",
        "Unexpected database execution outcomes",
    )

    require(
        api.database(
            "SELECT count(*) FROM job_executions;"
        ) == "100",
        "Unexpected execution count",
    )

    require(
        api.database(
            "SELECT count(*) FROM execution_attempts;"
        ) == "0",
        "Local execution must not create distributed attempt rows",
    )

    require(
        api.database(
            "SELECT count(*) FROM execution_leases;"
        ) == "0",
        "Execution leases remain after completion",
    )

    require(
        api.database(
            "SELECT count(*) FROM execution_dead_letters;"
        ) == "0",
        "Unexpected dead-letter executions",
    )

    require(
        api.database(
            "SELECT count(*) FROM workers;"
        ) == "0",
        "Unexpected distributed worker activity",
    )

    require(
        api.database(
            "SELECT count(*) FROM job_executions "
            "WHERE execution_engine = 'LOCAL' "
            "AND attempt_count = 1;"
        ) == "100",
        "Unexpected logical local attempt count",
    )

    print("[PASS] Database execution integrity verified")

    print("\n===== CALCULATE EXECUTION TIMINGS =====")

    def parse_timestamp(value):

        return datetime.fromisoformat(
            value.replace("Z", "+00:00")
        )

    timings = []

    samples = {}

    for result in completed.values():

        started_time = parse_timestamp(
            result["startedAt"]
        )

        completed_time = parse_timestamp(
            result["completedAt"]
        )

        duration = (
            completed_time - started_time
        ).total_seconds() * 1000

        require(
            duration >= 0,
            "Invalid execution duration",
        )

        timings.append(duration)

        samples.setdefault(
            result["jobType"],
            result["resultPayload"],
        )

    submission_latencies = [
        item["submissionLatencyMilliseconds"]
        for item in submitted
    ]

    execution_starts = [
        parse_timestamp(result["startedAt"])
        for result in completed.values()
    ]

    execution_ends = [
        parse_timestamp(result["completedAt"])
        for result in completed.values()
    ]

    engine_window = (
        max(execution_ends) - min(execution_starts)
    ).total_seconds()

    require(
        engine_window > 0,
        "Invalid engine measurement window",
    )

    report = {
        "schemaVersion": 1,
        "startedAt": started_at,
        "finishedAt": api.utc_now(),
        "target": api.BASE_URL,
        "database": "taskmesh_benchmark",
        "configuredExecutionMode": "LOCAL",
        "configuredHandlerConcurrency": 2,
        "jobCount": JOB_COUNT,
        "submitted": len(submitted),
        "succeeded": len(completed),
        "failed": 0,
        "attempts": 100,
        "remainingLeases": 0,
        "deadLetters": 0,
        "submissionSeconds": round(
            submission_seconds,
            3,
        ),
        "submissionThroughputPerSecond": round(
            JOB_COUNT / submission_seconds,
            3,
        ),
        "submissionLatencyMilliseconds": {
            "p50": round(
                api.percentile(submission_latencies, 50),
                3,
            ),
            "p95": round(
                api.percentile(submission_latencies, 95),
                3,
            ),
            "p99": round(
                api.percentile(submission_latencies, 99),
                3,
            ),
        },
        "observedSubmissionToCompletionSeconds": round(
            observed_seconds,
            3,
        ),
        "engineMeasurementWindowSeconds": round(
            engine_window,
            3,
        ),
        "engineCompletionThroughputPerSecond": round(
            JOB_COUNT / engine_window,
            3,
        ),
        "executionDurationMilliseconds": {
            "min": round(min(timings), 3),
            "mean": round(
                statistics.mean(timings),
                3,
            ),
            "p50": round(
                api.percentile(timings, 50),
                3,
            ),
            "p95": round(
                api.percentile(timings, 95),
                3,
            ),
            "p99": round(
                api.percentile(timings, 99),
                3,
            ),
            "max": round(max(timings), 3),
        },
        "jobTypeDistribution": dict(
            Counter(
                result["jobType"]
                for result in completed.values()
            )
        ),
        "allExecutionResultsPresent": True,
        "sampleResults": samples,
        "databaseIntegrityVerified": True,
    }

    api.health()

    api.write_json(
        output / "local-execution-summary.json",
        report,
    )

    print("\n===== LOCAL EXECUTION SUMMARY =====")

    print(json.dumps(report, indent=2))

    print("\nEvidence:", output)

    print("[PASS] Local execution benchmark completed")


if __name__ == "__main__":

    main()
