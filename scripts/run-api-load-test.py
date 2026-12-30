#!/usr/bin/env python3
"""Bounded, read-only API load test for an isolated TaskMesh benchmark backend."""

from __future__ import annotations

import argparse
import concurrent.futures
import ipaddress
import json
import os
import statistics
import threading
import time
import urllib.error
import urllib.request
import uuid

from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit


API_PATH = "/api/system/info"
MAX_CONCURRENCY = 20
MAX_WARMUP_SECONDS = 60
MAX_DURATION_SECONDS = 300
REQUEST_TIMEOUT_SECONDS = 10


def parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run a bounded GET-only API load test against an isolated backend."
    )
    parser.add_argument(
        "--base-url",
        required=True,
        help="Loopback benchmark backend URL, e.g. http://127.0.0.1:18093",
    )
    parser.add_argument(
        "--confirm-isolated-target",
        action="store_true",
        help="Confirm that this is a disposable benchmark backend, not a normal app instance.",
    )
    parser.add_argument("--concurrency", type=int, default=5)
    parser.add_argument("--warmup-seconds", type=int, default=15)
    parser.add_argument("--duration-seconds", type=int, default=60)
    parser.add_argument(
        "--output-directory",
        default=".git/phase22/api-load",
    )
    return parser.parse_args()


def validate_target(base_url: str, confirmed: bool) -> str:
    if not confirmed:
        raise SystemExit(
            "Refusing to run without --confirm-isolated-target. "
            "Use only a disposable benchmark backend."
        )

    parsed = urlsplit(base_url)

    if parsed.scheme not in {"http", "https"}:
        raise SystemExit("Target must use http or https.")

    if not parsed.hostname or parsed.username or parsed.password:
        raise SystemExit("Target must have a hostname and must not contain credentials.")

    if parsed.path not in {"", "/"} or parsed.query or parsed.fragment:
        raise SystemExit("Pass only the backend origin; the runner selects its own API path.")

    hostname = parsed.hostname.lower()

    try:
        address = ipaddress.ip_address(hostname)
        is_loopback = address.is_loopback
    except ValueError:
        is_loopback = hostname == "localhost"

    if not is_loopback:
        raise SystemExit(
            "Remote targets are not permitted. Use a loopback URL for the isolated backend."
        )

    try:
        port = parsed.port
    except ValueError as exception:
        raise SystemExit(f"Invalid target port: {exception}") from exception

    if port is None:
        port = 443 if parsed.scheme == "https" else 80

    return f"{parsed.scheme}://{parsed.hostname}:{port}"


def percentile(values: list[float], percentage: float) -> float | None:
    if not values:
        return None

    ordered = sorted(values)
    position = (len(ordered) - 1) * percentage
    lower = int(position)
    upper = min(lower + 1, len(ordered))
    fraction = position - lower

    return ordered[lower] + (ordered[upper] - ordered[lower]) * fraction


def summarize(values: list[float]) -> dict[str, float | None]:
    return {
        "min": round(min(values), 2) if values else None,
        "mean": round(statistics.fmean(values), 2) if values else None,
        "p50": round(percentile(values, 0.50), 2) if values else None,
        "p90": round(percentile(values, 0.90), 2) if values else None,
        "p95": round(percentile(values, 0.95), 2) if values else None,
        "p99": round(percentile(values, 0.99), 2) if values else None,
        "max": round(max(values), 2) if values else None,
    }


def main() -> int:
    arguments = parse_arguments()

    if not 1 <= arguments.concurrency <= MAX_CONCURRENCY:
        raise SystemExit(f"Concurrency must be between 1 and {MAX_CONCURRENCY}.")

    if not 0 <= arguments.warmup_seconds <= MAX_WARMUP_SECONDS:
        raise SystemExit(
            f"Warmup must be between 0 and {MAX_WARMUP_SECONDS} seconds."
        )

    if not 1 <= arguments.duration_seconds <= MAX_DURATION_SECONDS:
        raise SystemExit(
            f"Duration must be between 1 and {MAX_DURATION_SECONDS} seconds."
        )

    base_url = validate_target(
        arguments.base_url,
        arguments.confirm_isolated_target,
    )
    target_url = f"{base_url}{API_PATH}"

    bearer_token = os.environ.get("TASKMESH_BENCHMARK_BEARER_TOKEN")
    request_headers = {
        "Accept": "application/json",
        "User-Agent": "TaskMesh-Isolated-Api-Load-Test/1.0",
    }

    if bearer_token:
        request_headers["Authorization"] = f"Bearer {bearer_token}"

    stop_event = threading.Event()
    state_lock = threading.Lock()
    result_lock = threading.Lock()

    measuring = False
    latencies_ms: list[float] = []
    status_counts: Counter[str] = Counter()
    error_messages: Counter[str] = Counter()
    response_bytes = 0
    total_requests = 0

    def worker() -> None:
        nonlocal response_bytes, total_requests

        while not stop_event.is_set():
            started = time.perf_counter()
            status_code = 0
            body_size = 0
            error_label = None

            request = urllib.request.Request(
                target_url,
                headers=request_headers,
                method="GET",
            )

            try:
                with urllib.request.urlopen(
                    request,
                    timeout=REQUEST_TIMEOUT_SECONDS,
                ) as response:
                    status_code = response.status
                    body = response.read()
                    body_size = len(body)

                    if not 200 <= status_code < 300:
                        error_label = f"http_{status_code}"

            except urllib.error.HTTPError as exception:
                status_code = exception.code
                error_label = f"http_{status_code}"
                try:
                    body_size = len(exception.read())
                except OSError:
                    body_size = 0

            except Exception as exception:  # noqa: BLE001
                error_label = type(exception).__name__

            elapsed_ms = (time.perf_counter() - started) * 1000

            with state_lock:
                record_result = measuring

            if record_result:
                with result_lock:
                    total_requests += 1
                    latencies_ms.append(elapsed_ms)
                    status_counts[str(status_code or "transport_error")] += 1
                    response_bytes += body_size

                    if error_label:
                        error_messages[error_label] += 1

    print("TaskMesh API load test")
    print(f"Target:      {target_url}")
    print(f"Method:      GET")
    print(f"Concurrency: {arguments.concurrency}")
    print(f"Warmup:      {arguments.warmup_seconds}s")
    print(f"Measurement: {arguments.duration_seconds}s")
    print("Safety:      loopback-only, read-only endpoint")
    print()

    executor = concurrent.futures.ThreadPoolExecutor(
        max_workers=arguments.concurrency,
        thread_name_prefix="taskmesh-api-load",
    )

    futures = [
        executor.submit(worker)
        for _ in range(arguments.concurrency)
    ]

    try:
        if arguments.warmup_seconds:
            print("Warming up...")
            time.sleep(arguments.warmup_seconds)

        with state_lock:
            measuring = True

        print("Measurement started.")
        measurement_started = time.perf_counter()
        time.sleep(arguments.duration_seconds)
        measurement_elapsed = time.perf_counter() - measurement_started

    except KeyboardInterrupt:
        print("\nInterrupted; stopping workers.")
        measurement_elapsed = 0.0

    finally:
        with state_lock:
            measuring = False

        stop_event.set()
        executor.shutdown(wait=True, cancel_futures=True)

    error_count = sum(error_messages.values())
    successful_requests = total_requests - error_count
    error_rate = (
        (error_count / total_requests) * 100
        if total_requests
        else 0.0
    )
    throughput = (
        total_requests / measurement_elapsed
        if measurement_elapsed > 0
        else 0.0
    )

    report = {
        "schemaVersion": 1,
        "runId": str(uuid.uuid4()),
        "startedAt": datetime.now(timezone.utc).isoformat(),
        "target": target_url,
        "method": "GET",
        "path": API_PATH,
        "concurrency": arguments.concurrency,
        "warmupSeconds": arguments.warmup_seconds,
        "requestedDurationSeconds": arguments.duration_seconds,
        "actualDurationSeconds": round(measurement_elapsed, 3),
        "requests": {
            "total": total_requests,
            "successful": successful_requests,
            "errors": error_count,
            "errorRatePercent": round(error_rate, 4),
            "requestsPerSecond": round(throughput, 2),
            "responseBytes": response_bytes,
        },
        "latencyMilliseconds": summarize(latencies_ms),
        "statusCounts": dict(status_counts),
        "errorsByType": dict(error_messages),
        "safety": {
            "loopbackTargetOnly": True,
            "readOnlyMethod": True,
            "existingApplicationDatabaseMutation": False,
            "endpoint": API_PATH,
        },
    }

    output_directory = Path(arguments.output_directory)
    output_directory.mkdir(parents=True, exist_ok=True)
    output_file = output_directory / f"api-load-{report['runId']}.json"
    output_file.write_text(
        json.dumps(report, indent=2) + "\n",
        encoding="utf-8",
    )

    print()
    print(f"Requests:       {total_requests}")
    print(f"Successful:     {successful_requests}")
    print(f"Errors:         {error_count}")
    print(f"Error rate:     {error_rate:.4f}%")
    print(f"Throughput:     {throughput:.2f} requests/second")
    print(f"Latency p50:    {report['latencyMilliseconds']['p50']} ms")
    print(f"Latency p90:    {report['latencyMilliseconds']['p90']} ms")
    print(f"Latency p95:    {report['latencyMilliseconds']['p95']} ms")
    print(f"Latency p99:    {report['latencyMilliseconds']['p99']} ms")
    print(f"Latency max:    {report['latencyMilliseconds']['max']} ms")
    print(f"HTTP statuses:  {dict(status_counts)}")
    print(f"Error types:    {dict(error_messages)}")
    print(f"Evidence:       {output_file}")

    return 0 if total_requests > 0 and error_count == 0 else 2


if __name__ == "__main__":
    raise SystemExit(main())
