# TaskMesh Performance and Resilience Verification

## Verification environment

- Apple Silicon M2, 8 GB RAM
- Java 21 and Spring Boot
- PostgreSQL, Redis and single-broker Kafka
- Isolated loopback benchmark infrastructure
- Dedicated disposable browser-test infrastructure

Measurements represent local benchmark behavior rather
than production capacity guarantees.

## HTTP performance

| Workload | Requests | Successful throughput |
|---|---:|---:|
| Basic API smoke and sustained workloads | 6,845,307 | Peak 7,640.45 requests/s |
| Authenticated API benchmark | 3,100 | Peak read 840.476 requests/s |
| Authenticated soak | 17,940 | 9.956 requests/s |

The basic workload uses a lightweight system endpoint.
It must not be interpreted as database transaction throughput.

Authenticated reads were tested at concurrency levels
5, 10 and 20. The sustained authenticated soak used
10 paced clients sharing one operator identity.

The accepted soak completed 1,802.018 seconds with
zero request failures, zero identity mismatches and
six successful authentication renewals.

| Soak metric | Result |
|---|---:|
| Mean latency | 12.841 ms |
| P95 latency | 25.061 ms |
| P99 latency | 43.288 ms |
| Error rate | 0% |

## Execution performance

| Metric | Local | Distributed |
|---|---:|---:|
| Completed executions | 100 | 100 |
| Processing window | 60.215 s | 40.824 s |
| Completion throughput | 1.661 jobs/s | 2.450 jobs/s |
| Mean execution duration | 50.412 ms | 45.821 ms |
| P95 execution duration | 147.013 ms | 135.336 ms |
| P99 execution duration | 204.238 ms | 150.460 ms |

Both distributed workers completed 50 executions.

The distributed workload was recovered from an existing
queue after draining a historical outbox backlog.
This is not a controlled clean-start scalability comparison.

The isolated benchmark used a 200 ms outbox polling
interval. The benchmark setting does not establish
an optimal production configuration.

## Scheduling and workflows

- One automatic scheduled execution completed.
- A three-node dependency workflow completed in order.
- Workflow request idempotency was verified.
- No duplicate scheduled executions were observed.

## Fault tolerance

| Verification | Result |
|---|---|
| Historical outbox backlog recovery | 192 records drained in 20.589 s |
| Reduced worker capacity | 10 successful executions |
| Single-broker Kafka outage recovery | 5 successful executions |
| Kafka outage and recovery window | 23.642 s |
| Automatic retry and dead-letter handling | Verified |
| Abrupt in-flight worker termination | Verified |
| Worker crash recovery window | 75.054 s |
| Fencing token progression | 1 to 2 |
| Active execution leases at completion | 0 |

Abrupt recovery terminated an isolated worker with SIGKILL.
The original attempt became ABANDONED and the surviving
worker completed the second attempt.

The Kafka test verifies outage recovery, not multi-broker
high availability or leader failover.

## Realtime notification performance

| Concurrent sessions | Successful sessions | Messages | P95 connection latency |
|---|---:|---:|---:|
| 5 | 5 | 40 | 70.274 ms |
| 10 | 10 | 80 | 46.611 ms |
| 20 | 20 | 160 | 60.008 ms |

Each connection profile observed notifications for 30 seconds.
All subscribers received common broadcast payloads.
All profiles used one administrator identity.

These measurements verify connection establishment and
broadcast delivery, not maximum connection capacity or
end-to-end notification latency.

## Regression verification

| Module | Tests passed |
|---|---:|
| Common | 396 |
| Backend | 2313 |
| Worker | 340 |
| Frontend | 68 |
| Browser | 16 |
| Total | 3133 |

All Java and frontend coverage non-regression gates passed
on the accepted measurement.

| Java module | Instruction | Branch | Line |
|---|---:|---:|---:|
| Common | 93.66% | 85.52% | 93.71% |
| Backend | 93.95% | 78.28% | 93.59% |
| Worker | 92.87% | 76.43% | 91.57% |

Frontend statement coverage: 59.32%.

Frontend branch coverage: 59.22%.

Frontend function coverage: 51.13%.

Frontend line coverage: 61.50%.

Frontend lint, TypeScript checks, production build and
all sixteen browser tests passed.

## Final isolated execution inventory

- Successful local executions: 100
- Successful distributed executions: 120
- Intentional dead letters: 1
- Total execution records: 221
- Active execution leases: 0
- Outstanding outbox publications: 0

## Observed failures and measurement limitations

The original authenticated soak recorded 6,760 failures.
The original client did not retain HTTP error status codes,
so the precise cause remains unconfirmed. A subsequent
complete run with authentication renewal, detailed failure
classification and idle-sleep prevention passed.

The first WebSocket benchmark used incorrect subscription
identifiers. Matching the documented operations subscription
contract resolved policy-violation disconnections without
weakening application authorization.

The initial worker branch coverage measurement was 75.77955%.
A controlled worker-module recheck produced 76.432197%,
recovering nine covered branches across:

- WorkerExecutionClaimClient
- WorkerHeartbeatHttpClient
- WorkerHeartbeatRuntime
- WorkerResultReportingClient

The configured coverage baseline was not reduced.
Both measurements are retained. The cause of run-to-run
coverage variation has not been fully established and
deterministic test hardening remains a release follow-up.

The sustained lightweight HTTP benchmark used a 60-second
warmup rather than the proposed 120-second warmup.
Authenticated throughput profiles used fixed-volume workloads.

A controlled clean-start local/distributed comparison,
distinct-account concurrency testing and multi-broker
failover testing remain outside the verified measurements.

## Benchmark tooling and evidence

Benchmark configuration:

- docker-compose.benchmark.yml
- .env.benchmark (local, excluded from version control)

Benchmark and verification scripts are available under scripts/.

The consolidated distributed and resilience runners contain
recovery-specific preconditions for the captured benchmark
database. They are not fresh-clone end-to-end automation.

Detailed execution, regression and benchmark evidence is
retained in local Git metadata directories and is not included
in repository history. Credentials, tokens and local environment
files must not be committed.

See performance-workload-model.md for workload design and
acceptance objectives.
