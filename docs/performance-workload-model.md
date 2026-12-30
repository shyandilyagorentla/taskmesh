# TaskMesh Performance Workload Model

## Status

- Phase: 22
- Task: 22.2
- Status: Initial workload specification
- Baseline commit: phase-21-complete
- Baseline automated tests: 3,133
- Browser end-to-end tests: 16

The thresholds in this document are provisional local-development
acceptance targets. They are not production service-level
objectives and must be reviewed after the first measured baseline.

## 1. Benchmark principles

1. Use an isolated disposable environment.
2. Never run load tests against the existing application database.
3. Never reuse production credentials, worker secrets or JWT keys.
4. Record the exact source commit, runtime configuration and
   infrastructure limits for every run.
5. Separate load-generator overhead from application resource use.
6. Warm up the application before collecting measurements.
7. Record latency distributions, not only average latency.
8. Preserve raw benchmark output and infrastructure logs.
9. Run identical workloads when comparing two revisions.
10. Do not optimize a component until a repeatable bottleneck
    has been identified.

## 2. Audited local resource constraints

The current development Compose configuration defines:

| Component | Memory limit | CPU limit |
|---|---:|---:|
| PostgreSQL | 384 MB | 1.0 |
| Kafka | 1,536 MB | 1.5 |
| Redis | 128 MB | 0.5 |

Additional application limits:

| Setting | Current default |
|---|---:|
| Backend Hikari maximum pool | 5 |
| Backend Hikari minimum idle | 1 |
| Worker concurrent jobs | 4 |
| Local handler concurrency | 2 |
| Execution queue capacity | 1,000 |
| Scheduler batch size | 25 |
| Local execution batch size | 25 |
| Local execution poll interval | 500 ms |
| Distributed runtime batch size | 25 |
| Distributed worker search limit | 25 |
| Outbox publisher workers | 2 |
| Outbox publisher batch size | 25 |
| Worker result pending capacity | 16 |
| Worker result retry batch | 8 |

These are configuration defaults, not measured throughput
or capacity guarantees.

## 3. Workload profiles

### Profile A — API read baseline

Purpose:
Measure authenticated read endpoint latency and stability.

Concurrency levels:
- 5 concurrent virtual users
- 10 concurrent virtual users
- 20 concurrent virtual users

Each run:
- 2 minutes warm-up
- 5 minutes measurement
- 1 minute cool-down

Measure:
- Requests per second
- p50, p90, p95 and p99 latency
- HTTP status distribution
- Error rate
- Backend CPU and memory
- PostgreSQL active connections
- Hikari active, idle and pending connections

Use read-only endpoints and a dedicated benchmark account.

### Profile B — API write baseline

Purpose:
Measure the cost of creating and updating durable application
records under controlled concurrency.

Use unique benchmark-owned records and identifiers.

Measure:
- Successful writes per second
- p50, p95 and p99 response latency
- Validation and conflict responses
- Database transaction duration
- Database connection acquisition wait
- PostgreSQL lock waits
- Outbox rows created per successful operation

Never reuse an existing user's jobs or executions.

### Profile C — Local execution throughput

Purpose:
Measure the local execution pipeline independently from Kafka
and distributed worker dispatch.

Test concurrency:
- 1 handler
- 2 handlers
- 4 handlers

The configured local handler default is 2. Higher values are
experimental overrides, not production recommendations.

Measure:
- Accepted jobs per second
- Completed jobs per second
- Queue wait duration
- Execution duration
- Failed and retried executions
- Active handler count
- Queue depth
- Database writes per completed execution

### Profile D — Distributed worker throughput

Purpose:
Measure the complete distributed assignment path.

Test:
- One worker with concurrency 1
- One worker with concurrency 2
- One worker with concurrency 4
- Two independent workers
- Multiple workers with controlled capacity

Enable the required backend assignment, outbox, lifecycle
consumer, worker registration, assignment consumption and
result-reporting features explicitly.

Measure:
- Assignment publication rate
- Assignment consumption rate
- Claim-to-start latency
- Worker execution throughput
- Result reporting latency
- Retry-buffer occupancy
- Kafka consumer lag
- Worker capacity utilization
- Duplicate and rejected assignments

This profile requires an isolated Kafka broker and isolated
database, Redis instance and worker identities.

### Profile E — Scheduling and workflow

Purpose:
Measure schedule generation, due-schedule polling and
dependency-aware workflow progression.

Test:
- One-time schedules
- Fixed-rate schedules
- Fixed-delay schedules
- Cron schedules
- Small and large dependency graphs
- Parallel workflow branches

Measure:
- Scheduled-time to execution-creation latency
- Due-schedule processing rate
- Workflow node release latency
- Dependency evaluation duration
- Missed or duplicated schedule events
- Database query and lock duration

### Profile F — Real-time notification load

Purpose:
Measure authenticated WebSocket behavior under concurrent
sessions and execution lifecycle activity.

Test:
- 5 concurrent sessions
- 10 concurrent sessions
- 20 concurrent sessions

Measure:
- Connection establishment success
- Event delivery latency
- Disconnect and reconnect rate
- Recovery after temporary interruption
- Backend CPU and memory
- Per-session event isolation

### Profile G — Soak and stress

Soak:
- 10 concurrent virtual users
- 30 minutes initially
- Extend only after resource behavior is understood

Stress:
- Increase concurrency in controlled increments
- Stop when an acceptance threshold is breached
- Record the first saturated resource
- Do not continue into uncontrolled resource exhaustion

## 4. Provisional local acceptance targets

These are initial engineering targets for a small local
development environment. The measured baseline may show that
some need adjustment.

| Workload | Metric | Initial target |
|---|---|---:|
| API reads | p95 latency | <= 500 ms |
| API reads | p99 latency | <= 1,000 ms |
| API reads | HTTP error rate | < 0.5% |
| API writes | p95 latency | <= 1,000 ms |
| API writes | p99 latency | <= 2,000 ms |
| API writes | unexpected error rate | < 0.5% |
| Local execution | lost accepted jobs | 0 |
| Distributed execution | duplicate terminal outcomes | 0 |
| Scheduling | duplicate generated executions | 0 |
| Workflow | invalid dependency release | 0 |
| WebSocket | unauthorized event disclosure | 0 |
| Recovery | unreconciled active ownership | 0 |

Throughput targets will be established from measured results.
No fixed jobs-per-second target is assigned before the first
controlled run.

## 5. Required measurements

### HTTP

- Total requests
- Successful requests
- Failed requests
- Requests per second
- p50 latency
- p90 latency
- p95 latency
- p99 latency
- Maximum latency
- HTTP status codes

### JVM and application

- Process CPU
- Heap used and committed
- Non-heap memory
- Garbage collection count and duration
- Thread count
- Virtual-thread activity where observable
- Backend and worker process memory
- Application log errors

### PostgreSQL

- Active connections
- Idle connections
- Maximum connections
- Transaction rate
- Commit and rollback counts
- Lock waits
- Deadlocks
- Query duration
- Rows read and written
- Hikari active, idle and pending connections

### Redis

- Connected clients
- Used memory
- Evictions
- Command rate
- Command latency
- Rejected connections
- Keyspace statistics

### Kafka

- Messages published
- Messages consumed
- Consumer lag
- Publish failures
- Retry activity
- Rebalance activity
- Broker memory and CPU

### TaskMesh execution

- Queue depth
- Accepted executions
- Started executions
- Completed executions
- Failed executions
- Retried executions
- Dead-lettered executions
- Assignment dispatch duration
- Worker capacity utilization
- Execution lease recovery count
- Workflow progression duration

## 6. Isolation requirements

Every benchmark run must have:
- A unique run identifier.
- A unique disposable PostgreSQL database.
- A dedicated disposable Redis instance.
- A dedicated Kafka broker for distributed profiles.
- A unique Docker network.
- Dedicated benchmark accounts.
- Unique worker IDs and credentials.
- A dynamically allocated backend port.
- A dedicated evidence directory.

The harness must refuse to run if its target database,
Docker network or containers cannot be proven to belong
to the disposable benchmark environment.

Do not use:
- taskmesh
- taskmesh_test
- Existing application Redis namespaces
- Existing worker identities
- Existing JWT signing secrets
- Existing Docker volumes

## 7. Observability configuration

The backend has an observability profile that exposes
health, info, metrics and Prometheus endpoints.

The worker has a separate observability profile and
management port configuration.

The API security configuration protects privileged
metrics access. Benchmark tooling must use a dedicated
authorized administrator account and must not disable
security to collect measurements.

Capture:
- /actuator/health
- /actuator/metrics
- /actuator/prometheus

Only collect endpoints that are enabled by the active
profile and authorized for the benchmark identity.

## 8. Reproducibility manifest

Every benchmark evidence directory must contain:

- manifest.json
- workload.json
- results.json
- summary.md
- backend.log
- worker.log, when applicable
- postgres.log
- redis.log
- kafka.log, when applicable
- resource-samples.json
- environment.txt

The manifest must record:
- Git commit
- Git tag, if present
- Benchmark run ID
- Start and end timestamps
- Java version
- Maven version
- Node version, if frontend tooling is used
- Docker and Compose versions
- Container image versions
- CPU and memory limits
- Active Spring profiles
- Relevant non-secret application settings
- Workload concurrency and duration
- Test outcome

Never record passwords, JWTs, worker secrets or other
credentials in benchmark evidence.

## 9. Comparison rules

A performance comparison is valid only when:
- The workload definition is identical.
- The runtime configuration is equivalent.
- The infrastructure limits are equivalent.
- The same warm-up and measurement durations are used.
- The same endpoint and data shape are used.
- The same measurement tool and version are used.

Report both absolute values and percentage changes.

Do not declare an optimization successful if it improves
average latency while materially worsening p95, p99,
error rate, correctness or resource consumption.

## 10. Phase 22 completion criteria

Phase 22 is complete only when:
- API load tests are repeatable.
- Job submission throughput is measured.
- Local and distributed worker throughput are measured.
- Scheduling and workflow latency are measured.
- PostgreSQL, Redis and Kafka resource behavior is measured.
- WebSocket load is measured.
- Concurrency stress tests pass.
- Worker and infrastructure failure recovery are verified.
- Performance regression checks are reproducible.
- Evidence is retained and documented.
- The full functional regression remains green.

## API load runner

The initial API load runner is `scripts/run-api-load-test.py`.

It performs bounded, read-only GET requests against `/api/system/info`.
It accepts loopback targets only and requires the explicit
`--confirm-isolated-target` flag. It does not create jobs or modify application
records.

Example command (replace the port with the disposable benchmark backend's
actual port):

```bash
python3 scripts/run-api-load-test.py \
  --base-url http://127.0.0.1:18093 \
  --confirm-isolated-target \
  --concurrency 5 \
  --warmup-seconds 15 \
  --duration-seconds 60
```
