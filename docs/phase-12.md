# Phase 12 — Priority and Resource Scheduling

## Status

Completed: December 25, 2026

Phase 12 introduces priority-aware distributed
scheduling, capability-based worker selection,
capacity-aware load balancing, priority aging,
and transactional queue admission control.

## 12.1 — Priority-Based Dispatch

Execution priorities:

| Priority | Weight |
|----------|--------|
| LOW | 10 |
| NORMAL | 20 |
| HIGH | 30 |
| CRITICAL | 40 |

Implemented deterministic priority ordering,
FIFO tie-breaking, bounded discovery, and
keyset pagination.

## 12.2 — Worker Capability Matching

Worker selection filters candidates using
supported job types before applying pagination.

Implemented:

- Compatible worker discovery.
- Redis-backed worker availability.
- Bounded multi-page worker searching.
- Worker incarnation validation.
- Dispatch and claim eligibility revalidation.
- Unsupported job type protection.

## 12.3 — Capacity-Aware Load Balancing

Effective dispatch capacity accounts for:

- Durable worker capacity.
- Active execution count.
- Redis execution availability.
- Redis result-processing availability.
- Outstanding OPEN assignment commitments.

Workers are selected according to remaining
effective dispatch capacity.

Authoritative transactional dispatch checks
prevent concurrent assignment oversubscription.

## 12.4 — Priority Aging and Backpressure

### Priority aging

Queued executions receive an effective priority
increase of 10 for every 60 seconds of eligible
waiting time.

Maximum effective priority: 40.

Eligible waiting time begins at the later of
available_at and queued_at.

Original execution priorities remain unchanged.

Distributed discovery freezes its aging reference
timestamp across each pagination sweep.

Equal effective priorities are ordered by
eligible waiting timestamp and execution ID.

Priority aging applies to:

- Distributed execution discovery.
- Distributed worker claim discovery.
- Local queued execution discovery.

### Queue admission control

A PostgreSQL transaction-level advisory lock
serializes participating admission transactions.

The admission policy protects transitions from:

- SCHEDULED to QUEUED.
- Local RETRY_SCHEDULED to QUEUED.
- Distributed RETRY_SCHEDULED to QUEUED.

When the queue is full, executions retain their
existing lifecycle state and retry timestamp.

### Configuration

| Environment variable | Default |
|----------------------|---------|
| TASKMESH_PRIORITY_AGING_ENABLED | true |
| TASKMESH_MAX_QUEUED_EXECUTIONS | 1000 |

Setting the queue limit to zero disables
admission limiting.

All backend instances sharing a database must
use consistent admission configuration.

## 12.5 — Live Verification

Isolated runtime configuration:

- PostgreSQL database: taskmesh_phase12_live
- Kafka broker: taskmesh-phase12-kafka
- Redis namespace: phase12-live
- Backend port: 18193
- Worker ports: 18194 and 18195
- Two workers
- Two concurrent execution slots per worker
- Live queue capacity: eight

### Live workload results

| Workload | Successful executions |
|----------|-----------------------|
| Mixed-priority scheduling | 8/8 |
| Multi-worker capacity | 12/12 |
| Aging and backpressure | 16/16 |
| Total | 36/36 |

Additional results:

- 201 runtime observation samples.
- 18 executions processed by each worker.
- Peak sampled queue depth: eight.
- Peak sampled execution concurrency: four.
- Historical worker commitment peak: two each.
- 36 successful execution attempts.
- 36 claimed assignment intents.
- 36 released execution leases.
- 36 applied worker results.
- Zero duplicate execution attempts.
- Zero remaining OPEN assignments.
- Zero unfinished executions.
- Zero unpublished outbox events.
- Zero detected capacity violations.

The controlled aged LOW execution retained its
original weight of 10 while attaining effective
priority 40.

It was dispatched ahead of eight CRITICAL
executions after 240.310 seconds of simulated
eligible waiting time.

All eight scheduled stress-workload executions
passed through the real queue admission lifecycle.

## Automated Regression

| Module | Tests passed |
|--------|--------------|
| Common | 348 |
| Backend | 1592 |
| Worker | 266 |
| Frontend | 19 |
| Total | 2225 |

Phase 12 introduced 49 additional automated tests.

Final clean regression:

- Failures: 0
- Errors: 0
- Skipped: 0
- Successful database migrations: 22
- Invalid database indexes: 0
- Unvalidated database constraints: 0

## Implementation Boundaries

- Priority aging is non-preemptive.
- Aging does not change persisted base priority.
- Aging applies to QUEUED executions, not the
  scheduled backlog.
- Stable pagination is not a database-wide
  snapshot across independent transactions.
- Queue admission bounds participating
  transitions into QUEUED, not total stored
  executions or incoming HTTP requests.
- Scheduled executions may accumulate during
  sustained overload.
- Admission control serializes admission
  transactions across backend instances.
- Large-queue sorting and admission contention
  require further production-scale benchmarking.
- Live workload verification uses controlled
  simulation handlers and artificially aged
  timestamps.
- Periodic queue observations are not continuous
  measurements of every intermediate state.
- The live workload is not a production-scale
  sustained throughput benchmark.

## Verification Evidence

Local verification evidence is retained under:

- .git/phase12/
- .git/phase12-live/
- .git/phase12-live/final-evidence/

The live PostgreSQL database backup is preserved.

Runtime credentials, database dumps, raw logs,
and private verification evidence must not be
included in the published repository.
