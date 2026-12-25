# Phase 11 — Retry Policies and Dead-Letter Management

Completion checkpoint: December 25, 2026

## 1. Overview

Phase 11 introduces production-oriented execution failure
classification, configurable retry strategies, durable retry
scheduling, execution engine ownership, and dead-letter replay.

Both local and distributed execution paths support the
retry policy architecture.

## 2. Failure Classification

Retryable failures include:

- Transient execution failures
- Execution timeouts
- Distributed lease expiration

Non-retryable failures include:

- Permanent execution failures
- Invalid execution payloads
- Unsupported or missing execution handlers

Cancellation takes precedence over retry scheduling.

## 3. Retry Policy Configuration

Supported strategies:

- FIXED
- EXPONENTIAL

Configuration boundaries:

- Maximum retries: 0–10
- Maximum execution attempts: 1–11
- Initial retry delay: 1–3600 seconds
- Maximum retry delay: 1–3600 seconds
- Maximum delay must not be below initial delay
- Exponential jitter: 0–50 percent
- Fixed retry strategy requires zero jitter

Exponential retry delays are capped at the configured maximum.
Jitter is bounded and persisted when the retry is scheduled.

## 4. Durable Retry Scheduling

Retry eligibility is persisted in PostgreSQL.

Execution configuration is snapshotted when an execution
is created, preventing later job configuration changes from
altering the execution's original retry policy.

Retry eligibility timestamps survive backend JVM restarts.

Execution engine ownership prevents conflicting local and
distributed processing of the same execution.

## 5. Distributed Execution Enqueue

DistributedExecutionEnqueueScheduler connects newly created
SCHEDULED executions to the distributed execution queue.

The scheduler:

- Uses PostgreSQL database time.
- Processes bounded batches.
- Reuses transactional execution lifecycle transitions.
- Excludes future and inactive executions.
- Does not claim or execute local handlers.
- Preserves audit and transactional outbox consistency.

Four integration tests verify enqueue behavior.

## 6. Dead-Letter Management

Dead-letter executions are registered durably in PostgreSQL.

Registry states:

- OPEN
- REPLAYED

Manual replay:

- Creates a new execution UUID.
- Preserves the original terminal execution.
- Preserves the original execution configuration.
- Provides an independent retry budget.
- Uses optimistic version validation.
- Supports request-level idempotency.
- Rejects conflicting replay requests.
- Records transactional audit and outbox events.

## 7. REST API

GET /api/dead-letters

GET /api/dead-letters/{executionId}

POST /api/dead-letters/{executionId}/replay

Example replay request:

    {
      "requestId": "<unique UUID>",
      "expectedVersion": 0
    }

Successful first replay: HTTP 201.

Idempotent repeated replay: HTTP 200.

Conflicting replay request: HTTP 409.

Authorization and resource ownership are enforced.

## 8. Database Migrations

Phase 11 introduces:

- V19: Execution retry policy snapshots
- V20: Execution engine ownership
- V21: Immutable execution engine ownership
- V22: Dead-letter registry and replay lineage

Total successful migrations: 22.

Dead-letter registry constraints: 12.

Phase 11 integrity triggers: 2.

## 9. Kafka Integration

Dedicated event:

EXECUTION_DEAD_LETTER_REPLAYED

The replay event and replacement execution creation event
are persisted transactionally through the outbox.

Live verification confirms publication and successful
consumer processing with matching Kafka partition and
offset identities.

Ordering across different execution partition keys is
not guaranteed.

## 10. Automated Verification

| Module | Passed |
|--------|-------:|
| Common | 348 |
| Backend | 1543 |
| Worker | 266 |
| Frontend | 19 |
| Total | 2176 |

Failures: 0
Errors: 0
Skipped: 0

Frontend lint warnings: 0
Frontend lint errors: 0
TypeScript compilation: PASSED
Production build: PASSED

## 11. Live Retry Verification

Fixed retry delays:

3, 3, 3 seconds.

Exponential retry delays:

2, 4, 8, 12 seconds.

Exponential retry delays with jitter:

6, 11, 17, 20 seconds.

All delays matched their configured bounds.

Early retry claims: 0.
Retry budget violations: 0.

## 12. JVM Restart Verification

A persisted 72-second exponential retry delay survived
backend JVM shutdown.

The retry became overdue while the backend was offline.

After restarting:

- Original retry timestamp preserved.
- Jitter was not resampled.
- Exactly one retry scheduling event retained.
- Exactly two attempts completed.
- Fencing token advanced.
- Dead-letter registry remained consistent.

## 13. Live Replay Verification

- Original execution preserved.
- Exactly one replacement created.
- Five duplicate requests verified.
- One conflicting replay request rejected.
- Both transactional audits verified.
- Kafka publication verified for both events.
- Kafka consumption verified for both events.
- Duplicate replacement executions: 0.

## 14. Final Live Database Inventory

| Metric | Result |
|--------|-------:|
| Jobs | 7 |
| Executions | 8 |
| Distributed attempts | 20 |
| Retry scheduling transitions | 12 |
| Successful executions | 1 |
| Dead-lettered executions | 7 |
| Open dead letters | 6 |
| Replayed dead letters | 1 |
| Active leases | 0 |
| Occupied worker slots | 0 |
| Unpublished outbox events | 0 |
| Unconsumed lifecycle events | 0 |
| Unvalidated constraints | 0 |

All 19 final database inventory and integrity checks passed.

## 15. Verification Scope

Live verification was performed using an isolated PostgreSQL
database, an isolated Kafka broker, one backend JVM and two
distributed worker JVMs.

The restart scenario verifies distributed backend recovery.

Separate live local-engine JVM restart and new Kafka/Redis
outage scenarios are not claimed by this checkpoint.

Raw runtime evidence and synthetic test credentials are
retained locally under .git and are not committed.

## 16. Checkpoint

Phase 11 implementation and planned verification complete.

Automated tests: 2176.
Database migrations: 22.

Checkpoint tag: phase-11-complete.
