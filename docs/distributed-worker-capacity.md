# Distributed Worker Capacity Management

## Overview

TaskMesh Phase 10.2 introduces transactional worker capacity
reservation and ownership-bound capacity release.

PostgreSQL is the authoritative store for durable worker capacity.
Redis supplies advisory live worker availability information.

## Production components

### DistributedWorkerCapacityRepository

Performs a guarded atomic UPDATE of the worker registry.

Reservations require an existing transaction and validate:

- Worker identity and process instance.
- ONLINE or BUSY worker status.
- Supported job type.
- Available registered capacity.
- Nonnegative active job counter.

Successful reservations increment active_jobs and the worker version.

### LiveWorkerCapacityReservationService

Acquires a PostgreSQL worker row lock before evaluating current
durable worker state and Redis presence.

Availability validation checks:

- Current worker instance.
- Registered worker capacity.
- Supported job type.
- Live presence availability.
- Worker admission state.
- Available execution slots.
- Available pending-result slots.

Missing, malformed or unavailable presence fails closed through
the existing availability policy.

The service is enabled only when worker presence is enabled.

### DistributedWorkerCapacityReleaseService

Releases a durable capacity slot only when the matching execution
ownership lease transitions from ACTIVE to RELEASED or EXPIRED.

Ownership validation includes:

- Worker registry identifier.
- Worker process instance.
- Execution identifier.
- Attempt identifier.
- Fencing token.
- Terminal attempt status.
- Current lease status.

An EXPIRED transition requires an abandoned attempt and an
expired lease.

Duplicate release requests do not decrement capacity again.

## Transaction contract

All capacity operations require an enclosing transaction.

A reservation must be committed together with its corresponding
execution ownership records.

A release must participate in the enclosing execution
finalization or recovery transaction.

The ownership coordinator must follow the established lock order:

1. Worker.
2. Parent job.
3. Execution.
4. Execution attempt.
5. Execution lease.
6. Assignment inbox.

Callers must acquire the required earlier lifecycle locks
before invoking the relevant capacity primitives.

A failed ownership operation must roll back its entire
transaction.

## Concurrency guarantees

The guarded reservation UPDATE prevents the durable active job
counter from exceeding registered worker capacity.

Concurrent reservations serialize through PostgreSQL row locks.

Live presence is evaluated after acquiring the worker lock.

Independent workers can progress without sharing a worker row lock.

Concurrent releases serialize through the worker row lock and
validate the current lease status.

Lease release and capacity decrement roll back together.

## Limitations

Redis presence is not part of the PostgreSQL transaction.

Presence snapshots can change or expire after validation.

The durable reservation counter does not independently reserve
worker-local execution slots or pending-result slots.

The capacity primitives do not independently establish execution
ownership or authenticate worker results.

Production distributed claims, grant delivery, assignment dispatch,
result application and expired lease recovery orchestration remain
future implementation stages.

The capacity primitives are not yet connected to a production
distributed scheduler.

## Verification

Phase 10.2 introduces 52 automated integration tests:

| Test suite | Tests |
| --- | ---: |
| DistributedWorkerCapacityRepositoryTest | 15 |
| DistributedWorkerCapacityConcurrencyTest | 5 |
| LiveWorkerCapacityReservationServiceTest | 12 |
| LiveWorkerCapacityConcurrencyTest | 4 |
| DistributedWorkerCapacityReleaseServiceTest | 12 |
| DistributedWorkerCapacityReleaseConcurrencyTest | 4 |
| Total | 52 |

The complete regression verification includes:

- Common: 336 tests.
- Backend: 907 tests.
- Worker: 234 tests.
- Frontend: 19 tests.
- Total: 1496 tests.

All tests passed without failures, errors or skipped tests.

Frontend linting and production compilation passed.

No database migrations were required by Phase 10.2.
