# Distributed Execution Ownership

## Overview

TaskMesh establishes distributed execution ownership
through a transactional PostgreSQL claim mechanism.

Redis provides advisory worker availability and admission
information. PostgreSQL remains authoritative for durable
worker capacity, execution attempts, fencing tokens,
assignment bindings and execution leases.

Phase 10.3 implements the ownership foundation.
It does not activate distributed production scheduling.

## Components

### DistributedClaimEligibilityService

Validates the durable assignment, current worker
incarnation, worker capability, available capacity,
parent job status, execution status, expected execution
version and remaining attempt allowance.

Acquires worker, parent job and execution row locks.

Performs no durable ownership mutations.

### DistributedExecutionFencingService

Calculates the next positive fencing token from
the maximum historical token for an execution.

The calculation occurs while holding the execution
row lock inside a mandatory transaction.

Token allocation is scoped to an execution.

Historical execution attempts must be retained.

A calculated token becomes durable only when its
corresponding execution attempt commits.

### DistributedExecutionAttemptService

Persists a RUNNING execution attempt with the
authorized worker identity, worker incarnation,
attempt number and fencing token.

Revalidates execution eligibility before persistence.

The caller must already hold the lifecycle locks
and reserve the corresponding worker capacity.

### DistributedExecutionLeaseService

Establishes an ACTIVE lease for the exact persisted
execution attempt and ownership generation.

The current initial lease duration is the execution
timeout plus a 30-second result-reporting grace period.

The execution deadline remains limited by the
configured execution timeout.

An existing ACTIVE lease is never overwritten,
including an expired lease that remains ACTIVE.

Previously finalized RELEASED or EXPIRED leases
may be replaced by a newer ownership generation.

Lease replacement preserves the internal lease row ID,
regenerates the public lease UUID, increments the
lease version and resets renewal information.

Historical execution attempts remain intact.
Separate historical lease rows are not retained.

REVOKED lease replacement is not supported yet.

### DistributedExecutionClaimService

Coordinates the complete ownership transaction:

1. Validate assignment eligibility.
2. Acquire lifecycle locks.
3. Revalidate live Redis worker presence.
4. Reserve durable worker capacity.
5. Calculate the next fencing token.
6. Persist the execution attempt.
7. Establish the execution lease.
8. Lock and revalidate the assignment.
9. Bind the exact assignment to the attempt.
10. Transition the execution to RUNNING.
11. Persist execution lifecycle audit information.
12. Append the execution lifecycle outbox event.

All durable changes participate in the same
PostgreSQL transaction.

Unexpected failures after reservation must propagate
and cause transaction rollback.

A claim result must not be delivered to a worker
until the enclosing transaction commits.

### DistributedExecutionGrantService

Reconstructs the shared WorkerExecutionGrant contract
from durable PostgreSQL ownership records.

Validates the exact assignment binding, worker identity,
worker incarnation, execution version, attempt number,
fencing token, lease ownership and execution deadline.

Grant reconstruction requires an eligible RUNNING
execution and attempt, an ACTIVE unexpired lease and
remaining execution time.

No grant is returned when a durable result receipt
already exists for the attempt.

Grant reconstruction is read-only.

Repeated valid grant retrieval returns the same
ownership identity. It does not reserve additional
capacity or create another execution attempt.

A grant is a snapshot of ownership validity at
retrieval time, not a guarantee of future validity.

## Transaction Lock Order

Ownership operations follow this lock ordering:

    worker
      -> parent job
      -> execution
      -> execution attempt
      -> execution lease
      -> assignment inbox

The coordinator uses READ_COMMITTED isolation.

Existing lifecycle locks must be acquired before
calling lower-level mandatory transaction components.

## Assignment Binding Migration

Migration V16 adds:

    execution_attempts.assignment_event_id

The column references the durable assignment inbox.

A unique constraint prevents one assignment event
from being bound to multiple execution attempts.

The column remains nullable for backward compatibility
with existing historical attempts and test fixtures.

Every successful distributed coordinator claim
persists a non-null assignment binding.

The assignment inbox remains PENDING after claiming
to preserve compatibility with the result receipt
protocol.

## Feature Activation

The claim coordinator and grant service require:

    taskmesh.execution.distributed.enabled=true

Live worker presence infrastructure must also
be enabled for the claim coordinator.

The new services are disabled by default.

No production HTTP endpoint, grant delivery mechanism
or scheduler invokes these services yet.

Mutual exclusion between the local execution mode
and the distributed execution mode must be enforced
before production activation.

## Concurrency Guarantees Verified

Integration tests verify:

- Exclusive ownership under competing claims.
- Rejection of duplicate assignment claims.
- Concurrent worker capacity enforcement.
- Visibility of committed ownership from another transaction.
- Complete rollback of ownership mutations.
- Successful waiting claims after ownership rollback.
- Rollback after an assignment uniqueness violation.
- Actual PostgreSQL row-lock contention.
- Monotonic fencing based on retained attempt history.

## Automated Verification

Phase 10.3 introduces 72 integration tests:

| Test class | Tests |
|---|---:|
| DistributedClaimEligibilityServiceTest | 15 |
| DistributedExecutionFencingServiceTest | 10 |
| DistributedExecutionAttemptServiceTest | 10 |
| DistributedExecutionLeaseServiceTest | 10 |
| DistributedExecutionClaimServiceTest | 20 |
| DistributedExecutionClaimConcurrencyTest | 7 |
| Total | 72 |

The combined Phase 10.2 and Phase 10.3 ownership
regression contains 124 passing tests.

Full application regression:

| Module | Tests |
|---|---:|
| Common | 336 |
| Backend | 979 |
| Worker | 234 |
| Frontend | 19 |
| Total | 1568 |

The Java verification contains 1498 standard tests
and 51 explicitly executed integration tests.

All tests passed without failures, errors or skipped tests.

Frontend linting and production compilation passed.

All 16 database migrations were verified.

Database fixture cleanup, Redis fixture cleanup
and infrastructure health checks passed.

## Remaining Implementation Boundaries

The ownership foundation is not a complete production
distributed execution system.

Remaining work includes:

- Distributed candidate selection integration.
- Durable assignment dispatch and deduplication.
- Authenticated worker grant delivery.
- Worker-side execution deduplication.
- Enforcement of exact assignment binding during result receipt.
- Durable result application and ownership-bound capacity release.
- Expired lease recovery and retry coordination.
- Local and distributed execution mode exclusion.
- End-to-end distributed execution verification.

These requirements must be addressed before enabling
the distributed execution path in production.
