# Transactional Distributed Assignment Dispatch

## Overview

Phase 10.5 introduces durable assignment authorization
and transactional assignment dispatch for TaskMesh.

The implementation connects distributed execution
discovery, capacity-aware worker selection, transactional
outbox persistence, assignment receipt, execution ownership,
worker grants and durable result receipt.

Distributed runtime activation remains disabled.

## Architecture

The assignment lifecycle is:

1. Discover an eligible QUEUED execution.
2. Select a compatible worker using live presence.
3. Construct an advisory assignment plan.
4. Revalidate durable dispatch eligibility.
5. Persist the assignment event and OPEN intent atomically.
6. Publish the assignment through the transactional outbox.
7. Persist the worker assignment receipt.
8. Authorize and establish execution ownership.
9. Finalize the assignment intent as CLAIMED.
10. Reconstruct the authorized worker execution grant.
11. Receive and validate the worker execution result.

Actual broker delivery and runtime orchestration remain
subject to subsequent integration and recovery work.

## Durable Assignment Intents

Flyway migration:

V17__create_execution_assignment_intents.sql

The execution_assignment_intents table contains:

- Assignment event identity.
- Execution row identity.
- Worker registry identity.
- Worker process incarnation.
- Job type.
- Expected execution version.
- Assignment status.
- Assignment expiration deadline.
- Closure metadata.
- Creation and update timestamps.
- Optimistic version.

Foreign keys preserve relationships with the outbox,
execution and worker registry.

A partial unique index permits only one OPEN assignment
intent per execution.

Expired OPEN intents continue blocking replacement
dispatch until they are explicitly closed.

## Assignment Intent Lifecycle

Supported states:

- OPEN
- CLAIMED
- EXPIRED
- OBSOLETE

OPEN represents an outstanding assignment authorization.

CLAIMED represents an assignment that successfully
established durable execution ownership.

EXPIRED represents an assignment whose validity window
elapsed and whose expiration was explicitly recorded.

OBSOLETE represents an assignment that is no longer
eligible for execution ownership.

The schema enforces valid closure metadata and timestamps.

Authorization services enforce the currently implemented
OPEN-to-CLAIMED transition.

Expiration and obsolete-intent recovery orchestration
will be implemented in Phase 10.6.

## Assignment Event Contract

Event type:

EXECUTION_ASSIGNMENT_REQUESTED

Event version:

1

Kafka topic:

taskmesh.assignments.v1

Partition key:

Execution UUID.

Producer:

taskmesh-backend

The assignment payload contains:

- executionId
- jobId
- workerId
- workerInstanceId
- jobType
- expectedExecutionVersion

The event factory validates the serialized event envelope
and preserves exact payload and event identity.

Root assignment events use the event UUID as their
correlation UUID.

## Transactional Dispatch Eligibility

DistributedDispatchEligibilityService validates:

- Current worker registry and incarnation.
- Eligible worker status.
- Supported job type.
- Durable worker execution capacity.
- Active parent job.
- QUEUED execution status.
- Exact expected execution version.
- Execution availability and queue timestamps.
- Remaining execution attempt allowance.
- Absence of running execution attempts.
- Absence of unresolved ACTIVE or REVOKED leases.
- Absence of an existing OPEN assignment intent.

Worker dispatch admission accounts for both active
execution slots and outstanding OPEN assignment intents.

Admission allowance is calculated using:

maximum capacity - active jobs - outstanding intents

This is durable dispatch admission accounting rather
than an active execution reservation.

Redis presence remains advisory during assignment
planning and is revalidated during execution claiming.

## Atomic Assignment Persistence

DistributedAssignmentDispatchService coordinates
assignment persistence in a READ_COMMITTED transaction.

The coordinator:

1. Acquires durable eligibility locks.
2. Obtains the authoritative PostgreSQL timestamp.
3. Creates a canonical assignment event.
4. Inserts its PENDING transactional outbox record.
5. Inserts the corresponding OPEN assignment intent.
6. Rechecks the assignment validity window.

The outbox and assignment intent share the same event UUID.

Both records commit together or roll back together.

Dispatch does not:

- Change the execution to RUNNING.
- Increment active worker capacity.
- Establish an execution attempt.
- Establish an execution lease.
- Deliver an execution grant.
- Publish directly to Kafka.

The initial assignment validity window is 60 seconds.

Assignment expiration is independent of execution timeout
and execution lease expiration.

Authorization must be revalidated at claim time because
the validity window may elapse after dispatch.

## Transaction Lock Ordering

The distributed ownership transaction follows:

worker
  -> parent job
  -> execution
  -> assignment intent
  -> execution attempt
  -> execution lease
  -> assignment receipt

Dispatch acquires the relevant worker, parent job and
execution locks before persisting the assignment.

New coordinators must preserve compatible lock ordering.

The dispatch and ownership coordinators use READ_COMMITTED
isolation and require compatible enclosing transactions.

Results must not be delivered or acted upon before the
authoritative transaction successfully commits.

## Atomic Execution Claim Integration

DistributedExecutionClaimService requires an exact
OPEN and unexpired assignment intent before reserving
worker capacity.

DistributedAssignmentIntentAuthorizationService verifies:

- Assignment event UUID.
- Execution row identity.
- Worker registry identity.
- Worker incarnation.
- Job type.
- Expected execution version.
- OPEN status.
- Assignment validity deadline.

A successful claim establishes:

- Durable worker capacity reservation.
- Execution attempt identity.
- Monotonic fencing token.
- Active execution lease.
- Exact attempt-to-assignment binding.
- RUNNING execution state.
- Execution version advancement.
- Execution lifecycle audit record.
- Execution lifecycle outbox event.
- CLAIMED assignment intent.

All ownership mutations participate in the same
database transaction.

Intent finalization additionally verifies the running
attempt and matching active lease.

Any unexpected failure during ownership establishment
must roll back the entire transaction.

The claim coordinator does not provide a legacy bypass
for missing assignment intents.

## Execution Grant Authorization

DistributedExecutionGrantService reconstructs a grant
only when the assignment has a corresponding CLAIMED
intent and valid durable ownership.

Grant reconstruction validates the exact assignment,
execution attempt, worker incarnation, fencing token,
execution version and active lease.

The original assignment deadline no longer governs
execution after the intent becomes CLAIMED.

Execution timeout and lease expiration govern the
remaining execution budget.

A grant is not returned after durable result receipt.

A reconstructed grant is a snapshot of valid ownership,
not a guarantee of future ownership validity.

## Exact Worker Result Binding

WorkerResultReceiptService validates that the submitted
assignment event matches the assignment event bound to
the execution attempt.

Bound attempts additionally require the corresponding
CLAIMED assignment intent.

Competing assignment receipts cannot submit results
for an attempt owned by another assignment event.

Historical exact duplicate results remain idempotent.

Legacy unbound attempts are accepted only while
distributed execution is disabled, subject to the
existing result validation requirements.

Distributed execution mode rejects unbound attempts.

Durable receipt does not apply the execution outcome
or release worker capacity.

Existing historical records without assignment intent
authorization require reconciliation before production
distributed execution is activated.

## Discovery Integration

Distributed execution discovery excludes:

- Executions with OPEN assignment intents.
- Executions with expired but unclosed OPEN intents.
- Executions with running attempts.
- Executions with unresolved ACTIVE leases.
- Executions with unresolved REVOKED leases.

Discovery remains advisory.

Transactional dispatch eligibility performs authoritative
revalidation before persisting an assignment.

## Concurrency and Rollback Verification

Independent PostgreSQL transaction tests verify:

- Concurrent duplicate dispatch prevention.
- Competing worker dispatch prevention.
- Outstanding assignment capacity enforcement.
- Successful assignments for distinct eligible workers.
- Committed visibility across independent transactions.
- Isolation of uncommitted assignment records.
- Rollback of assignment intent and outbox records.
- Recovery after transaction rollback.
- Rollback following a real database constraint violation.

Concurrency tests confirm actual PostgreSQL lock
contention through pg_blocking_pids().

Temporary constraint failure injection is restricted
to the isolated taskmesh_test database.

## Infrastructure Regression

The Redis outage integration test uses a disposable
Redis container with:

- Full 64-character Docker container identity.
- Explicit fixed loopback host port.
- RDB persistence disabled.
- AOF persistence disabled.
- Automatic container and anonymous volume cleanup.

The primary TaskMesh Redis instance is not stopped
or modified by the isolated outage test.

This configuration verifies the distinction between
unavailable Redis and missing worker presence after
a non-persistent Redis restart.

## Automated Test Coverage

Phase 10.4 baseline: 1,606 passing tests.

Phase 10.5 adds 77 automated tests:

- Assignment intent schema and eligibility suite: 39.
- Assignment event factory suite: 10.
- Additional claim and authorization tests: 20.
- Additional concurrency and rollback tests: 8.

Phase 10.5 final regression:

| Module | Tests | Suites |
| --- | ---: | ---: |
| Common | 336 | 21 |
| Backend | 1094 | 116 |
| Worker | 234 | 27 |
| Frontend | 19 | 1 |
| Total | 1683 | 165 |

Failures: 0.
Errors: 0.
Skipped tests: 0.

Frontend lint warnings: 0.
Frontend lint errors: 0.
Successful database migrations: 17.

The final test database integrity inspection recorded
zero residual rows across all 15 inspected application
tables and zero ownership integrity violations.

## Implementation Boundaries

Phase 10.5 does not activate distributed execution
through a production scheduler or worker grant endpoint.

The complete authorization chain integration tests
simulate Kafka delivery through the actual assignment
receipt service using serialized assignment events.

They do not establish live broker delivery ordering
or complete production worker process execution.

The following remain outstanding:

- Automated assignment intent expiration.
- Automated obsolete assignment recovery.
- Outbox recovery and obsolete publication handling.
- Abandoned execution ownership recovery.
- Durable worker result application.
- Transactional capacity release integration.
- Retry coordination after failed or abandoned execution.
- Concurrent runtime scheduler orchestration.
- Worker grant delivery and execution activation.

Outbox retention must remain coordinated with the
assignment intent foreign key.

The current worker capacity invariants apply to the
verified dispatch and ownership transaction paths.
Future worker lifecycle and recovery operations must
preserve the same invariants.

## Next Development Phase

Phase 10.6: Expiration and Ownership Recovery.

This phase will integrate safe assignment expiration,
obsolete assignment closure, execution lease recovery,
durable result application and capacity release.

## Distributed execution recovery

Phase 10.6 extends the distributed assignment architecture
with intent expiration, obsolete assignment recovery,
outbox suppression, expired lease recovery, durable result
application, retry scheduling and result reconciliation.

See [Distributed Execution Recovery](distributed-execution-recovery.md)
for the ownership protocol, transaction guarantees,
concurrency verification and operational boundaries.
