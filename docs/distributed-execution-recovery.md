# Distributed Execution Recovery

## 1. Overview

Phase 10.6 introduces transactional recovery and lifecycle
coordination for distributed job executions.

The implementation extends the transactional assignment
architecture established in Phase 10.5.

Recovery operations preserve durable ownership, fencing,
worker capacity, result idempotency and lifecycle consistency
across independent PostgreSQL transactions.

All new recovery coordinators remain separated from automatic
runtime scheduling.

## 2. Architecture

The recovery subsystem consists of the following services:

| Service | Responsibility |
| --- | --- |
| DistributedAssignmentIntentExpirationService | Discover and expire timed-out assignment intents |
| DistributedAssignmentIntentObsolescenceService | Detect and close obsolete assignment intents |
| DistributedAssignmentOutboxRecoveryService | Suppress undeliverable assignment events |
| DistributedExecutionLeaseRecoveryDiscoveryService | Discover expired execution ownership |
| DistributedExecutionLeaseRecoveryService | Atomically recover abandoned execution attempts |
| DistributedWorkerResultDiscoveryService | Discover pending durable worker results |
| DistributedWorkerResultAuthorizationService | Lock and authorize exact result ownership |
| DistributedWorkerResultApplicationService | Apply worker execution outcomes |
| DistributedExecutionRetryService | Schedule retries and requeue due executions |
| DistributedWorkerResultReconciliationService | Diagnose unresolved results and reject proven superseded ownership |

Existing capacity reservation, capacity release, dispatch,
assignment authorization and fencing services remain integral
to the ownership protocol.

## 3. Assignment recovery

An assignment intent represents a durable authorization to
attempt execution ownership.

The assignment intent lifecycle is:

- OPEN
- CLAIMED
- EXPIRED
- OBSOLETE

OPEN intents can expire when their authorization deadline
passes.

An intent becomes obsolete when its worker or execution
eligibility no longer matches the original authorization.

Obsolescence includes:

- Worker incarnation changes.
- Worker eligibility changes.
- Worker capability changes.
- Inactive jobs.
- Executions no longer queued.
- Execution version changes.
- Execution type changes.
- Exhausted execution attempts.

Recovery does not convert a historical CLAIMED intent back
into OPEN.

## 4. Assignment outbox suppression

Migration V18 introduces the SUPPRESSED outbox disposition.

Suppression applies to assignment events whose durable
assignment intents have expired or become obsolete.

The recovery mechanism supports:

- Pending assignment events.
- Failed assignment events.
- Processing events whose publishing claim has expired.

Published events remain historical delivery records.

Active publishing ownership must not be overwritten.

Suppressed assignment events include closure metadata and
are excluded from future outbox claims.

Suppression reasons include:

- ASSIGNMENT_EXPIRED
- ASSIGNMENT_OBSOLETE

## 5. Durable ownership model

Execution ownership is established through the combined
identity of:

- Execution identifier.
- Execution version.
- Assignment event identifier.
- Worker registry identifier.
- Worker incarnation identifier.
- Attempt identifier.
- Attempt number.
- Fencing token.
- Lease identifier and version.

Ownership must be revalidated against current committed
database state before any lifecycle mutation.

Discovery results are advisory and do not independently
authorize a state transition.

## 6. Expired lease recovery

Lease recovery discovers expired ACTIVE leases associated
with current running execution attempts.

Recovery revalidates the exact ownership tuple while
holding the relevant database locks.

A durable result receipt prevents ordinary expired lease
recovery from abandoning the corresponding attempt.

Successful recovery performs the following changes within
one transaction:

1. Finalize the attempt as ABANDONED.
2. Record LEASE_EXPIRED failure information.
3. Finalize the lease as EXPIRED.
4. Release the corresponding worker capacity.
5. Transition the execution to its authorized lifecycle state.
6. Persist the recovery audit record.
7. Persist the lifecycle outbox event.

A recovered execution may become TIMED_OUT, CANCELLED or
DEAD_LETTER depending on its lifecycle state and remaining
retry budget.

## 7. Durable worker result processing

Worker result reception and result application are separate
transactional operations.

A worker report is first validated and stored durably in
the worker result inbox.

A duplicate report with the same durable identity and
content can be recognized without reapplying its effects.

The result application coordinator discovers pending
receipts and revalidates:

- Worker incarnation.
- Execution ownership.
- Assignment intent authorization.
- Attempt identity and fencing.
- Active lease identity.
- Assignment binding.
- Receipt identity and version.
- Completion timestamps.
- Cancellation state.

A valid result is applied atomically to the attempt,
execution, lease, worker capacity and receipt.

Audit and lifecycle outbox records are committed within
the same transaction.

Invalid or inconsistent current-generation receipts remain
protected from automatic destructive reconciliation.

## 8. Execution outcomes

The result application coordinator supports successful,
failed, timed-out and cancelled worker outcomes.

Successful outcomes preserve the durable result payload.

Retryable failures and timeouts may enter retry scheduling.

Permanent failures and exhausted retry budgets may enter
DEAD_LETTER.

A valid cancellation request can override the worker's
reported outcome according to the execution lifecycle rules.

The original durable worker report remains immutable apart
from its processing disposition and associated metadata.

## 9. Capacity release

Capacity is released using exact attempt ownership.

Worker capacity release must correspond to an authorized
terminal attempt and its active lease.

A completed attempt releases its lease with the
ATTEMPT_COMPLETED reason.

An abandoned attempt expires its lease with the
LEASE_EXPIRED reason.

The release operation prevents stale ownership from
decrementing replacement-generation capacity.

Multiple active executions on one worker retain independent
ownership and release their individual capacity slots.

## 10. Retry scheduling

Retry scheduling is separated from result application and
expired lease recovery.

A retryable failed or timed-out execution is eligible only
when its previous ownership is finalized and its remaining
retry budget permits another attempt.

The retry lifecycle is:

FAILED or TIMED_OUT
    -> RETRY_SCHEDULED
    -> QUEUED

When retry scheduling cannot authorize another attempt,
the execution can transition to DEAD_LETTER.

Retry scheduling does not reserve worker capacity.

Requeueing does not create an execution attempt.

A new attempt requires a new authorized assignment and a
successful distributed execution claim.

## 11. Ownership generations

Every new attempt receives a greater fencing token than
the preceding attempt of the same execution.

Historical attempts remain durable.

A reusable execution lease record receives a new lease
identity when a later ownership generation is established.

Previous assignment events cannot authorize the replacement
generation.

Previously applied reports remain idempotent.

Late reports that no longer possess valid ownership cannot
modify a newer execution attempt.

## 12. Result reconciliation

Result reconciliation is deliberately conservative.

The diagnostic service distinguishes current ownership,
superseded ownership, retired worker incarnations, invalid
completion times, inconsistent ownership and stale receipts.

Automatic rejection is restricted to receipts with proven
superseded ownership.

The rejection operation:

- Revalidates the historical ownership identity.
- Confirms a newer ownership generation exists.
- Marks the historical receipt REJECTED.
- Records SUPERSEDED_OWNERSHIP metadata.
- Persists a reconciliation audit record.

It does not modify the replacement attempt, release its
capacity or create a new execution lifecycle event.

Current-generation anomalies remain unresolved until an
appropriate reconciliation policy can safely handle them.

## 13. Transactional coordination

Lifecycle operations use explicit PostgreSQL transactions
with READ_COMMITTED isolation.

Ownership-sensitive operations acquire locks in consistent
orders appropriate to the operation.

Worker ownership operations generally acquire the worker
lock before related job and execution locks.

Retry scheduling locks the job and execution without
reserving or releasing worker capacity.

Relevant ownership records and their versions are checked
again after lock acquisition.

The system must not treat a discovery snapshot as proof
that a later mutation remains authorized.

## 14. Concurrency guarantees

Independent-transaction integration tests confirm actual
PostgreSQL contention through pg_blocking_pids().

The tested scenarios include:

- Concurrent claims and assignment dispatch.
- Worker capacity contention.
- Duplicate result application.
- Competing expired lease recovery.
- Competing retry scheduling.
- Competing retry requeueing.
- Durable receipt versus expired lease recovery.
- Result application versus stale recovery.
- Concurrent completion of executions sharing a worker.
- Transaction rollback without a competing coordinator.
- Late-stage outbox constraint failure.

When a competing transaction commits, waiting operations
must revalidate the resulting committed state.

When a transaction rolls back, another authorized operation
may proceed if its ownership and lifecycle conditions remain
valid.

## 15. Atomic rollback

Execution lifecycle updates are transactional.

A failure must not leave partial changes across:

- Execution status.
- Execution attempt status.
- Lease status.
- Worker capacity.
- Result receipt disposition.
- Audit records.
- Lifecycle outbox events.

The regression includes controlled PostgreSQL constraint
failure during lifecycle outbox insertion.

The test verifies restoration of the original committed
ownership state and subsequent successful application.

The temporary constraint is removed through transaction
rollback.

## 16. Database migration

Migration:

V18__support_assignment_outbox_suppression.sql

The migration extends the durable outbox status model with
assignment event suppression and associated metadata.

The milestone preserves all 18 successful Flyway migrations.

## 17. Verification

Phase 10.6 milestone test inventory:

| Module | Suites | Tests |
| --- | ---: | ---: |
| Common | 21 | 337 |
| Backend | 116 | 1218 |
| Worker | 27 | 234 |
| Frontend | 1 | 19 |
| Total | 165 | 1808 |

The backend total includes explicit worker integration
tests and the isolated Redis outage integration test.

The Phase 10 regression includes 363 tests across 17 suites.

DistributedExecutionClaimServiceTest contains 149 tests.

DistributedExecutionClaimConcurrencyTest contains 30 tests.

The milestone adds 125 tests relative to Phase 10.5.

## 18. Fixture isolation

Committed concurrency fixtures require explicit cleanup.

Lifecycle events are cleaned using fixture execution IDs.

Assignment outbox events referenced by assignment intents
must be preserved until the referencing intents are removed.

The final regression requires:

- No remaining execution fixtures.
- No remaining worker fixtures.
- No remaining assignment or result fixtures.
- No remaining lifecycle outbox fixtures.
- No remaining audit fixtures.
- No remaining temporary test constraints.
- No blocked or idle transactional database connections.
- No remaining keys in the checked Redis fixture namespaces.

The main PostgreSQL, Kafka and Redis containers must remain
healthy.

## 19. Operational boundaries

This milestone implements recovery coordination services
and verifies their transactional behavior.

It does not yet activate a complete automatic distributed
execution lifecycle.

Remaining work includes:

- Runtime coordinator scheduling.
- Bounded operational processing loops.
- Coordinator observability.
- Operational handling of unresolved ownership anomalies.
- Real-time end-to-end distributed recovery validation.

Controlled timestamp tests verify concurrency behavior
without requiring long real-time lease expiration delays.

Cloud deployment remains outside the current scope.

## 20. Related documentation

- [Transactional assignment dispatch](transactional-assignment-dispatch.md)
- [Distributed assignment planning](distributed-assignment-planning.md)

## Automatic distributed runtime integration

See [Distributed Runtime Orchestration](distributed-runtime-orchestration.md) for the Phase 10.7 architecture, configuration, recovery mechanisms and verification results.
