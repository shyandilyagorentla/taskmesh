# Distributed Assignment Planning

## Overview

Phase 10.4 integrates priority-aware execution discovery
with Redis-assisted worker candidate selection.

The implementation produces bounded advisory assignment
plans without establishing durable execution ownership.

PostgreSQL remains authoritative for execution state,
worker registration and durable worker capacity.

Redis provides live worker presence, admission status,
handler capacity and pending-result capacity.

## Architecture

    DistributedExecutionDiscoveryService
                    |
                    v
    DistributedExecutionCandidateMatchingService
                    |
                    v
    WorkerCandidateSelectionService
                    |
                    v
    DistributedAssignmentPlanningService

Assignment publication and atomic execution claiming
remain separate operations.

## Distributed Execution Discovery

DistributedExecutionDiscoveryService discovers eligible
queued executions using PostgreSQL.

Eligibility requirements:

- Execution status is QUEUED.
- Parent job status is ACTIVE.
- Availability timestamp is due.
- Queue timestamp is present and due.
- Remaining execution attempt allowance is positive.
- No RUNNING execution attempt exists.
- No ACTIVE execution lease exists.

An expired lease that remains ACTIVE blocks discovery
until ownership recovery completes.

Database statement time is authoritative.

Discovery ordering:

1. Priority weight descending.
2. Availability timestamp ascending.
3. Execution row ID ascending.

The service uses keyset pagination and accepts
batch sizes between 1 and 100.

One additional record is retrieved to determine
whether another discovery page exists.

Pagination is deterministic for unchanged records.
It does not provide a stable snapshot across
concurrent database changes.

Discovery performs no durable mutations and
acquires no ownership locks.

## Worker Candidate Matching

DistributedExecutionCandidateMatchingService connects
discovered executions to WorkerCandidateSelectionService.

Matching uses the actual execution job type.

Workers must satisfy durable registration,
capability and available capacity requirements.

Live Redis presence must indicate an eligible
worker incarnation and open work admission.

Effective available capacity is the minimum of:

- Available durable database capacity.
- Available execution handler slots.
- Available pending-result slots.

Candidates are ranked by effective available
capacity descending, with worker ID tie-breaking.

Worker search limits range from 1 to 100.

The matching result preserves existing candidate
selection diagnostics, including:

- Number of workers examined.
- Presence lookup failures.
- Potentially truncated search windows.

An incomplete search cannot establish that no
eligible workers exist.

## Bounded Assignment Planning

DistributedAssignmentPlanningService creates an
advisory assignment decision for each discovered
execution in discovery order.

Worker candidates are queried at most once per
distinct job type within each planning batch.

The planner maintains a shared provisional capacity
budget across all job types.

When a worker appears in multiple searches,
the minimum observed available capacity is used.

Worker selection prefers the largest remaining
provisional capacity, with deterministic worker ID
tie-breaking.

Each planned execution consumes one provisional slot.

Provisional capacity is not persisted and does not
reserve worker resources.

Workers observed with conflicting process incarnations
are excluded from the entire planning batch.

Healthy alternative candidates remain eligible.

## Planning Dispositions

### PLANNED

An eligible worker has been provisionally selected.

A planned decision includes the discovered execution
identity, version and selected worker incarnation.

### NO_CANDIDATE

A complete observed search found no eligible worker.

### CAPACITY_EXHAUSTED

The observed eligible worker capacity has been
allocated within the current planning batch.

### SEARCH_INCOMPLETE

A truncated search, failed presence lookup or
conflicting worker incarnation prevents a definitive
negative selection result.

### SEARCH_FAILED

A recoverable infrastructure exception interrupted
the worker candidate search for the execution job type.

## Failure Isolation

The planner isolates the following exception categories
during worker candidate matching:

- TransientDataAccessException.
- DataAccessResourceFailureException.
- RecoverableDataAccessException.

Affected job types are marked as failed for the
remainder of the current planning batch.

Healthy job types continue independently.

Subsequent planning batches can retry failed searches.

Unexpected programming errors, nonrecoverable database
errors and execution discovery failures propagate.

Diagnostic logging includes job type and exception
class without logging exception payloads or credentials.

The planner should execute without an enclosing write
transaction to avoid sharing transaction failure state
between independent candidate searches.

## Transaction and Ownership Boundaries

Planning does not:

- Reserve durable worker capacity.
- Create execution attempts.
- Allocate fencing tokens.
- Establish execution leases.
- Transition executions to RUNNING.
- Insert assignment receipts.
- Publish Kafka events.
- Create transactional outbox events.

Capacity budgets apply only to one planning batch.

Separate batches and concurrent planners can observe
overlapping worker capacity.

Candidate state and execution state can change after
planning.

Transactional assignment dispatch must independently
revalidate relevant durable state.

The atomic distributed claim coordinator remains
responsible for final execution ownership.

## Automated Verification

Phase 10.4 introduces 38 automated tests.

| Test class | Tests |
|---|---:|
| DistributedExecutionDiscoveryServiceTest | 10 |
| DistributedExecutionCandidateMatchingServiceTest | 18 |
| DistributedAssignmentPlanningFailureIsolationTest | 10 |
| Total | 38 |

The first two classes provide PostgreSQL and Redis
integration coverage.

The failure isolation class uses deterministic
Mockito-based unit tests.

Coverage includes:

- Priority-aware execution discovery.
- Deterministic ordering and keyset pagination.
- Execution eligibility and ownership exclusions.
- Worker capability matching.
- Effective worker capacity ranking.
- Retired worker incarnation rejection.
- Shared provisional capacity across job types.
- Read-only planning.
- Fresh worker presence between planning batches.
- Recoverable candidate search failure isolation.
- Conflicting worker incarnation exclusion.
- Conservative capacity observations.
- Propagation of unexpected exceptions.

The combined Phase 10 regression contains
162 passing tests across 15 test classes.

## Full Application Regression

| Module | Tests |
|---|---:|
| Common | 336 |
| Backend | 1017 |
| Worker | 234 |
| Frontend | 19 |
| Total | 1606 |

Java verification includes 1536 standard tests
and 51 explicitly executed integration tests.

All tests passed without failures, errors or skips.

Frontend linting and production compilation passed.

All 16 existing Flyway migrations were verified.

PostgreSQL fixture cleanup, Redis fixture cleanup,
isolated Redis outage verification and infrastructure
health checks passed.

No database migration was introduced in Phase 10.4.

## Remaining Work

- Transactional assignment intent persistence.
- Durable assignment dispatch deduplication.
- Assignment event publication through the outbox.
- Authenticated worker grant delivery.
- Worker-side execution deduplication.
- Exact assignment binding enforcement during result receipt.
- Durable execution result application.
- Ownership recovery and retry coordination.
- Scheduler integration and execution-mode exclusion.
- End-to-end distributed execution verification.

Distributed production execution is not activated
by Phase 10.4.

## Phase 10.5 Integration Update

The planning architecture documented above represents
the Phase 10.4 implementation baseline.

Phase 10.5 integrates advisory assignment planning with
transactional assignment dispatch and durable ownership
authorization.

Execution discovery now additionally excludes executions
with outstanding OPEN assignment intents and unresolved
REVOKED leases.

An expired OPEN assignment intent continues blocking
rediscovery until explicitly closed.

Assignment dispatch atomically persists a canonical
assignment outbox event and its corresponding durable
assignment intent.

Execution claiming requires an exact OPEN and unexpired
intent, which is finalized as CLAIMED in the same
transaction as execution ownership.

Execution grants and worker result receipts require
the corresponding durable assignment authorization.

Planning itself remains advisory and does not establish
execution ownership or directly reserve worker capacity.

For the updated transaction contract, see
[Transactional Assignment Dispatch](transactional-assignment-dispatch.md).

Production distributed execution activation and automated
recovery remain subsequent development stages.

## Distributed execution recovery

Phase 10.6 extends the distributed assignment architecture
with intent expiration, obsolete assignment recovery,
outbox suppression, expired lease recovery, durable result
application, retry scheduling and result reconciliation.

See [Distributed Execution Recovery](distributed-execution-recovery.md)
for the ownership protocol, transaction guarantees,
concurrency verification and operational boundaries.
