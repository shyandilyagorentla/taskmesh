# Phase 13 — Durable Workflow and Dependency Orchestration

## 1. Overview

Phase 13 extends TaskMesh from independent distributed
job execution to durable dependency-aware workflow
orchestration.

The implementation supports directed acyclic graphs
(DAGs), persistent workflow snapshots, dependency-based
execution release, failure propagation, cancellation
and backend restart recovery.

Workflow orchestration reuses the existing distributed
execution, retry, lease, fencing, Kafka outbox and
worker result processing infrastructure.

## 2. Dependency management

- ON_SUCCESS and ON_COMPLETION dependencies.
- Self-referencing dependency rejection.
- Duplicate dependency rejection.
- Cycle detection.
- Deterministic topological ordering.
- Role-based authorization and job ownership.
- Concurrent graph mutation protection.
- Optimistic version validation.
- Transactional dependency auditing.

Disabled dependencies are excluded from active graph
construction.

## 3. Durable workflow creation

- Create workflows targeting existing active jobs.
- Discover transitive prerequisites.
- Construct deterministic DAG snapshots.
- Preserve job execution configuration independently
  of later changes to job definitions.
- Persist workflow nodes and dependency edges.
- Support requester-scoped idempotent request IDs.
- Reject conflicting request ID reuse.
- Revalidate authorization during request replay.
- Limit workflows to 100 nodes and 1000 edges.

Workflow creation, graph persistence and audit
recording occur transactionally.

## 4. Dependency satisfaction

ON_SUCCESS requires a successful prerequisite.

ON_COMPLETION accepts a successful or failed
prerequisite, or a cancelled prerequisite that
was bound to an execution.

Skipped prerequisites and cancelled prerequisites
without an execution cannot satisfy dependencies.

Dependent nodes remain WAITING until all required
prerequisites satisfy their dependency conditions.

## 5. Automatic orchestration

Each workflow processing cycle can:

1. Reconcile completed execution outcomes.
2. Advance durable cancellation requests.
3. Reconcile resulting execution outcomes.
4. Propagate dependency failures.
5. Release eligible workflow nodes.
6. Finalize completed workflows.

Workflow processing is transactional per run.

Durable workflow row locks serialize concurrent
orchestration and prevent duplicate node release.

The scheduler uses bounded discovery pages and
release limits.

An individual workflow processing failure does not
prevent other workflows from progressing.

## 6. Distributed execution integration

Each released workflow node creates one
dependency-triggered execution.

Existing distributed infrastructure handles:

- Queue admission.
- Priority-aware scheduling.
- Worker selection.
- Kafka assignment publication.
- Durable assignment authorization.
- Execution claims.
- Ownership leases.
- Fencing tokens.
- Worker result receipt.
- Transactional result application.
- Automatic execution retries.
- Dead-letter handling.
- Lifecycle events and auditing.

Workflow orchestration does not bypass distributed
execution ownership or fencing safeguards.

## 7. Failure propagation

Permanent failures transition to DEAD_LETTER without
consuming unnecessary retry attempts.

Transient failures may be retried according to the
snapshotted execution retry policy.

Nodes remain RELEASED during intermediate retry states.

ON_SUCCESS dependents become SKIPPED when their
prerequisites cannot satisfy the dependency.

ON_COMPLETION dependents may continue after executed
prerequisites reach supported terminal outcomes.

Failure propagation is transitive.

## 8. Workflow cancellation

Cancellation is initiated through an authorized
version-aware REST command.

The cancellation request is persisted before
asynchronous processing begins.

Unreleased nodes can be cancelled without creating
execution records.

Running executions preserve worker ownership while
cancellation is pending.

Valid worker results arriving after cancellation
requests are accepted using the original ownership
generation.

Cancellation takes precedence over reported results.

Worker authentication, assignment identity, fencing
tokens and lease validation remain enforced.

Cancellation is cooperative and does not guarantee
immediate interruption of an executing handler.

## 9. Workflow finalization

A workflow becomes terminal only when every node
is terminal.

Normal workflow finalization is target-based:

- Successful target: SUCCEEDED workflow.
- Non-successful terminal target: FAILED workflow.

A workflow with a durable cancellation request
becomes CANCELLED after all nodes become terminal.

Tolerated upstream failures do not automatically
make the entire workflow unsuccessful.

## 10. Persistence model

Migration:

    V23__create_workflow_runs.sql

| Table | Responsibility |
| --- | --- |
| workflow_runs | Workflow identity and lifecycle |
| workflow_run_nodes | Job snapshots and node outcomes |
| workflow_run_edges | Dependency graph snapshots |

Persistence guarantees:

- Unique public workflow UUID.
- Requester-scoped request idempotency.
- Unique job and topological position per workflow.
- At most one execution binding per node.
- Execution bindings reference the expected job.
- Dependency edges reference nodes in the same run.
- Prerequisites precede dependents topologically.
- Terminal states require completion timestamps.
- Non-negative workflow and node versions.

## 11. Workflow state machines

Workflow run transitions:

    RUNNING
        -> SUCCEEDED
        -> FAILED
        -> CANCEL_REQUESTED
            -> CANCELLED

Workflow node transitions:

    WAITING
        -> RELEASED
            -> SUCCEEDED
            -> FAILED
            -> CANCELLED
        -> SKIPPED
        -> CANCELLED

Execution retries do not create replacement workflow
nodes or new execution identities.

## 12. REST API

Dependency management:

| Method | Endpoint |
| --- | --- |
| POST | /api/dependencies |
| GET | /api/dependencies/{id} |
| PUT | /api/dependencies/{id} |
| GET | /api/dependencies/jobs/{jobId}/dependencies |

Workflow management:

| Method | Endpoint |
| --- | --- |
| POST | /api/workflows |
| GET | /api/workflows |
| GET | /api/workflows/{workflowId} |
| GET | /api/workflows/{workflowId}/graph |
| POST | /api/workflows/{workflowId}/cancel |

Example workflow creation request:

    {
      "targetJobId": 100,
      "requestId": "8bfb390a-b7f7-471e-a187-28fa14400d31"
    }

Example cancellation request:

    {
      "expectedVersion": 0
    }

Authorized request replay returns the existing
workflow when the request ID and target match.

Cancellation returns an accepted response while
processing is pending.

Workflow graph responses expose public execution UUIDs.

## 13. Authorization

Supported roles:

- ADMIN
- OPERATOR
- VIEWER

Operators can create and cancel authorized workflows.

Non-administrative visibility requires requester
identity and current ownership of snapshotted jobs.

Viewer access is limited to authorized read operations.

Disabled users and unauthorized requests are rejected.

## 14. Scheduler configuration

| Environment variable | Default |
| --- | --- |
| TASKMESH_WORKFLOW_SCHEDULER_ENABLED | false |
| TASKMESH_WORKFLOW_PAGE_SIZE | 20 |
| TASKMESH_WORKFLOW_MAX_PAGES_PER_TICK | 2 |
| TASKMESH_WORKFLOW_RELEASE_LIMIT | 20 |
| TASKMESH_WORKFLOW_FIXED_DELAY_MS | 1000 |
| TASKMESH_WORKFLOW_INITIAL_DELAY_MS | 3000 |

The scheduler is explicitly enabled for isolated
live workflow verification.

## 15. Transactional integrity

Workflow creation, node release, outcome reconciliation,
failure propagation, cancellation and finalization
use transactional persistence.

Workflow row locks prevent concurrent duplicate release.

Job and execution locking preserve compatibility
with existing execution ownership rules.

Audit records and applicable execution lifecycle
outbox events are committed with their associated
state changes.

## 16. Live distributed verification

The isolated Phase 13 environment used PostgreSQL,
Redis, Kafka, one backend and two distributed workers
with two execution slots each.

| Scenario | Verified outcome |
| --- | --- |
| Parallel diamond DAG | SUCCEEDED |
| Permanent failure propagation | FAILED |
| Tolerated prerequisite failure | SUCCEEDED |
| Transient retry exhaustion | FAILED |
| Cancellation through lease recovery | CANCELLED |
| Corrected running cancellation | CANCELLED |
| Cancellation before scheduled retry | CANCELLED |
| Durable workflow backend restart | SUCCEEDED |

Final live inventory:

| Entity | Count |
| --- | ---: |
| Workflow runs | 8 |
| Workflow nodes | 20 |
| Workflow edges | 14 |
| Distributed executions | 14 |
| Execution attempts | 17 |
| Applied worker results | 16 |
| Retained execution leases | 14 |
| Normally released leases | 13 |
| Expired recovered leases | 1 |
| Dead-letter executions | 4 |
| Suppressed assignment events | 1 |
| Active leases | 0 |
| Open assignment intents | 0 |

Retained lease counts differ from attempt counts
because the lease table represents current execution
ownership rather than historical ownership per attempt.

## 17. Distributed cancellation defect and correction

Initial live cancellation exposed a mismatch between
workflow cancellation and worker result authorization.

The receipt service originally required a RUNNING
execution with its exact granted version.

Cancellation changed the execution state to
CANCEL_REQUESTED and incremented its version.

This could reject a legitimate result from the
original worker ownership generation.

The correction permits the original granted version
following the single cancellation transition.

Assignment generation validation was updated
consistently.

Three additional regression tests verify:

- Successful result receipt after cancellation.
- Rejection following unrelated version changes.
- Rejection of reports claiming the cancellation
  version as their original ownership version.

Measured execution cancellation latency:

| Scenario | Latency |
| --- | ---: |
| Original lease recovery | 89.759645 seconds |
| Corrected normal result application | 10.267675 seconds |

These are individual local simulation measurements,
not production performance guarantees.

The original abandoned attempt and expired lease
remain preserved as recovery evidence.

## 18. Backend restart recovery

A transiently failing prerequisite entered
RETRY_SCHEDULED while its ON_COMPLETION dependent
remained WAITING.

The backend was stopped before the persisted retry
deadline and restarted after the deadline.

PostgreSQL, Redis, Kafka and both workers remained
available.

Verification established:

- Durable workflow and execution identity preservation.
- Recovery of the persisted retry schedule.
- Reuse of the original root execution UUID.
- Increasing fencing tokens across attempts.
- Correct dependent release after terminal prerequisite.
- Successful downstream execution.
- Automatic workflow finalization.
- Preservation of previous workflow records.
- No duplicate execution bindings.

Observed recovered retry lateness:

    124.347893 seconds

This measurement includes the induced backend outage
and subsequent recovery processing.

One legitimately suppressed assignment publication
was preserved.

SUPPRESSED is not equivalent to PUBLISHED.
It indicates an assignment that is no longer eligible
for publication.

## 19. Automated regression verification

| Module | Passed tests |
| --- | ---: |
| Common | 348 |
| Backend | 1796 |
| Worker | 266 |
| Frontend | 19 |
| Total | 2429 |

Phase 12 baseline: 2225 tests.

New Phase 13 tests: 204.

Final verification:

- Failures: 0
- Errors: 0
- Skipped tests: 0
- Frontend lint warnings: 0
- Frontend lint errors: 0
- Frontend production build: successful
- Backend packaging: successful
- Worker packaging: successful

## 20. Database isolation and backup

The automated test database contained zero residual
workflow or execution fixtures.

The isolated live database retained all eight
verified workflow scenarios.

Both databases contained 23 successful migrations.

Final checks reported zero invalid indexes and
zero unvalidated constraints.

The live database was backed up using PostgreSQL
custom format.

The database backup SHA-256 checksum was verified.

## 21. Private verification evidence

Local evidence is retained under:

    .git/phase13/
    .git/phase13-live/
    .git/phase13-live/final-evidence/

Evidence includes:

- Automated regression logs.
- Workflow graph snapshots.
- Distributed execution observations.
- Cancellation recovery records.
- Restart recovery evidence.
- Database integrity inventories.
- Test inventory.
- Database backup and checksums.

Credentials, environment files, private runtime logs
and database dumps are not tracked in Git.

## 22. Verification boundaries

Phase 13 verifies controlled local distributed
workflow execution.

The backend restart scenario assumes PostgreSQL,
Redis, Kafka and worker processes remain available.

The tests do not establish production throughput,
multi-region availability, simultaneous infrastructure
failure recovery or hard real-time scheduling.

Job definitions were seeded into the isolated database.

Dependencies and workflow commands were submitted
through authenticated REST APIs.

Execution outcomes were generated by the distributed
runtime rather than manually updated database states.

## 23. Phase completion

Completed implementation areas:

1. Dependency graph management.
2. Durable workflow instances.
3. Dependency satisfaction and automatic release.
4. Failure propagation and cancellation.
5. Live distributed verification and restart recovery.

All 204 new Phase 13 tests and 2429 cumulative
project tests passed.

The Phase 13 checkpoint remains local until the
entire TaskMesh project is ready for publication.
