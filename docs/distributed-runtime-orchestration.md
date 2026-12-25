# Distributed Runtime Orchestration

## Milestone

Phase 10.7 - Automatic distributed execution runtime.
Validated on 25 December 2026.

## Architecture

TaskMesh integrates a Spring Boot control plane,
PostgreSQL durable ownership, Kafka assignment delivery,
Redis worker presence and independent Java worker processes.

### Execution pipeline

1. Queued execution discovery.
2. Capacity-aware assignment planning.
3. Transactional assignment intent and outbox creation.
4. Kafka assignment delivery.
5. Durable worker assignment receipt.
6. Authenticated execution claim.
7. Transactional ownership and fencing.
8. Execution grant delivery.
9. Capacity-aware worker execution.
10. Bounded pending result buffering.
11. Durable result reporting.
12. Automatic result application.
13. Lease release and capacity restoration.

## Backend runtime

The distributed scheduler coordinates five stages:

- Assignment recovery.
- Result application.
- Execution lease recovery.
- Retry reconciliation.
- Automatic assignment dispatch.

The runtime uses bounded batches, keyset pagination,
transactional revalidation and independent failure isolation.

PostgreSQL remains the authoritative source of execution ownership.

## Worker claim handoff

POST /api/internal/workers/assignments/claim-next

The endpoint authenticates the worker identity and validates
its current incarnation.

A successful claim establishes an execution attempt,
execution version, fencing token, lease and capacity reservation.

The execution grant is reconstructed after transaction commit.

HTTP 200 returns a grant.
HTTP 204 indicates that no grant is available.

Ambiguous transport failures are handled through lease recovery
rather than intentional redelivery of committed grants.

## Worker execution runtime

Workers use bounded polling lanes derived from their configured
execution capacity.

Claim admission is serialized. Handler execution occurs outside
the admission lock.

Execution and pending result capacity constrain new claims.

Result reporting retries reuse the same report identity.

Shutdown stops new claims and coordinates execution draining.

## Backend configuration

- taskmesh.execution.enabled=false
- taskmesh.execution.distributed.enabled=true
- taskmesh.execution.distributed.runtime.enabled=true
- taskmesh.execution.distributed.runtime.scheduling.enabled=true
- taskmesh.outbox.publisher.enabled=true
- taskmesh.worker.presence.enabled=true

## Worker configuration

- taskmesh.worker.registration.enabled=true
- taskmesh.worker.assignments.enabled=true
- taskmesh.worker.results.enabled=true
- taskmesh.worker.presence.enabled=true
- taskmesh.worker.claims.enabled=true
- taskmesh.worker.claims.poll-interval-ms=500

Automatic worker claims are disabled by default.

Credentials must be supplied through external configuration.

## Retry and recovery semantics

Transient failures may be retried after the configured delay.

Each new attempt establishes a new fencing generation.

Permanent failures and exhausted retry allowances terminate
in DEAD_LETTER.

Expired execution leases permit abandoned ownership recovery,
capacity restoration and automatic reassignment.

## Worker reincarnation

Retirement and replacement require authenticated lifecycle requests
and no unresolved execution ownership.

Historical attempts, released leases and applied results are preserved.

Retirement is blocked by active capacity reservations, running
attempts, active or revoked leases, pending results and open intents.

Replacement preserves the stable registry identity and establishes
a new worker incarnation.

## Live validation

| Scenario | Verified result |
| --- | --- |
| Automatic execution | Passed |
| Eight parallel executions | Passed |
| Four concurrent execution slots | Passed |
| Capacity exhaustion and backpressure | Passed |
| Transient retry exhaustion | Passed |
| Permanent failure handling | Passed |
| Zero retry allowance | Passed |
| Worker process crash | Passed |
| Expired lease recovery | Passed |
| Automatic reassignment | Passed |
| Worker reincarnation | Passed |
| Historical ownership preservation | Passed |
| Idle backend restart | Passed |
| Kafka outage recovery | Passed |
| Replacement worker execution | Passed |
| Kafka consumer lag | Zero |

## Final live database inventory

| Component | Count |
| --- | ---: |
| Executions | 17 |
| Successful executions | 14 |
| Intentional dead-letter executions | 3 |
| Execution attempts | 20 |
| Abandoned attempts | 1 |
| Released leases | 17 |
| Applied durable results | 19 |
| Claimed assignment intents | 20 |
| Reserved execution slots | 0 |
| Unresolved leases | 0 |
| Pending results | 0 |
| Open assignment intents | 0 |

## Automated regression

| Module | Tests | Suites |
| --- | ---: | ---: |
| Common | 337 | 21 |
| Backend | 1349 | 128 |
| Worker | 266 | 31 |
| Frontend | 19 | 1 |
| Total | 1971 | 181 |

Java tests: 1952.

All automated tests passed with zero failures, errors or skipped tests.

Frontend lint and production build passed.

Database migrations: 18.

The backend total includes 51 explicitly selected integration tests.

## Verification commands

Standard Java regression:

    ./mvnw clean verify

Separate worker JVM integration tests require regeneration of
the worker test classpath following a clean build.

Redis outage testing requires a separate temporary Redis container.

Frontend verification:

    cd frontend
    npm run test -- --run
    npm run lint
    npm run build

## Known limitations

- Automatic stale-worker retirement is not implemented.
- Presence reconciliation is observational.
- Lost claim responses may retain ownership until lease expiry.
- Pending worker results are not journaled durably on local disk.
- Active backend crash recovery remains unverified.
- Prolonged infrastructure outage recovery remains unverified.
- Exactly-once external handler side effects are not guaranteed.
- Local concurrency measurements are not production benchmarks.

## Security and evidence preservation

Live credentials, database backups and raw local evidence remain
outside the tracked source tree.

Historical execution ownership is preserved during worker replacement.

## Related documentation

- [Distributed execution recovery](distributed-execution-recovery.md)
- [Transactional assignment dispatch](transactional-assignment-dispatch.md)
- [Distributed assignment planning](distributed-assignment-planning.md)
