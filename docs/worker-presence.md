# Worker Presence and Availability

## 1. Overview

TaskMesh separates durable worker registration from ephemeral
worker presence.

PostgreSQL stores authoritative worker identity, lifecycle state,
registered execution capacity, active execution counters and
durable heartbeat timestamps.

Redis stores short-lived worker presence snapshots and replay
protection watermarks.

A durable ONLINE registration alone does not establish that a
worker is currently available for scheduling.

## 2. Architecture

The worker presence subsystem consists of:

- Automatic worker heartbeat publication
- Authenticated internal heartbeat HTTP endpoint
- Redis presence snapshots
- Monotonic heartbeat sequence validation
- Durable heartbeat persistence
- Worker availability evaluation
- Bounded candidate selection
- Periodic presence reconciliation

## 3. Worker Heartbeat Lifecycle

A worker must complete registration and initialize its execution
runtime before automatic heartbeat publication begins.

Heartbeat publication requires:

- Worker registration enabled
- Worker result reporting enabled
- Worker presence enabled
- Valid worker authentication credentials
- An initialized execution runtime

The heartbeat runtime publishes immediately after startup and
continues publishing at the configured interval.

The default heartbeat interval is 10 seconds.

Every heartbeat contains:

- Worker identity
- Worker instance identity
- Monotonically increasing sequence
- Maximum execution concurrency
- Occupied execution capacity
- Pending result buffer capacity
- Occupied pending result capacity
- Execution admission state

Heartbeat publication uses a single scheduled execution thread
to prevent overlapping publication attempts.

## 4. Redis Presence Model

Presence keys are scoped by environment namespace, worker
identity and worker instance identity.

Key structure:

    taskmesh:<namespace>:presence:v1:{<namespace>:<workerId>}:<instanceId>:snapshot

    taskmesh:<namespace>:presence:v1:{<namespace>:<workerId>}:<instanceId>:watermark

The presence snapshot represents current ephemeral worker
availability.

The watermark preserves the most recently accepted heartbeat
sequence and associated payload for replay protection.

### Expiration policy

The snapshot TTL is calculated as:

    max(5, min(900, heartbeatIntervalSeconds * 3))

The watermark TTL is 24 hours.

For the default 10-second heartbeat interval:

- Presence snapshot TTL: 30 seconds
- Watermark TTL: 24 hours

Accepted heartbeats renew the snapshot and watermark expiration.

Duplicate, stale and conflicting heartbeat publications do not
extend the accepted presence lifetime.

Redis Lua operations provide atomic sequence comparison and
presence updates.

## 5. Durable Heartbeat Persistence

Accepted heartbeats update the worker's durable
last_heartbeat_at timestamp and optimistic locking version.

The backend validates:

- Authenticated worker identity
- Registered worker instance identity
- Registered execution capacity
- Supported durable lifecycle state
- Valid execution admission state

Worker registration rows are locked during heartbeat validation
and persistence.

Heartbeats from previous worker instances are rejected.

A DRAINING worker cannot advertise open execution admission.

Duplicate and stale heartbeats do not advance the durable
heartbeat timestamp.

## 6. Worker Availability

Worker availability is evaluated using both PostgreSQL and Redis.

A worker must:

1. Have an eligible durable lifecycle status.
2. Support the requested job type.
3. Have valid registered execution capacity.
4. Have a valid, unexpired presence snapshot.
5. Match the registered worker instance identity.
6. Advertise open execution admission.
7. Have available execution slots.
8. Have available pending result buffer capacity.

Effective available capacity is the minimum of:

- Durable PostgreSQL execution capacity
- Live execution runtime capacity
- Live pending result buffer capacity

Missing, invalid or inaccessible Redis presence causes
availability evaluation to fail closed.

No optimistic availability fallback is used during Redis
infrastructure failures.

## 7. Candidate Selection

Candidate selection examines a bounded database result window.

Eligible candidates are ranked by:

1. Effective available capacity, descending.
2. Worker identity, ascending.

The selection service reports:

- Available worker candidates
- Number of examined workers
- Rejected candidates
- Presence lookup failures
- Possible result window truncation

Candidate selection is advisory.

It does not reserve execution capacity, acquire a durable job
claim or guarantee globally optimal worker selection.

## 8. Presence Reconciliation

Reconciliation compares durable worker registration with
ephemeral Redis presence.

Supported diagnostic outcomes include:

- CONSISTENT
- NOT_MONITORED
- MISSING_WITHIN_GRACE
- MISSING_BEYOND_GRACE
- LOOKUP_FAILED
- INVALID_PRESENCE
- INSTANCE_MISMATCH
- CAPACITY_MISMATCH
- ADMISSION_CONFLICT
- INVALID_DURABLE_STATE

Reconciliation uses PostgreSQL row locking and the database
clock to obtain a consistent durable observation.

The batch reconciliation service uses bounded keyset
pagination and isolates individual worker reconciliation
failures.

The reconciliation scheduler is disabled by default.

Reconciliation is diagnostic and does not automatically retire
workers, release execution ownership or recover abandoned jobs.

## 9. Graceful Shutdown

During graceful shutdown:

1. The execution runtime closes admission.
2. Periodic heartbeat publication stops.
3. A final closed-admission heartbeat is attempted.
4. Execution and result reporting are drained.
5. Durable lifecycle disconnection is attempted.
6. Redis presence expires naturally.

Successful durable disconnection depends on lifecycle safety
constraints.

The final heartbeat is best effort and is not guaranteed if
shutdown is interrupted or infrastructure is unavailable.

## 10. Unexpected Worker Termination

A forcibly terminated worker cannot publish a final heartbeat.

Its existing Redis presence expires according to the configured
heartbeat TTL.

The durable worker registration remains preserved.

An unexpected termination may therefore leave a stale ONLINE
registration in PostgreSQL.

The availability policy excludes the worker after live presence
expires.

The replay watermark remains temporarily available even after
the presence snapshot has expired.

## 11. Redis Infrastructure Failure

During a Redis outage:

- Worker availability fails closed.
- Candidate selection excludes unverifiable workers.
- Reconciliation reports presence lookup failure.
- Durable registration remains preserved.

After Redis recovery, a fresh accepted heartbeat can restore
worker availability.

Missing presence and infrastructure lookup failure are treated
as distinct diagnostic conditions.

## 12. Configuration

Backend and worker presence features are disabled by default.

Backend environment variables:

    TASKMESH_WORKER_PRESENCE_ENABLED=false
    TASKMESH_WORKER_PRESENCE_NAMESPACE=
    TASKMESH_WORKER_RECONCILIATION_ENABLED=false
    TASKMESH_WORKER_RECONCILIATION_BATCH_SIZE=10
    TASKMESH_WORKER_RECONCILIATION_FIXED_DELAY_MS=30000
    TASKMESH_WORKER_RECONCILIATION_INITIAL_DELAY_MS=30000

Worker environment variables:

    TASKMESH_WORKER_REGISTRATION_ENABLED=false
    TASKMESH_WORKER_RESULTS_ENABLED=false
    TASKMESH_WORKER_PRESENCE_ENABLED=false
    TASKMESH_WORKER_HEARTBEAT_INTERVAL_SECONDS=10
    TASKMESH_WORKER_BACKEND_URL=http://127.0.0.1:8093
    TASKMESH_WORKER_SECRET=

The backend authenticates internal worker requests using a
configured worker identity to secret mapping.

    TASKMESH_WORKER_REGISTRATION_CREDENTIALS=

The mapping format is a comma-separated list of worker
identities and unique 64-character lowercase hexadecimal
secrets.

Actual credentials must be supplied through protected local
configuration or an appropriate secrets management mechanism.

Never commit real worker credentials.

### Reconciliation validation

- Batch size: 1 through 100
- Fixed delay: strictly positive integer milliseconds
- Initial delay: non-negative integer milliseconds

Validation applies when both backend presence and reconciliation
are enabled.

### Environment isolation

The default non-test presence namespace is dev.

The test profile uses test or an explicitly isolated test-prefixed
namespace.

Test namespaces cannot be used by non-test application profiles.

## 13. Verified Scenarios

Phase 9 verification includes:

- Automatic heartbeat publication and renewal
- Heartbeat sequence monotonicity
- Duplicate and stale heartbeat rejection
- Worker identity and instance validation
- Minimum and maximum TTL boundaries
- Durable heartbeat persistence
- Execution admission transitions
- Pending result backpressure
- Multiple independent worker processes
- Redis presence corruption isolation
- PostgreSQL row-lock isolation
- Graceful worker shutdown
- Unexpected worker process termination
- Redis expiration and replay watermark retention
- Redis outage and recovery
- Feature flag and configuration validation

Live verification used an isolated PostgreSQL database and
Redis namespace.

Temporary live verification resources were removed after
successful testing.

## 14. Current Limitations

PostgreSQL and Redis do not participate in a single atomic
distributed transaction.

A Redis presence update may succeed before a PostgreSQL
transaction rolls back. A fresh accepted heartbeat can repair
the durable heartbeat timestamp.

Candidate selection does not constitute a durable reservation.

Concurrent schedulers may observe the same available worker.

A crashed worker may remain temporarily eligible until its
presence TTL expires.

Presence reconciliation does not automatically modify durable
worker lifecycle state.

Reconciliation pagination state is maintained in memory.

Multi-replica reconciliation coordination is not implemented.

Recovery of abandoned execution ownership requires additional
durable execution coordination.

Redis replay protection is bounded by watermark retention and
Redis data availability.

These limitations define the boundary between worker presence
management and subsequent durable distributed scheduling work.
