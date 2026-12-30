# TaskMesh

Distributed Job Scheduling and Fault Tolerance Platform.

TaskMesh is a Java-based distributed execution platform designed
to schedule, dispatch, execute and monitor computational workloads
across multiple worker instances.

The project emphasizes durable execution coordination, reliable
event delivery, worker availability and infrastructure failure
handling.

## Architecture

    React / TypeScript Dashboard
                |
        Spring Boot Backend
          /      |      \
    PostgreSQL  Redis   Apache Kafka
                          |
                    Worker Processes
                          |
                   Internal HTTP APIs

### Backend

- Management and scheduling services
- Authentication and role-based authorization
- Persistent job and execution state
- Execution attempt tracking
- Execution leases and fencing mechanisms
- Transactional outbox integration
- Worker registration and lifecycle management
- Authenticated worker communication
- Worker presence and availability evaluation
- Candidate selection and presence reconciliation

### Worker

- Automatic worker registration
- Assignment consumption
- Bounded execution concurrency
- Execution admission control
- Result reporting and retry buffering
- Automatic heartbeat publication
- Graceful execution shutdown
- Worker instance identity isolation

### Common

- Shared protocol contracts
- Event definitions
- Validation utilities
- Execution and heartbeat models

### Frontend

- React and TypeScript application
- System monitoring dashboard
- Backend and infrastructure health reporting
- Responsive application foundation

## Technology Stack

| Layer | Technology |
|---|---|
| Language | Java 21 |
| Backend | Spring Boot |
| Build system | Maven |
| Database | PostgreSQL |
| Event streaming | Apache Kafka |
| Ephemeral state | Redis |
| Frontend | React, TypeScript |
| Styling | Tailwind CSS |
| Infrastructure | Docker Compose |
| Backend testing | JUnit, Mockito, Spring Boot Test |
| Frontend testing | Vitest, Testing Library |
| Frontend quality | Oxlint |

## Repository Structure

    taskmesh/
    ├── backend/
    ├── worker/
    ├── common/
    ├── frontend/
    ├── scripts/
    ├── docs/
    ├── docker-compose.yml
    ├── .env.example
    ├── mvnw
    └── pom.xml

## Local Infrastructure

| Component | Default local port |
|---|---:|
| PostgreSQL | 5442 |
| Apache Kafka | 19095 |
| Redis | 6383 |
| Backend | 8093 |
| Worker | 8094 |
| Additional worker | 8095 |

## Local Development

Requirements:

- Java 21
- Docker with Docker Compose
- Node.js and npm
- Python 3 for verification utilities

Prepare local environment configuration:

    cp .env.example .env

Configure appropriate local credentials before starting services.

Start infrastructure:

    docker compose up -d

Build and verify Java modules:

    ./mvnw clean verify

Start the backend and worker using the development scripts after
configuring their required environment variables.

Install frontend dependencies:

    cd frontend
    npm ci

Run the frontend development server:

    npm run dev

Verify frontend quality:

    npm run test -- --run
    npm run lint
    npm run build

## Testing and Verification

The Phase 9 consolidated regression baseline is:

| Module | Passing tests |
|---|---:|
| Common | 336 |
| Backend | 855 |
| Worker | 234 |
| Frontend | 19 |
| Total | 1444 |

Failures: 0

Errors: 0

Skipped: 0

The Java test count includes both standard Maven-discovered tests
and explicitly executed integration tests.

Selected integration tests require the local PostgreSQL, Redis
and Kafka infrastructure.

The multi-process HTTP integration suite requires preparation of
the generated worker runtime classpath.

The isolated Redis outage integration test requires its own
temporary Redis container.

These explicit integration procedures are not yet fully
automated by the standard Maven build.

## Reliability Verification

TaskMesh has been verified against:

- Worker registration and authentication failures
- Independent worker process operation
- Heartbeat sequence replay
- Redis presence expiration
- Graceful worker shutdown
- Unexpected worker termination
- Redis infrastructure outages
- Durable heartbeat persistence
- Worker capacity exhaustion
- Result reporting backpressure
- Presence corruption isolation
- PostgreSQL row-lock contention

## Technical Documentation

- [Worker Presence and Availability](docs/worker-presence.md)

## Security

Worker internal endpoints require authenticated worker identity
and worker-specific credentials.

Real credentials must not be committed to the repository.

Presence and reconciliation features are disabled by default.

Development and automated test resources must remain isolated.

## Development Status

Phase 9 implementation and consolidated regression verification
are complete.

Current development focus:

- Durable distributed scheduling coordination
- Atomic execution capacity reservation
- Worker selection and execution claim integration
- Recovery of abandoned execution ownership
- Operational monitoring improvements
- Build and deployment automation

TaskMesh remains under active development and is not presented
as a production-ready distributed scheduling service.

## Author

Shyandilya Gorentla


## Phase 11 — Retry and Dead-Letter Management

Phase 11 introduces:

- Fixed and exponential retry policies.
- Bounded exponential jitter.
- Durable PostgreSQL retry scheduling.
- Immutable execution engine ownership.
- Automatic distributed execution enqueue.
- Dead-letter registry and manual replay.
- Idempotent replay requests.
- Transactional Kafka replay events.
- Distributed backend restart recovery.

### Verification checkpoint

| Metric | Result |
|--------|-------:|
| Automated tests passed | 2176 |
| Test failures | 0 |
| Test errors | 0 |
| Skipped tests | 0 |
| Database migrations | 22 |
| Live distributed attempts | 20 |
| Verified retry transitions | 12 |
| Duplicate replay executions | 0 |
| Unconsumed lifecycle events | 0 |

See [Phase 11 documentation](docs/retry-policies-and-dead-letter-management.md)
for implementation details and verification scope.


## Phase 12 — Priority and Resource Scheduling

Implemented:

- Deterministic priority-aware execution dispatch.
- Bounded keyset pagination.
- Worker capability matching.
- Redis-backed worker availability.
- Capacity-aware load balancing.
- Outstanding assignment accounting.
- Transactional worker capacity protection.
- Dynamic priority aging and FIFO tie-breaking.
- Stable aging reference timestamps across pages.
- Transactional queue admission and backpressure.
- Local and distributed retry admission protection.

Verification:

| Metric | Result |
|--------|--------|
| Automated tests passed | 2,225 |
| New Phase 12 tests | 49 |
| Live workload experiments | 3 |
| Successful live executions | 36/36 |
| Peak live concurrency | 4 |
| Peak live queue depth | 8 |
| Detected capacity violations | 0 |
| Database migrations | 22 |

See [Phase 12 documentation](docs/priority-and-resource-scheduling.md)
for implementation details, configuration,
verification results and limitations.

<!-- PHASE-13-CHECKPOINT -->

## Durable Workflow Orchestration — Phase 13

TaskMesh supports durable dependency-aware workflows
on top of its distributed execution runtime.

### Workflow capabilities

- Directed acyclic dependency graphs.
- ON_SUCCESS and ON_COMPLETION dependencies.
- Deterministic topological ordering.
- Cycle detection and concurrent graph protection.
- Durable workflow snapshots.
- Idempotent workflow creation.
- Automatic dependency satisfaction and node release.
- Parallel distributed execution.
- Transitive failure propagation.
- Automatic retry integration.
- Version-aware workflow cancellation.
- Distributed worker result cancellation precedence.
- Durable backend restart recovery.
- Transactional auditing and Kafka lifecycle events.

### Verified engineering results

| Metric | Result |
| --- | ---: |
| Common tests | 348 |
| Backend tests | 1796 |
| Worker tests | 266 |
| Frontend tests | 19 |
| Total automated tests | 2429 |
| New Phase 13 tests | 204 |
| Successful database migrations | 23 |
| Live workflow scenarios | 8 |
| Distributed executions | 14 |
| Execution attempts | 17 |
| Applied worker results | 16 |
| Test failures | 0 |
| Test errors | 0 |
| Skipped tests | 0 |

Detailed architecture, workflow state machines,
REST APIs, configuration and verification boundaries
are available in the
[Phase 13 documentation](docs/durable-workflow-and-dependency-orchestration.md).
