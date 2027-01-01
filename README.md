# TaskMesh

### Distributed Job Scheduling and Fault-Tolerant Execution Platform

![TaskMesh project cover](docs/branding/project-cover.svg)

[![TaskMesh CI](https://github.com/shyandilyagorentla/taskmesh/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/shyandilyagorentla/taskmesh/actions/workflows/ci.yml)

![Java 21](https://img.shields.io/badge/Java-21-ED8B00?style=flat-square)
![Spring Boot](https://img.shields.io/badge/Spring%20Boot-6DB33F?style=flat-square)
![React](https://img.shields.io/badge/React-61DAFB?style=flat-square)
![TypeScript](https://img.shields.io/badge/TypeScript-3178C6?style=flat-square)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-4169E1?style=flat-square)
![Docker](https://img.shields.io/badge/Docker-2496ED?style=flat-square)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-231F20?style=flat-square)
![Redis](https://img.shields.io/badge/Redis-DC382D?style=flat-square)
![Prometheus](https://img.shields.io/badge/Prometheus-E6522C?style=flat-square)
![Grafana](https://img.shields.io/badge/Grafana-F46800?style=flat-square)
![JUnit](https://img.shields.io/badge/JUnit-25A162?style=flat-square)
![Playwright](https://img.shields.io/badge/Playwright-2EAD33?style=flat-square)

TaskMesh is a Java-based distributed execution platform for scheduling,
dispatching, executing and monitoring asynchronous workloads across
independent worker instances.

It demonstrates distributed coordination, event-driven architecture,
durable execution ownership, failure recovery and operational observability.

## Project highlights

| Metric | Verified result |
|---|---:|
| Automated tests | 3,160 |
| Java tests | 3,057 |
| Frontend tests | 87 |
| Browser end-to-end tests | 16 |
| Database migrations | 24 |
| Final acceptance gates | 11/11 |
| Container release stages | 13/13 |
| Packaged libraries hash-verified | 188 |
| High and critical image findings | 0 |

## Core features

### Distributed execution

- Independent worker processes
- Authenticated worker registration
- Heartbeat-based presence monitoring
- Capacity-aware execution assignment
- Durable execution leases and fencing
- Bounded execution concurrency
- Worker draining and graceful shutdown
- Abandoned execution recovery

### Job scheduling

- Configurable job definitions and payloads
- Execution priorities and timeouts
- One-time scheduling
- Fixed-rate scheduling
- Fixed-delay scheduling
- Cron scheduling
- IST schedule input with UTC persistence
- Schedule lifecycle management

### Fault tolerance

- Automatic retries
- Timeout handling
- Cooperative execution cancellation
- Dead-letter management
- Authorized execution replay
- Execution lineage preservation
- Transactional outbox delivery
- Idempotent event processing

### Workflow orchestration

- Dependency-based execution
- ON_SUCCESS and ON_COMPLETION policies
- Workflow graph visualization
- Failure propagation
- Durable workflow state

### Security and monitoring

- JWT authentication and BCrypt password hashing
- Administrator, operator and viewer roles
- Resource ownership authorization
- Worker-specific authentication
- Administrative audit history
- Authenticated WebSocket subscriptions
- Operational analytics
- Prometheus and Grafana monitoring
- Responsive light and dark themes

## Architecture

~~~mermaid
flowchart LR
    UI["React / TypeScript"]
    GW["Nginx Gateway"]
    API["Spring Boot Backend"]
    DB[("PostgreSQL")]
    R[("Redis")]
    K["Apache Kafka"]
    W1["Worker 1"]
    W2["Worker 2"]

    UI --> GW
    GW -->|HTTPS upstream| API
    API --> DB
    API --> R
    API <--> K
    K --> W1
    K --> W2
    W1 --> API
    W2 --> API
~~~

PostgreSQL provides durable state and transactional coordination.
Redis supports worker presence and distributed coordination.
Kafka provides asynchronous event and assignment delivery.

Workers consume assignments, acquire execution ownership,
execute workloads and report results through authenticated interfaces.

## Technology stack

| Layer | Technology |
|---|---|
| Language | Java 21 |
| Backend | Spring Boot 4.2.1 |
| Security | Spring Security, JWT, BCrypt |
| Database | PostgreSQL |
| Migrations | Flyway |
| Event streaming | Apache Kafka |
| Coordination | Redis |
| Frontend | React, TypeScript, Vite |
| Styling | Tailwind CSS |
| Realtime | WebSocket, STOMP |
| Monitoring | Micrometer, Prometheus, Grafana |
| Infrastructure | Docker Compose, Nginx |
| Java testing | JUnit, Mockito |
| Frontend testing | Vitest, Testing Library |
| Browser testing | Playwright |
| Coverage | JaCoCo, V8 |
| Security scanning | Trivy, Gitleaks |

## Repository structure

    taskmesh/
    |-- backend/
    |-- worker/
    |-- common/
    |-- frontend/
    |-- docker/
    |-- scripts/
    |-- docs/
    |-- docker-compose.yml
    |-- docker-compose.release.yml
    |-- .env.example
    |-- mvnw
    |-- pom.xml

## Local development

### Requirements

- Java 21
- Docker and Docker Compose
- Node.js and npm
- Python 3
- Git

### Configure a new checkout

    cp .env.example .env

Configure locally generated credentials before starting services.
Never overwrite an existing environment file.

### Start infrastructure

    docker compose up -d

### Build and verify Java modules

    ./mvnw -B clean verify

### Start the backend

    bash scripts/start-backend.sh

The worker runtime requires separate registration credentials
and distributed execution configuration. Review the startup scripts
and environment configuration before enabling workers.

For administrator bootstrap options:

    python3 scripts/manage-admin.py --help

### Start the frontend

    cd frontend
    npm ci
    npm run dev

Open the URL printed by Vite.

## Default local ports

| Service | Port |
|---|---:|
| Backend | 8093 |
| Worker 1 | 8094 |
| Worker 2 | 8095 |
| Frontend | 5183 |
| PostgreSQL | 5442 |
| Redis | 6383 |
| Kafka | 19095 |
| Isolated release gateway | 4183 |

## Testing

### Java

    ./mvnw -B clean verify

### Frontend

    cd frontend
    npm ci
    npm test -- --run
    npm run test:coverage
    npm run lint
    npm run build

### Browser regression

From the repository root:

    python3 scripts/run-browser-tests.py --evidence .git/browser-verification

Use a fresh evidence directory for each execution.

## Continuous integration

The [TaskMesh CI workflow](.github/workflows/ci.yml) runs on GitHub-hosted Linux runners for code pushes to main, pull requests targeting main and manual dispatches.

| CI job | Verification |
|---|---|
| Java | Common, backend and worker Maven reactor tests, executable JARs and existing JaCoCo coverage baseline |
| Frontend | Vitest coverage, existing coverage baseline, lint, browser TypeScript checks and production build |
| Browser | Existing isolated Playwright regression harness with disposable PostgreSQL, Redis and packaged backend |
| Containers | Backend, worker and frontend Dockerfile builds, non-root image checks and Trivy image vulnerability scans |
| Security | npm audit and Trivy repository vulnerability and secret scans |

The workflow uses generated disposable credentials, read-only repository permissions and fresh CI infrastructure. README and branding-only pushes do not rerun the workflow. Historical local acceptance and release-security evidence remains separate from current CI results. The CI badge reflects GitHub's actual workflow result; it is not a production-readiness certification.

## Application screenshots

Screenshots from the local TaskMesh environment.

### Authentication and interface

| Login page | Dark dashboard |
| --- | --- |
| ![Login page](docs/screenshots/login.png) | ![Dark dashboard](docs/screenshots/dashboard-dark.png) |

| Light dashboard | Job management |
| --- | --- |
| ![Light dashboard](docs/screenshots/dashboard-light.png) | ![Job management](docs/screenshots/jobs.png) |

### Scheduling and orchestration

| Schedules | Executions |
| --- | --- |
| ![Schedules](docs/screenshots/schedules.png) | ![Executions](docs/screenshots/executions.png) |

| Workflows | Running workflow |
| --- | --- |
| ![Workflows](docs/screenshots/workflows.png) | ![Running workflow](docs/screenshots/workflow-running.png) |

### Distributed operations

| Distributed workers | Dead letters |
| --- | --- |
| ![Distributed workers](docs/screenshots/workers.png) | ![Dead letters](docs/screenshots/dead-letters.png) |

| Operational analytics | Audit logs |
| --- | --- |
| ![Operational analytics](docs/screenshots/analytics.png) | ![Audit logs](docs/screenshots/audit-logs.png) |

### Grafana monitoring

| Execution metrics | Worker metrics |
| --- | --- |
| ![Execution metrics](docs/screenshots/grafana-execution-metrics.png) | ![Worker metrics](docs/screenshots/grafana-worker-metrics.png) |

| Runtime metrics | Heartbeat metrics |
| --- | --- |
| ![Runtime metrics](docs/screenshots/grafana-runtime-metrics.png) | ![Heartbeat metrics](docs/screenshots/grafana-heartbeat-metrics.png) |

## Technical documentation

- [Final acceptance](docs/final-acceptance.md)
- [Worker presence](docs/worker-presence.md)
- [Local release](docs/local-release.md)
- [Release verification](docs/release-verification.md)

## Release and security limitations

TaskMesh passed an isolated six-container local acceptance rehearsal.

No high or critical container vulnerability findings were detected
during the final assessment. Remaining medium and low findings
are disclosed in the final acceptance document.

Historical release verification scripts require specific local
checkpoints, reviewed images and private verification evidence.
They are not turnkey fresh-clone deployment procedures.

TaskMesh is a locally validated engineering portfolio project,
not a production-certified service.

Never commit real credentials, private certificates,
database backups or private verification artifacts.

## Author

Shyandilya Gorentla
