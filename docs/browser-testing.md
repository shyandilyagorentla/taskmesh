# Frontend and Browser Testing

## Component coverage

Run the frontend unit/component regression with V8 coverage:

    cd frontend
    npm run test:coverage

Coverage includes production TypeScript and React source files,
including files not imported by the component tests.

HTML and JSON summary reports are generated under `frontend/coverage`
unless TASKMESH_COVERAGE_DIRECTORY is explicitly set.

The measured coverage reference is stored in
`docs/frontend-coverage-baseline.json`.

Check a generated summary:

    python3 scripts/check-frontend-coverage.py \
      --report frontend/coverage/coverage-summary.json

## Isolated browser regression

Build the Java application before browser testing:

    ./mvnw -Pcoverage clean verify

Install browser dependencies:

    cd frontend
    npm ci
    npx playwright install chromium
    cd ..

Run browser tests through the isolated environment launcher:

    python3 scripts/run-browser-tests.py \
      --evidence .git/browser-test-evidence

The launcher creates new PostgreSQL and Redis containers, a separate
Docker network, and a temporary Java 21 backend instance.

The database is initialized using the real Flyway migrations. Test
accounts are registered through the real authentication API. Fixture
administrator and operator roles are assigned only in the disposable
database.

The backend is bound to a dynamically allocated loopback port.
Vite proxies requests to that port for the duration of the test run.

No existing application database, Redis namespace, worker credentials
or JWT signing secret is reused.

The isolated runtime enables the local execution engine, scheduler,
workflow orchestration and authenticated WebSocket notifications.

Kafka publication and distributed worker processing are disabled.
The worker dashboard fixture uses actual worker registration and ready
endpoints, but does not represent a running distributed worker process.

The launcher deletes only infrastructure it created for its own run.
It does not prune Docker or stop the normal TaskMesh infrastructure.

## Browser regression scope

Sixteen tests cover registration, authentication, role restrictions,
ownership, mobile navigation, themes, job lifecycle, execution logs,
all four scheduling modes, workflows, worker drain, dead-letter replay,
administration, WebSocket recovery and selected accessibility rules.

REST operations use the actual backend. Controlled request interruption
and WebSocket interruption are deliberately introduced by their
respective failure-recovery tests.

Browser coverage is currently Chromium-only. The accessibility check
is a targeted automated check, not a full WCAG conformance audit.

Frontend component coverage is measured separately from browser tests.
Playwright results must not be interpreted as JavaScript line coverage.

Browser reports contain synthetic test data. Authenticated trace
recording and video recording are disabled.

Distributed execution resilience, Kafka outages, load testing and
production deployment verification remain separate quality activities.
