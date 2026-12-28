# Backend Test Quality

## Coverage

JaCoCo is enabled by the optional Maven `coverage` profile.
The plugin is pinned to version 0.8.13.

Run the instrumented Java regression:

    ./mvnw -Pcoverage clean verify

Each Java module generates XML and HTML reports under
`target/site/jacoco`.

The reports measure each module against its own production classes
during that module's tests. They are not a cross-module aggregate.

Run the measured non-regression gate:

    python3 scripts/check-java-coverage.py

The committed reference contains module-level instruction, branch,
line, method and class counters captured before the additional
boundary regressions were introduced.

Instruction, branch and line ratios must not decrease relative to
that reference. A failure requires investigation; percentages
must not be lowered automatically to accommodate regressions.

Coverage demonstrates executed code, not complete correctness.
Concurrency, authorization, failure recovery and domain invariants
also require explicit assertions and integration testing.

## Additional regression scope

Shared execution-contract tests cover nested JSON limits, cyclic
references, non-finite numbers, immutable snapshots, monotonic
clock wraparound and cancellation precedence.

Backend tests cover required JWT claims, realtime session isolation,
subscription authorization, transport bounds, revoked authority,
worker inventory pagination and heartbeat diagnostics.

Worker tests cover null diagnostic transport outcomes, interruption,
empty buffers and closed retry-runtime lifecycle restrictions.

Existing execution, scheduling, workflow, outbox, dead-letter and
Redis-related regression suites remain part of the full verification.

No production Java logic or database migrations are modified.

## Reproducibility

Use the same Java version and coverage profile for comparisons.
Runtime scheduling and concurrent execution can affect measured
coverage; unexpected differences must be investigated.

The separate Redis integration suites that are not discovered by
the default Surefire test naming conventions remain separate from
the standard regression inventory.

Browser end-to-end, external dependency failure injection and
performance testing are subsequent quality activities.
