package com.taskmesh.worker.execution;

import com.sun.net.httpserver.HttpServer;

import com.taskmesh.common.domain.ExecutionStatus;
import com.taskmesh.common.domain.JobPriority;
import com.taskmesh.common.domain.JobType;

import com.taskmesh.common.execution.*;

import com.taskmesh.worker.registration.WorkerLifecycleRuntime;

import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.net.URI;

import java.nio.charset.StandardCharsets;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import java.util.concurrent.atomic.AtomicInteger;

import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

import static org.mockito.Mockito.*;

import static com.taskmesh.worker.execution
        .WorkerPendingResults.ReportAttempt.*;

import static com.taskmesh.worker.execution
        .WorkerResultReportingClient.Disposition.DURABLY_RECEIVED;

class WorkerCancellationExecutionIntegrationTest {

    private static final String WORKER = "worker-1";

    private static final String SECRET = "a".repeat(64);

    private static final Instant NOW =
            Instant.parse("2026-12-23T00:00:00Z");

    private static final Clock CLOCK =
            Clock.fixed(NOW, ZoneOffset.UTC);

    private static final class Gate {

        final CountDownLatch entered =
                new CountDownLatch(1);

        final CountDownLatch interrupted =
                new CountDownLatch(1);

        final CountDownLatch release =
                new CountDownLatch(1);

        final AtomicInteger calls =
                new AtomicInteger();

        JobHandlerResult execute() {

            calls.incrementAndGet();

            entered.countDown();

            long deadline = System.nanoTime()
                    + TimeUnit.SECONDS.toNanos(25);

            while (true) {

                long remaining =
                        deadline - System.nanoTime();

                if (remaining <= 0) {

                    throw new IllegalStateException(
                            "Controlled handler exceeded test deadline"
                    );
                }

                try {

                    if (!release.await(
                            remaining,
                            TimeUnit.NANOSECONDS
                    )) {

                        throw new IllegalStateException(
                                "Controlled handler was not released"
                        );
                    }

                    return JobHandlerResult.success(
                            Map.of("completed", true)
                    );

                } catch (InterruptedException exception) {

                    // Deliberately ignore interruption.
                    // The test controls physical termination.
                    interrupted.countDown();
                }
            }
        }
    }

    private record Running(
            WorkerExecutionGrant grant,
            Gate gate,
            FutureTask<WorkerExecutionResult> task
    ) {

        WorkerExecutionResult result()
                throws Exception {

            return task.get(
                    5,
                    TimeUnit.SECONDS
            );
        }
    }

    private static final class Fixture
            implements AutoCloseable {

        final UUID instanceId =
                UUID.randomUUID();

        final Map<UUID, Gate> gates =
                new ConcurrentHashMap<>();

        final List<Running> executions =
                new ArrayList<>();

        final List<WorkerExecutionResult> reports =
                new CopyOnWriteArrayList<>();

        final WorkerPendingResults pending;

        final WorkerExecutionEngine engine;

        final WorkerExecutionCoordinator coordinator;

        final WorkerExecutionRuntime execution;

        final WorkerCancellationRuntime polling;

        final HttpServer server;

        final AtomicInteger polls =
                new AtomicInteger();

        volatile String body;

        volatile int httpStatus = 200;

        Fixture(int capacity) throws Exception {

            pending = new WorkerPendingResults(
                    capacity
            );

            JobHandler handler = new JobHandler() {

                @Override
                public JobType type() {

                    return JobType.SIMULATION;
                }

                @Override
                public JobHandlerResult execute(
                        JobExecutionContext context
                ) {

                    Gate gate = gates.get(
                            context.executionId()
                    );

                    if (gate == null) {

                        throw new IllegalStateException(
                                "Missing controlled handler gate"
                        );
                    }

                    return gate.execute();
                }
            };

            engine = new WorkerExecutionEngine(
                    WORKER,
                    instanceId,
                    capacity,
                    new JobHandlerRegistry(
                            List.of(handler)
                    ),
                    CLOCK
            );

            coordinator =
                    new WorkerExecutionCoordinator(
                            engine,
                            pending,
                            report -> {

                                reports.add(report);

                                return DURABLY_RECEIVED;
                            },
                            CLOCK
                    );

            // Mock only external lifecycle coordination
            // and the autonomous result retry scheduler.
            // Execution and result admission remain real.

            var lifecycle =
                    mock(WorkerLifecycleRuntime.class);

            when(lifecycle.isOnline())
                    .thenReturn(true);

            var retry =
                    mock(WorkerResultRetryRuntime.class);

            execution = new WorkerExecutionRuntime(
                    engine,
                    pending,
                    coordinator,
                    retry,
                    lifecycle
            );

            execution.run(null);

            commands();

            server = HttpServer.create(
                    new InetSocketAddress(
                            "127.0.0.1",
                            0
                    ),
                    0
            );

            server.createContext(
                    WorkerCancellationPoll.PATH,
                    exchange -> {

                        try {

                            polls.incrementAndGet();

                            exchange.getRequestBody()
                                    .readAllBytes();

                            byte[] bytes =
                                    body.getBytes(
                                            StandardCharsets.UTF_8
                                    );

                            exchange.getResponseHeaders()
                                    .set(
                                            "Content-Type",
                                            "application/json"
                                    );

                            exchange.sendResponseHeaders(
                                    httpStatus,
                                    bytes.length
                            );

                            exchange.getResponseBody()
                                    .write(bytes);

                        } finally {

                            exchange.close();
                        }
                    }
            );

            server.start();

            var client =
                    new WorkerCancellationHttpClient(
                            URI.create(
                                    "http://127.0.0.1:"
                                            + server.getAddress()
                                                    .getPort()
                            ),
                            WORKER,
                            instanceId,
                            SECRET
                    );

            polling = new WorkerCancellationRuntime(
                    execution,
                    client,
                    500L
            );

            // Invoke pollOnce explicitly for deterministic
            // test ordering. Scheduler lifecycle was
            // independently verified in Step 896.Q.
        }

        WorkerExecutionGrant grant(
                UUID executionId,
                long attemptId,
                int attemptNumber,
                long fencingToken
        ) {

            return new WorkerExecutionGrant(
                    UUID.randomUUID(),
                    executionId,
                    15L,
                    attemptId,
                    attemptNumber,
                    WORKER,
                    instanceId,
                    fencingToken,
                    4L + attemptNumber,
                    JobType.SIMULATION,
                    JobPriority.NORMAL,
                    Map.of("durationMs", 0),
                    60,
                    NOW.minusSeconds(1),
                    NOW.plusSeconds(60)
            );
        }

        Running start(
                WorkerExecutionGrant grant
        ) throws Exception {

            var gate = new Gate();

            gates.put(
                    grant.executionId(),
                    gate
            );

            var task = new FutureTask<>(
                    () -> execution.execute(grant)
                            .orElseThrow()
            );

            var running = new Running(
                    grant,
                    gate,
                    task
            );

            executions.add(running);

            Thread.ofVirtual().start(task);

            assertTrue(
                    gate.entered.await(
                            5,
                            TimeUnit.SECONDS
                    ),
                    "Handler did not enter"
            );

            return running;
        }

        void commands(
                WorkerCancellationPoll.Command... commands
        ) {

            String json = List.of(commands)
                    .stream()
                    .map(command ->
                            """
                            {
                              "executionId":"%s",
                              "attemptId":%d,
                              "fencingToken":%d
                            }
                            """.formatted(
                                    command.executionId(),
                                    command.attemptId(),
                                    command.fencingToken()
                            )
                    )
                    .collect(
                            Collectors.joining(",")
                    );

            body = """
                    {
                      "workerId":"%s",
                      "workerInstanceId":"%s",
                      "commands":[%s]
                    }
                    """.formatted(
                            WORKER,
                            instanceId,
                            json
                    );
        }

        boolean cancellationRequested(
                WorkerExecutionGrant grant
        ) {

            return engine.activeExecutions()
                    .stream()
                    .filter(active ->
                            active.executionId()
                                    .equals(
                                            grant.executionId()
                                    )
                    )
                    .findFirst()
                    .orElseThrow()
                    .externalCancellationRequested();
        }

        void awaitReady(long attemptId)
                throws Exception {

            await(
                    () -> pending.readyReports()
                            .stream()
                            .anyMatch(
                                    report ->
                                            report.attemptId()
                                                    == attemptId
                            ),
                    "Result did not become ready"
            );
        }

        @Override
        public void close() {

            // Always release test handlers, including
            // when an assertion fails.

            for (Running running : executions) {

                running.gate().release.countDown();
            }

            try {

                polling.destroy();

            } finally {

                server.stop(0);

                execution.stopAdmission();

                engine.close();
            }
        }
    }

    private static WorkerCancellationPoll.Command command(
            WorkerExecutionGrant grant
    ) {

        return new WorkerCancellationPoll.Command(
                grant.executionId(),
                grant.attemptId(),
                grant.fencingToken()
        );
    }

    private static void await(
            BooleanSupplier condition,
            String description
    ) throws InterruptedException {

        long deadline = System.nanoTime()
                + TimeUnit.SECONDS.toNanos(5);

        while (!condition.getAsBoolean()
                && System.nanoTime() < deadline) {

            Thread.sleep(5);
        }

        assertTrue(
                condition.getAsBoolean(),
                description
        );
    }

    @Test
    void shouldRetainCapacityUntilPolledCancellationHandlerExits()
            throws Exception {

        try (var f = new Fixture(1)) {

            var grant = f.grant(
                    UUID.randomUUID(),
                    21L,
                    1,
                    100L
            );

            var running = f.start(grant);

            assertEquals(
                    1,
                    f.engine.occupiedSlots()
            );

            f.commands(command(grant));

            // A failed request must not authorize
            // cancellation, even if its body contains
            // a valid-looking command.

            f.httpStatus = 503;

            f.polling.pollOnce();

            assertFalse(
                    f.cancellationRequested(grant)
            );

            assertFalse(running.task().isDone());

            f.httpStatus = 200;

            // Draining closes admission but must not
            // prevent cancellation of existing work.

            f.execution.stopAdmission();

            assertFalse(f.execution.isAccepting());

            f.polling.pollOnce();

            var result = running.result();

            assertEquals(
                    ExecutionStatus.CANCELLED,
                    result.status()
            );

            assertTrue(result.matchesGrant(grant));

            assertTrue(
                    running.gate().interrupted.await(
                            3,
                            TimeUnit.SECONDS
                    )
            );

            assertEquals(
                    1,
                    f.engine.activeExecutionCount()
            );

            assertEquals(
                    1,
                    f.engine.occupiedSlots()
            );

            assertEquals(
                    0,
                    f.engine.availableSlots()
            );

            assertEquals(
                    1,
                    f.pending.snapshot().pending()
            );

            assertTrue(
                    f.pending.readyReports().isEmpty()
            );

            assertEquals(
                    NOT_READY,
                    f.coordinator.tryReport(
                            grant.attemptId()
                    )
            );

            assertTrue(f.reports.isEmpty());

            // Duplicate polls must not release capacity
            // or create additional pending results.

            f.polling.pollOnce();
            f.polling.pollOnce();

            assertEquals(4, f.polls.get());

            assertEquals(
                    1,
                    f.engine.occupiedSlots()
            );

            assertEquals(
                    1,
                    f.pending.snapshot().pending()
            );

            assertSame(
                    result,
                    f.pending.pendingReports().getFirst()
            );

            assertEquals(
                    1,
                    running.gate().calls.get()
            );

            running.gate().release.countDown();

            f.awaitReady(grant.attemptId());

            await(
                    () -> f.engine.activeExecutionCount() == 0
                            && f.engine.occupiedSlots() == 0,
                    "Handler capacity was not released"
            );

            assertEquals(
                    ACKNOWLEDGED,
                    f.coordinator.tryReport(
                            grant.attemptId()
                    )
            );

            assertEquals(
                    List.of(result),
                    f.reports
            );

            assertTrue(f.pending.isDrained());

            // Once no active execution remains,
            // polling must not contact the backend.

            f.polling.pollOnce();

            assertEquals(4, f.polls.get());
        }
    }

    @Test
    void shouldCancelMultipleExecutionsWithoutReleasingUnrelatedCapacity()
            throws Exception {

        try (var f = new Fixture(2)) {

            var first = f.grant(
                    UUID.randomUUID(),
                    21L,
                    1,
                    100L
            );

            var second = f.grant(
                    UUID.randomUUID(),
                    22L,
                    1,
                    101L
            );

            var firstRun = f.start(first);

            var secondRun = f.start(second);

            assertEquals(
                    2,
                    f.engine.occupiedSlots()
            );

            // Correct first command; stale fencing
            // token for the second execution.

            f.commands(
                    command(first),

                    new WorkerCancellationPoll.Command(
                            second.executionId(),
                            second.attemptId(),
                            second.fencingToken() - 1
                    )
            );

            f.polling.pollOnce();

            var firstResult = firstRun.result();

            assertEquals(
                    ExecutionStatus.CANCELLED,
                    firstResult.status()
            );

            assertFalse(
                    f.cancellationRequested(second)
            );

            assertFalse(secondRun.task().isDone());

            assertEquals(
                    2,
                    f.engine.occupiedSlots()
            );

            // Deliver both valid commands, including
            // a duplicate of the first cancellation.

            f.commands(
                    command(first),
                    command(second)
            );

            f.polling.pollOnce();

            var secondResult = secondRun.result();

            assertEquals(
                    ExecutionStatus.CANCELLED,
                    secondResult.status()
            );

            assertTrue(firstResult.matchesGrant(first));

            assertTrue(secondResult.matchesGrant(second));

            assertEquals(
                    2,
                    f.pending.snapshot().pending()
            );

            assertEquals(
                    2,
                    f.engine.occupiedSlots()
            );

            assertTrue(
                    f.pending.readyReports().isEmpty()
            );

            assertTrue(f.reports.isEmpty());

            // Release only the first physical handler.

            firstRun.gate().release.countDown();

            f.awaitReady(first.attemptId());

            await(
                    () -> f.engine.occupiedSlots() == 1
                            && f.engine.activeExecutionCount() == 1,
                    "First handler capacity was not released"
            );

            assertEquals(
                    ACKNOWLEDGED,
                    f.coordinator.tryReport(
                            first.attemptId()
                    )
            );

            assertEquals(
                    NOT_READY,
                    f.coordinator.tryReport(
                            second.attemptId()
                    )
            );

            assertEquals(
                    List.of(firstResult),
                    f.reports
            );

            assertEquals(
                    1,
                    f.engine.occupiedSlots()
            );

            // The second handler retains its capacity
            // and remains unpublished until it exits.

            secondRun.gate().release.countDown();

            f.awaitReady(second.attemptId());

            await(
                    () -> f.engine.occupiedSlots() == 0
                            && f.engine.activeExecutionCount() == 0,
                    "Second handler capacity was not released"
            );

            assertEquals(
                    ACKNOWLEDGED,
                    f.coordinator.tryReport(
                            second.attemptId()
                    )
            );

            assertEquals(
                    List.of(firstResult, secondResult),
                    f.reports
            );

            assertTrue(f.pending.isDrained());

            assertEquals(
                    1,
                    firstRun.gate().calls.get()
            );

            assertEquals(
                    1,
                    secondRun.gate().calls.get()
            );
        }
    }

    @Test
    void shouldRejectDelayedCancellationForPreviousAttempt()
            throws Exception {

        try (var f = new Fixture(1)) {

            UUID executionId = UUID.randomUUID();

            var original = f.grant(
                    executionId,
                    21L,
                    1,
                    100L
            );

            var originalRun = f.start(original);

            originalRun.gate().release.countDown();

            var originalResult =
                    originalRun.result();

            assertEquals(
                    ExecutionStatus.SUCCEEDED,
                    originalResult.status()
            );

            f.awaitReady(original.attemptId());

            await(
                    () -> f.engine.activeExecutionCount() == 0
                            && f.engine.occupiedSlots() == 0,
                    "Original ownership remains active"
            );

            assertEquals(
                    ACKNOWLEDGED,
                    f.coordinator.tryReport(
                            original.attemptId()
                    )
            );

            // A replacement attempt uses the same public
            // execution UUID but new ownership identifiers.

            var replacement = f.grant(
                    executionId,
                    22L,
                    2,
                    101L
            );

            var replacementRun = f.start(replacement);

            f.commands(command(original));

            f.polling.pollOnce();

            assertFalse(
                    f.cancellationRequested(replacement)
            );

            assertFalse(
                    replacementRun.task().isDone()
            );

            // Correct attempt but stale fencing token.

            f.commands(
                    new WorkerCancellationPoll.Command(
                            executionId,
                            replacement.attemptId(),
                            original.fencingToken()
                    )
            );

            f.polling.pollOnce();

            assertFalse(
                    f.cancellationRequested(replacement)
            );

            // Correct fencing token but old attempt ID.

            f.commands(
                    new WorkerCancellationPoll.Command(
                            executionId,
                            original.attemptId(),
                            replacement.fencingToken()
                    )
            );

            f.polling.pollOnce();

            assertFalse(
                    f.cancellationRequested(replacement)
            );

            assertFalse(
                    replacementRun.task().isDone()
            );

            // Only the complete current ownership
            // identity authorizes cancellation.

            f.commands(command(replacement));

            f.polling.pollOnce();

            var replacementResult =
                    replacementRun.result();

            assertEquals(
                    ExecutionStatus.CANCELLED,
                    replacementResult.status()
            );

            assertTrue(
                    replacementResult.matchesGrant(
                            replacement
                    )
            );

            assertEquals(
                    1,
                    f.engine.occupiedSlots()
            );

            assertEquals(
                    NOT_READY,
                    f.coordinator.tryReport(
                            replacement.attemptId()
                    )
            );

            replacementRun.gate().release.countDown();

            f.awaitReady(replacement.attemptId());

            await(
                    () -> f.engine.activeExecutionCount() == 0
                            && f.engine.occupiedSlots() == 0,
                    "Replacement handler did not release capacity"
            );

            assertEquals(
                    ACKNOWLEDGED,
                    f.coordinator.tryReport(
                            replacement.attemptId()
                    )
            );

            assertEquals(
                    List.of(
                            originalResult,
                            replacementResult
                    ),
                    f.reports
            );

            assertTrue(f.pending.isDrained());

            assertEquals(
                    1,
                    replacementRun.gate().calls.get()
            );
        }
    }
}
