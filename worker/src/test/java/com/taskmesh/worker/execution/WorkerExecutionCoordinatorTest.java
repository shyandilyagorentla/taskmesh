package com.taskmesh.worker.execution;

import com.taskmesh.common.domain.ExecutionStatus;
import com.taskmesh.common.domain.JobPriority;
import com.taskmesh.common.domain.JobType;

import com.taskmesh.common.execution.*;

import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.*;

import static com.taskmesh.worker.execution.WorkerPendingResults.ReportAttempt.*;
import static com.taskmesh.worker.execution.WorkerResultReportingClient.Disposition.*;

class WorkerExecutionCoordinatorTest {

    private static final Instant NOW =
            Instant.parse("2026-12-23T00:00:00Z");

    private final UUID instanceId =
            UUID.randomUUID();

    private final AtomicInteger handlerCalls =
            new AtomicInteger();

    private WorkerExecutionGrant grant(long attemptId) {

        return grant(attemptId, "worker-1");
    }

    private WorkerExecutionGrant grant(
            long attemptId,
            String workerId
    ) {

        return new WorkerExecutionGrant(
                UUID.randomUUID(),
                UUID.randomUUID(),
                15L,
                attemptId,
                1,
                workerId,
                instanceId,
                100L,
                4L,
                JobType.SIMULATION,
                JobPriority.NORMAL,
                Map.of("durationMs", 0),
                60,
                NOW.minusSeconds(1),
                NOW.plusSeconds(30)
        );
    }

    private JobHandlerResult success() {

        return JobHandlerResult.success(
                Map.of("completed", true)
        );
    }

    private WorkerExecutionEngine engine(
            Function<JobExecutionContext, JobHandlerResult>
                    operation
    ) {

        JobHandler handler = new JobHandler() {

            @Override
            public JobType type() {

                return JobType.SIMULATION;
            }

            @Override
            public JobHandlerResult execute(
                    JobExecutionContext context
            ) {

                handlerCalls.incrementAndGet();

                return operation.apply(context);
            }
        };

        return new WorkerExecutionEngine(
                "worker-1",
                instanceId,
                1,
                new JobHandlerRegistry(
                        List.of(handler)
                ),
                Clock.fixed(
                        NOW,
                        ZoneOffset.UTC
                )
        );
    }

    private WorkerExecutionCoordinator coordinator(
            WorkerExecutionEngine engine,
            WorkerPendingResults pending,
            Function<
                    WorkerExecutionResult,
                    WorkerResultReportingClient.Disposition
            > reporter
    ) {

        return new WorkerExecutionCoordinator(
                engine,
                pending,
                reporter,
                Clock.fixed(
                        NOW,
                        ZoneOffset.UTC
                )
        );
    }

    private static void awaitReady(
            WorkerPendingResults pending
    ) throws InterruptedException {

        long deadline = System.nanoTime()
                + TimeUnit.SECONDS.toNanos(5);

        while (pending.readyReports().isEmpty()
                && System.nanoTime() < deadline) {

            Thread.sleep(5);
        }

        assertFalse(
                pending.readyReports().isEmpty(),
                "Result did not become ready"
        );
    }

    @Test
    void shouldExecuteRetainAndAcknowledgeResult()
            throws Exception {

        var pending = new WorkerPendingResults(2);

        var reports = new AtomicInteger();

        try (var engine = engine(context -> success())) {

            var coordinator = coordinator(
                    engine,
                    pending,
                    result -> {

                        reports.incrementAndGet();

                        return DURABLY_RECEIVED;
                    }
            );

            var grant = grant(21L);

            var result = coordinator.execute(grant)
                    .orElseThrow();

            assertTrue(result.matchesGrant(grant));

            assertTrue(result.successful());

            assertEquals(1, handlerCalls.get());

            assertEquals(0, reports.get());

            assertSame(
                    result,
                    pending.pendingReports().getFirst()
            );

            awaitReady(pending);

            assertEquals(
                    ACKNOWLEDGED,
                    coordinator.tryReport(21L)
            );

            assertEquals(1, reports.get());

            assertTrue(pending.isDrained());
        }
    }

    @Test
    void shouldPreventExecutionWhenPendingStorageIsFull() {

        var pending = new WorkerPendingResults(1);

        try (var engine = engine(context -> success())) {

            var coordinator = coordinator(
                    engine,
                    pending,
                    result -> DURABLY_RECEIVED
            );

            try (var occupied = pending.tryReserve(
                    grant(21L)
            ).orElseThrow()) {

                assertTrue(
                        coordinator.execute(
                                grant(22L)
                        ).isEmpty()
                );

                assertEquals(0, handlerCalls.get());

                assertEquals(
                        1,
                        engine.availableSlots()
                );
            }

            assertTrue(pending.isDrained());
        }
    }

    @Test
    void shouldReleaseResultReservationWhenHandlerCapacityIsFull() {

        var pending = new WorkerPendingResults(2);

        try (var engine = engine(context -> success())) {

            var coordinator = coordinator(
                    engine,
                    pending,
                    result -> DURABLY_RECEIVED
            );

            try (var occupied =
                         engine.tryReserve().orElseThrow()) {

                assertTrue(
                        coordinator.execute(
                                grant(21L)
                        ).isEmpty()
                );

                assertEquals(0, handlerCalls.get());

                assertTrue(pending.isDrained());
            }
        }
    }

    @Test
    void shouldReleaseReservationsWhenGrantIsRejected() {

        var pending = new WorkerPendingResults(2);

        try (var engine = engine(context -> success())) {

            var coordinator = coordinator(
                    engine,
                    pending,
                    result -> DURABLY_RECEIVED
            );

            assertThrows(
                    WorkerExecutionEngine
                            .GrantRejectedException.class,

                    () -> coordinator.execute(
                            grant(21L, "worker-2")
                    )
            );

            assertTrue(pending.isDrained());

            assertEquals(0, handlerCalls.get());

            assertEquals(1, engine.availableSlots());
        }
    }

    @Test
    void shouldRetryResultWithoutReexecutingHandler()
            throws Exception {

        var pending = new WorkerPendingResults(1);

        var reports = new AtomicInteger();

        try (var engine = engine(context -> success())) {

            var coordinator = coordinator(
                    engine,
                    pending,
                    result -> {

                        if (reports.incrementAndGet() == 1) {

                            throw new WorkerResultReportingClient
                                    .ReportingException(
                                            WorkerResultReportingClient
                                                    .FailureReason.RETRIES_EXHAUSTED,
                                            503
                                    );
                        }

                        return DURABLE_DUPLICATE;
                    }
            );

            var grant = grant(21L);

            var result = coordinator.execute(grant)
                    .orElseThrow();

            awaitReady(pending);

            assertThrows(
                    WorkerResultReportingClient
                            .ReportingException.class,

                    () -> coordinator.tryReport(21L)
            );

            assertSame(
                    result,
                    pending.pendingReports().getFirst()
            );

            assertTrue(
                    coordinator.execute(grant)
                            .isEmpty()
            );

            assertEquals(1, handlerCalls.get());

            assertEquals(
                    ACKNOWLEDGED,
                    coordinator.tryReport(21L)
            );

            assertEquals(1, handlerCalls.get());

            assertEquals(2, reports.get());

            assertTrue(pending.isDrained());
        }
    }

    @Test
    void shouldWaitForPhysicalTerminationBeforeReportingCancellation()
            throws Exception {

        var pending = new WorkerPendingResults(1);

        var entered = new CountDownLatch(1);

        var release = new CountDownLatch(1);

        var reports = new AtomicInteger();

        try (var engine = engine(context -> {

            entered.countDown();

            long deadline = System.nanoTime()
                    + TimeUnit.SECONDS.toNanos(15);

            while (true) {

                long remaining =
                        deadline - System.nanoTime();

                if (remaining <= 0) {

                    throw new IllegalStateException(
                            "Test handler did not terminate"
                    );
                }

                try {

                    if (!release.await(
                            remaining,
                            TimeUnit.NANOSECONDS
                    )) {

                        throw new IllegalStateException(
                                "Test handler timed out"
                        );
                    }

                    return success();

                } catch (InterruptedException exception) {

                    // Controlled non-cooperative handler.
                    // Continue until the test releases it.
                }
            }

        })) {

            var coordinator = coordinator(
                    engine,
                    pending,
                    result -> {

                        reports.incrementAndGet();

                        return DURABLY_RECEIVED;
                    }
            );

            var grant = grant(21L);

            var task = new FutureTask<>(
                    () -> coordinator.execute(grant)
                            .orElseThrow()
            );

            Thread.ofVirtual().start(task);

            try {

                assertTrue(
                        entered.await(
                                5,
                                TimeUnit.SECONDS
                        )
                );

                assertTrue(
                        engine.cancel(
                                grant.executionId(),
                                grant.attemptId(),
                                grant.fencingToken()
                        )
                );

                var result = task.get(
                        5,
                        TimeUnit.SECONDS
                );

                assertEquals(
                        ExecutionStatus.CANCELLED,
                        result.status()
                );

                assertEquals(
                        1,
                        pending.snapshot().pending()
                );

                assertTrue(
                        pending.readyReports().isEmpty()
                );

                assertEquals(
                        NOT_READY,
                        coordinator.tryReport(21L)
                );

                assertEquals(0, reports.get());

                assertEquals(
                        1,
                        engine.occupiedSlots()
                );

            } finally {

                release.countDown();
            }

            awaitReady(pending);

            assertEquals(
                    ACKNOWLEDGED,
                    coordinator.tryReport(21L)
            );

            assertEquals(1, reports.get());

            assertTrue(pending.isDrained());
        }
    }

    @Test
    void shouldConvertOversizedResultIntoReportableFailure() {

        var pending = new WorkerPendingResults(1);

        try (var engine = engine(context ->
                JobHandlerResult.success(
                        Map.of(
                                "value",
                                "a".repeat(1048576)
                        )
                )
        )) {

            var coordinator = coordinator(
                    engine,
                    pending,
                    result -> DURABLY_RECEIVED
            );

            var result = coordinator.execute(
                    grant(21L)
            ).orElseThrow();

            assertEquals(
                    JobHandlerException.Code.PERMANENT_FAILURE,
                    result.outcome().errorCode()
            );

            assertEquals(
                    "Result payload rejected",
                    result.outcome().errorMessage()
            );

            assertFalse(result.successful());

            assertFalse(result.retryable());

            assertEquals(1, handlerCalls.get());

            assertSame(
                    result,
                    pending.pendingReports().getFirst()
            );
        }
    }

    @Test
    void shouldConvertInvalidUnicodeOutputIntoReportableFailure() {

        var pending = new WorkerPendingResults(1);

        try (var engine = engine(context ->
                JobHandlerResult.success(
                        Map.of(
                                "nested",
                                List.of(
                                        Map.of(
                                                "value",
                                                "invalid" + (char) 0
                                        )
                                )
                        )
                )
        )) {

            var coordinator = coordinator(
                    engine,
                    pending,
                    result -> DURABLY_RECEIVED
            );

            var result = coordinator.execute(
                    grant(21L)
            ).orElseThrow();

            assertFalse(result.successful());

            assertEquals(
                    JobHandlerException.Code.PERMANENT_FAILURE,
                    result.outcome().errorCode()
            );

            assertEquals(
                    "Result payload rejected",
                    result.outcome().errorMessage()
            );

            assertSame(
                    result,
                    pending.pendingReports().getFirst()
            );
        }
    }

    @Test
    void shouldPreventNewExecutionAfterAdmissionStops()
            throws Exception {

        var pending = new WorkerPendingResults(2);

        try (var engine = engine(context -> success())) {

            var coordinator = coordinator(
                    engine,
                    pending,
                    result -> DURABLE_DUPLICATE
            );

            coordinator.execute(
                    grant(21L)
            ).orElseThrow();

            coordinator.stopAdmission();

            assertFalse(
                    coordinator.snapshot().accepting()
            );

            assertTrue(
                    coordinator.execute(
                            grant(22L)
                    ).isEmpty()
            );

            awaitReady(pending);

            assertEquals(
                    ACKNOWLEDGED,
                    coordinator.tryReport(21L)
            );

            assertEquals(1, handlerCalls.get());

            assertTrue(pending.isDrained());
        }
    }

    @Test
    void shouldHandleBackwardClockWithoutInvalidResultTimestamp() {

        var pending = new WorkerPendingResults(1);

        try (var engine = engine(context -> success())) {

            var coordinator =
                    new WorkerExecutionCoordinator(
                            engine,
                            pending,
                            result -> DURABLY_RECEIVED,
                            Clock.fixed(
                                    NOW.minusSeconds(60),
                                    ZoneOffset.UTC
                            )
                    );

            var grant = grant(21L);

            var result = coordinator.execute(grant)
                    .orElseThrow();

            assertEquals(
                    grant.startedAt(),
                    result.finishedAt()
            );

            assertEquals(
                    java.time.Duration.ZERO,
                    result.elapsed()
            );

            assertTrue(
                    result.matchesGrant(grant)
            );
        }
    }
}
