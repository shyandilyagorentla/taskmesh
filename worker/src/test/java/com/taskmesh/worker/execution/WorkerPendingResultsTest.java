package com.taskmesh.worker.execution;

import com.taskmesh.common.domain.JobPriority;
import com.taskmesh.common.domain.JobType;

import com.taskmesh.common.execution.HandlerExecutionOutcome;
import com.taskmesh.common.execution.JobHandlerResult;
import com.taskmesh.common.execution.WorkerExecutionGrant;
import com.taskmesh.common.execution.WorkerExecutionResult;

import org.junit.jupiter.api.Test;

import java.time.Instant;

import java.util.Map;
import java.util.UUID;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

import static com.taskmesh.worker.execution.WorkerPendingResults.ReportAttempt.*;

import static com.taskmesh.worker.execution.WorkerResultReportingClient.Disposition.*;

class WorkerPendingResultsTest {

    private static final Instant START =
            Instant.parse("2026-12-23T00:00:00Z");

    private final UUID instanceId =
            UUID.randomUUID();

    private WorkerExecutionGrant grant(long attemptId) {

        return new WorkerExecutionGrant(
                UUID.randomUUID(),
                UUID.randomUUID(),
                15L,
                attemptId,
                1,
                "worker-1",
                instanceId,
                100L,
                4L,
                JobType.SIMULATION,
                JobPriority.NORMAL,
                Map.of("durationMs", 0),
                60,
                START,
                START.plusSeconds(30)
        );
    }

    private WorkerExecutionResult report(
            WorkerExecutionGrant grant
    ) {

        return report(
                grant,
                UUID.randomUUID()
        );
    }

    private WorkerExecutionResult report(
            WorkerExecutionGrant grant,
            UUID reportId
    ) {

        return WorkerExecutionResult.fromGrant(
                reportId,
                grant,
                START.plusSeconds(5),
                HandlerExecutionOutcome.success(
                        JobHandlerResult.success(
                                Map.of("completed", true)
                        )
                )
        );
    }

    private static void await(CountDownLatch latch) {

        try {

            assertTrue(
                    latch.await(
                            5,
                            TimeUnit.SECONDS
                    )
            );

        } catch (InterruptedException exception) {

            Thread.currentThread().interrupt();

            throw new IllegalStateException(
                    "Test interrupted"
            );
        }
    }

    @Test
    void shouldValidateAndEnforceBufferCapacity() {

        assertThrows(
                IllegalArgumentException.class,
                () -> new WorkerPendingResults(0)
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> new WorkerPendingResults(1025)
        );

        var buffer = new WorkerPendingResults(2);

        var first = grant(21L);

        var second = grant(22L);

        try (
                var firstSlot =
                        buffer.tryReserve(first)
                                .orElseThrow();

                var secondSlot =
                        buffer.tryReserve(second)
                                .orElseThrow()
        ) {

            assertTrue(
                    buffer.tryReserve(
                            grant(23L)
                    ).isEmpty()
            );

            var snapshot = buffer.snapshot();

            assertEquals(2, snapshot.occupied());

            assertEquals(2, snapshot.reserved());

            assertEquals(0, snapshot.available());

            assertEquals(0, snapshot.pending());

            assertFalse(snapshot.drained());
        }

        assertTrue(buffer.isDrained());

        assertEquals(
                2,
                buffer.snapshot().available()
        );
    }

    @Test
    void shouldPreventDuplicateAttemptReservations() {

        var buffer = new WorkerPendingResults(4);

        var grant = grant(21L);

        try (var reservation =
                     buffer.tryReserve(grant)
                             .orElseThrow()) {

            assertTrue(
                    buffer.tryReserve(grant)
                            .isEmpty()
            );

            assertTrue(
                    buffer.tryReserve(
                            grant(21L)
                    ).isEmpty()
            );

            assertEquals(
                    1,
                    buffer.snapshot().occupied()
            );
        }

        assertTrue(buffer.isDrained());
    }

    @Test
    void shouldPreserveCompletedResultAfterReservationCloses() {

        var buffer = new WorkerPendingResults(1);

        var grant = grant(21L);

        var report = report(grant);

        try (var reservation =
                     buffer.tryReserve(grant)
                             .orElseThrow()) {

            reservation.complete(report);
        }

        assertEquals(
                1,
                buffer.snapshot().pending()
        );

        assertEquals(
                0,
                buffer.snapshot().reserved()
        );

        assertSame(
                report,
                buffer.pendingReports().getFirst()
        );

        assertThrows(
                UnsupportedOperationException.class,
                () -> buffer.pendingReports().clear()
        );

        assertFalse(buffer.isDrained());

        assertTrue(
                buffer.tryReserve(
                        grant(22L)
                ).isEmpty()
        );
    }

    @Test
    void shouldRejectMismatchedResultAndRepeatedCompletion() {

        var buffer = new WorkerPendingResults(1);

        var grant = grant(21L);

        try (var reservation =
                     buffer.tryReserve(grant)
                             .orElseThrow()) {

            assertThrows(
                    IllegalArgumentException.class,

                    () -> reservation.complete(
                            report(grant(22L))
                    )
            );

            assertEquals(
                    1,
                    buffer.snapshot().reserved()
            );

            var correct = report(grant);

            reservation.complete(correct);

            assertThrows(
                    IllegalStateException.class,

                    () -> reservation.complete(correct)
            );

            assertSame(
                    correct,
                    buffer.pendingReports().getFirst()
            );
        }
    }

    @Test
    void shouldRejectDuplicateReportIdentityAcrossAttempts() {

        var buffer = new WorkerPendingResults(2);

        var first = grant(21L);

        var second = grant(22L);

        UUID reportId = UUID.randomUUID();

        try (
                var firstSlot =
                        buffer.tryReserve(first)
                                .orElseThrow();

                var secondSlot =
                        buffer.tryReserve(second)
                                .orElseThrow()
        ) {

            firstSlot.complete(
                    report(first, reportId)
            );

            assertThrows(
                    IllegalArgumentException.class,

                    () -> secondSlot.complete(
                            report(second, reportId)
                    )
            );

            assertEquals(
                    1,
                    buffer.snapshot().pending()
            );

            assertEquals(
                    1,
                    buffer.snapshot().reserved()
            );

            secondSlot.complete(
                    report(second)
            );

            assertEquals(
                    2,
                    buffer.snapshot().pending()
            );
        }
    }

    @Test
    void shouldReleaseStorageAfterEitherDurableAcknowledgement() {

        var buffer = new WorkerPendingResults(2);

        var first = grant(21L);

        var second = grant(22L);

        try (
                var firstSlot =
                        buffer.tryReserve(first)
                                .orElseThrow();

                var secondSlot =
                        buffer.tryReserve(second)
                                .orElseThrow()
        ) {

            firstSlot.complete(report(first));

            secondSlot.complete(report(second));

            assertEquals(
                    ACKNOWLEDGED,

                    buffer.tryReport(
                            21L,
                            result -> DURABLY_RECEIVED
                    )
            );

            assertEquals(
                    1,
                    buffer.snapshot().pending()
            );

            assertEquals(
                    ACKNOWLEDGED,

                    buffer.tryReport(
                            22L,
                            result -> DURABLE_DUPLICATE
                    )
            );

            assertTrue(buffer.isDrained());

            assertEquals(
                    NOT_FOUND,

                    buffer.tryReport(
                            21L,
                            result -> fail(
                                    "Report already acknowledged"
                            )
                    )
            );
        }
    }

    @Test
    void shouldRetainOriginalResultAfterReportingFailure() {

        var buffer = new WorkerPendingResults(1);

        var grant = grant(21L);

        var report = report(grant);

        try (var reservation =
                     buffer.tryReserve(grant)
                             .orElseThrow()) {

            reservation.complete(report);

            var failure = assertThrows(
                    WorkerResultReportingClient
                            .ReportingException.class,

                    () -> buffer.tryReport(
                            21L,
                            result -> {

                                assertSame(report, result);

                                throw new WorkerResultReportingClient
                                        .ReportingException(
                                                WorkerResultReportingClient
                                                        .FailureReason.RETRIES_EXHAUSTED,
                                                503
                                        );
                            }
                    )
            );

            assertEquals(
                    503,
                    failure.httpStatus()
            );

            assertEquals(
                    1,
                    buffer.snapshot().pending()
            );

            assertEquals(
                    0,
                    buffer.snapshot().inFlight()
            );

            assertSame(
                    report,
                    buffer.pendingReports().getFirst()
            );

            assertEquals(
                    ACKNOWLEDGED,

                    buffer.tryReport(
                            21L,
                            result -> {

                                assertSame(report, result);

                                return DURABLE_DUPLICATE;
                            }
                    )
            );

            assertTrue(buffer.isDrained());
        }
    }

    @Test
    void shouldRetainResultWhenAcknowledgementIsMissing() {

        var buffer = new WorkerPendingResults(1);

        var grant = grant(21L);

        try (var reservation =
                     buffer.tryReserve(grant)
                             .orElseThrow()) {

            reservation.complete(report(grant));

            assertThrows(
                    IllegalStateException.class,

                    () -> buffer.tryReport(
                            21L,
                            result -> null
                    )
            );

            assertEquals(
                    1,
                    buffer.snapshot().pending()
            );

            assertEquals(
                    0,
                    buffer.snapshot().inFlight()
            );

            assertFalse(buffer.isDrained());
        }
    }

    @Test
    void shouldPreventConcurrentSubmissionOfSameResult()
            throws Exception {

        var buffer = new WorkerPendingResults(2);

        var grant = grant(21L);

        var entered = new CountDownLatch(1);

        var release = new CountDownLatch(1);

        var calls = new AtomicInteger();

        try (var reservation =
                     buffer.tryReserve(grant)
                             .orElseThrow()) {

            reservation.complete(report(grant));

            var submission = new FutureTask<>(() ->
                    buffer.tryReport(
                            21L,
                            result -> {

                                calls.incrementAndGet();

                                entered.countDown();

                                await(release);

                                return DURABLY_RECEIVED;
                            }
                    )
            );

            Thread.ofVirtual().start(submission);

            try {

                assertTrue(
                        entered.await(
                                5,
                                TimeUnit.SECONDS
                        )
                );

                assertEquals(
                        1,
                        buffer.snapshot().inFlight()
                );

                assertEquals(
                        1,
                        buffer.snapshot().pending()
                );

                assertEquals(
                        IN_FLIGHT,

                        buffer.tryReport(
                                21L,
                                result -> {

                                    calls.incrementAndGet();

                                    return DURABLE_DUPLICATE;
                                }
                        )
                );

                // Other reservations remain accessible
                // while reporting performs network I/O.
                try (var other =
                             buffer.tryReserve(
                                     grant(22L)
                             ).orElseThrow()) {

                    assertEquals(
                            NOT_READY,

                            buffer.tryReport(
                                    22L,
                                    result -> fail(
                                            "Result not yet produced"
                                    )
                            )
                    );
                }

                assertEquals(1, calls.get());

            } finally {

                release.countDown();
            }

            assertEquals(
                    ACKNOWLEDGED,

                    submission.get(
                            5,
                            TimeUnit.SECONDS
                    )
            );

            assertTrue(buffer.isDrained());
        }
    }

    @Test
    void shouldStopAdmissionAndDrainExistingReservations() {

        var buffer = new WorkerPendingResults(2);

        var first = grant(21L);

        var second = grant(22L);

        try (
                var firstSlot =
                        buffer.tryReserve(first)
                                .orElseThrow();

                var secondSlot =
                        buffer.tryReserve(second)
                                .orElseThrow()
        ) {

            buffer.stopAdmission();

            buffer.stopAdmission();

            assertFalse(
                    buffer.snapshot().accepting()
            );

            assertEquals(
                    0,
                    buffer.snapshot().available()
            );

            assertTrue(
                    buffer.tryReserve(
                            grant(23L)
                    ).isEmpty()
            );

            // Existing work may still complete.
            firstSlot.complete(report(first));

            // Unused reservations may still close.
            secondSlot.close();

            secondSlot.close();

            assertThrows(
                    IllegalStateException.class,

                    () -> secondSlot.complete(
                            report(second)
                    )
            );

            assertFalse(buffer.isDrained());

            assertEquals(
                    ACKNOWLEDGED,

                    buffer.tryReport(
                            21L,
                            result -> DURABLY_RECEIVED
                    )
            );

            assertTrue(buffer.isDrained());

            assertTrue(
                    buffer.snapshot().drained()
            );

            assertFalse(
                    buffer.snapshot().accepting()
            );
        }
    }
}
