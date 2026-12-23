package com.taskmesh.worker.execution;

import com.taskmesh.common.domain.JobPriority;
import com.taskmesh.common.domain.JobType;

import com.taskmesh.common.execution.*;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.*;

import static com.taskmesh.worker.execution
        .WorkerResultReportingClient.Disposition.*;

import static com.taskmesh.worker.execution
        .WorkerResultReportingClient.FailureReason.*;

class WorkerResultRetryProcessorTest {

    private static final Instant START =
            Instant.parse("2026-12-23T00:00:00Z");

    private final UUID instanceId =
            UUID.randomUUID();

    private final AtomicLong ticker =
            new AtomicLong();

    private WorkerResultRetryProcessor processor(
            WorkerPendingResults pending,
            Function<
                    WorkerExecutionResult,
                    WorkerResultReportingClient.Disposition
            > reporter,
            int maxBatch
    ) {

        return new WorkerResultRetryProcessor(
                pending,
                reporter,
                ticker::get,
                maxBatch
        );
    }

    private WorkerExecutionResult addReport(
            WorkerPendingResults pending,
            long attemptId
    ) {

        return addReport(
                pending,
                attemptId,
                CompletableFuture.completedFuture(null)
        );
    }

    private WorkerExecutionResult addReport(
            WorkerPendingResults pending,
            long attemptId,
            CompletableFuture<Void> physicalRelease
    ) {

        var grant = new WorkerExecutionGrant(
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

        var report = WorkerExecutionResult.fromGrant(
                UUID.randomUUID(),
                grant,
                START.plusSeconds(5),
                HandlerExecutionOutcome.success(
                        JobHandlerResult.success(
                                Map.of("completed", true)
                        )
                )
        );

        try (var reservation =
                     pending.tryReserve(grant)
                             .orElseThrow()) {

            reservation.complete(
                    report,
                    physicalRelease
            );
        }

        return report;
    }

    private void advance(long seconds) {

        ticker.addAndGet(
                Duration.ofSeconds(seconds).toNanos()
        );
    }

    private static WorkerResultReportingClient.ReportingException
    failure(
            WorkerResultReportingClient.FailureReason reason,
            int status
    ) {

        return new WorkerResultReportingClient
                .ReportingException(
                        reason,
                        status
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
    void shouldBackoffAndRetryOriginalReport() {

        var pending = new WorkerPendingResults(1);

        var report = addReport(pending, 21L);

        var calls = new AtomicInteger();

        var processor = processor(
                pending,
                submitted -> {

                    assertSame(report, submitted);

                    if (calls.incrementAndGet() == 1) {

                        throw failure(
                                RETRIES_EXHAUSTED,
                                503
                        );
                    }

                    return DURABLE_DUPLICATE;
                },
                8
        );

        assertEquals(1, processor.runPass());

        var state = processor.retryStates()
                .get(report.reportId());

        assertEquals(1, state.failures());

        assertFalse(state.quarantined());

        assertEquals(503, state.httpStatus());

        assertEquals(
                Duration.ofSeconds(1).toNanos(),
                state.nextAttemptNanos()
        );

        assertEquals(0, processor.runPass());

        assertEquals(1, calls.get());

        assertFalse(pending.isDrained());

        advance(1);

        assertEquals(1, processor.runPass());

        assertEquals(2, calls.get());

        assertTrue(pending.isDrained());

        assertTrue(
                processor.retryStates().isEmpty()
        );
    }

    @Test
    void shouldCapExponentialBackoffAtThirtySeconds() {

        var pending = new WorkerPendingResults(1);

        var report = addReport(pending, 21L);

        var processor = processor(
                pending,
                submitted -> {

                    throw failure(
                            RETRIES_EXHAUSTED,
                            503
                    );
                },
                8
        );

        long[] expected = {
                1, 2, 4, 8, 16, 30, 30, 30
        };

        for (int i = 0; i < expected.length; i++) {

            assertEquals(1, processor.runPass());

            var state = processor.retryStates()
                    .get(report.reportId());

            assertEquals(
                    i + 1,
                    state.failures()
            );

            assertEquals(
                    Duration.ofSeconds(
                            expected[i]
                    ).toNanos(),

                    state.nextAttemptNanos()
                            - ticker.get()
            );

            assertEquals(0, processor.runPass());

            advance(expected[i]);
        }

        assertEquals(
                1,
                pending.snapshot().pending()
        );

        assertEquals(
                0,
                processor.quarantinedCount()
        );
    }

    @Test
    void shouldQuarantinePermanentHttpRejections() {

        var pending = new WorkerPendingResults(1);

        var report = addReport(pending, 21L);

        var calls = new AtomicInteger();

        var processor = processor(
                pending,
                submitted -> {

                    calls.incrementAndGet();

                    throw failure(
                            HTTP_REJECTED,
                            409
                    );
                },
                8
        );

        assertEquals(1, processor.runPass());

        var state = processor.retryStates()
                .get(report.reportId());

        assertTrue(state.quarantined());

        assertEquals(409, state.httpStatus());

        assertEquals(
                "HTTP_REJECTED",
                state.reason()
        );

        advance(3600);

        assertEquals(0, processor.runPass());

        assertEquals(1, calls.get());

        assertEquals(
                1,
                processor.quarantinedCount()
        );

        assertSame(
                report,
                pending.pendingReports().getFirst()
        );

        assertEquals(
                0,
                pending.snapshot().available()
        );
    }

    @Test
    void shouldQuarantineInvalidAcknowledgementAndUnknownFailure() {

        var pending = new WorkerPendingResults(2);

        var first = addReport(pending, 21L);

        var second = addReport(pending, 22L);

        var processor = processor(
                pending,
                report -> {

                    if (report.attemptId() == 21L) {

                        throw failure(
                                INVALID_ACKNOWLEDGEMENT,
                                200
                        );
                    }

                    throw new IllegalStateException(
                            "Private failure detail"
                    );
                },
                8
        );

        assertEquals(2, processor.runPass());

        assertEquals(
                "INVALID_ACKNOWLEDGEMENT",
                processor.retryStates()
                        .get(first.reportId())
                        .reason()
        );

        assertEquals(
                "UNEXPECTED_REPORTING_FAILURE",
                processor.retryStates()
                        .get(second.reportId())
                        .reason()
        );

        assertEquals(
                2,
                processor.quarantinedCount()
        );

        assertEquals(
                2,
                pending.snapshot().pending()
        );

        advance(3600);

        assertEquals(0, processor.runPass());
    }

    @Test
    void shouldRetainInterruptedReportAndStopCurrentPass() {

        var pending = new WorkerPendingResults(2);

        var first = addReport(pending, 21L);

        addReport(pending, 22L);

        var processor = processor(
                pending,
                report -> {

                    throw failure(
                            INTERRUPTED,
                            0
                    );
                },
                8
        );

        try {

            assertEquals(1, processor.runPass());

            assertTrue(
                    Thread.currentThread().isInterrupted()
            );

            assertEquals(0, processor.runPass());

            assertEquals(
                    2,
                    pending.snapshot().pending()
            );

            assertEquals(
                    0,
                    pending.snapshot().inFlight()
            );

            assertFalse(
                    processor.retryStates()
                            .get(first.reportId())
                            .quarantined()
            );

        } finally {

            Thread.interrupted();
        }
    }

    @Test
    void shouldWaitForPhysicalReleaseAndVerifyReportIdentity() {

        var pending = new WorkerPendingResults(1);

        var release = new CompletableFuture<Void>();

        addReport(
                pending,
                21L,
                release
        );

        var calls = new AtomicInteger();

        var processor = processor(
                pending,
                report -> {

                    calls.incrementAndGet();

                    return DURABLY_RECEIVED;
                },
                8
        );

        assertEquals(0, processor.runPass());

        assertEquals(0, calls.get());

        release.complete(null);

        assertEquals(
                WorkerPendingResults.ReportAttempt.NOT_FOUND,

                pending.tryReport(
                        21L,
                        UUID.randomUUID(),
                        report -> fail(
                                "Unexpected report submitted"
                        )
                )
        );

        assertEquals(1, processor.runPass());

        assertEquals(1, calls.get());

        assertTrue(pending.isDrained());
    }

    @Test
    void shouldLimitBatchAndPrioritizeUnattemptedReports() {

        var pending = new WorkerPendingResults(4);

        for (long attempt = 21L; attempt <= 24L; attempt++) {

            addReport(pending, attempt);
        }

        var submitted = new ArrayList<Long>();

        var processor = processor(
                pending,
                report -> {

                    submitted.add(
                            report.attemptId()
                    );

                    throw failure(
                            RETRIES_EXHAUSTED,
                            503
                    );
                },
                2
        );

        assertEquals(2, processor.runPass());

        assertEquals(
                List.of(21L, 22L),
                submitted
        );

        advance(1);

        assertEquals(2, processor.runPass());

        assertEquals(
                List.of(
                        21L, 22L,
                        23L, 24L
                ),
                submitted
        );

        assertEquals(
                4,
                pending.snapshot().pending()
        );
    }

    @Test
    void shouldPreventOverlappingRetryPasses()
            throws Exception {

        var pending = new WorkerPendingResults(1);

        addReport(pending, 21L);

        var entered = new CountDownLatch(1);

        var release = new CountDownLatch(1);

        var calls = new AtomicInteger();

        var processor = processor(
                pending,
                report -> {

                    calls.incrementAndGet();

                    entered.countDown();

                    await(release);

                    return DURABLY_RECEIVED;
                },
                8
        );

        var first = new FutureTask<>(
                processor::runPass
        );

        Thread.ofVirtual().start(first);

        try {

            assertTrue(
                    entered.await(
                            5,
                            TimeUnit.SECONDS
                    )
            );

            assertTrue(processor.isProcessing());

            assertEquals(0, processor.runPass());

            assertEquals(1, calls.get());

        } finally {

            release.countDown();
        }

        assertEquals(
                1,
                first.get(
                        5,
                        TimeUnit.SECONDS
                )
        );

        assertFalse(processor.isProcessing());

        assertTrue(pending.isDrained());
    }

    @Test
    void shouldPruneRetryStateAfterExternalAcknowledgement() {

        var pending = new WorkerPendingResults(1);

        addReport(pending, 21L);

        var processor = processor(
                pending,
                report -> {

                    throw failure(
                            RETRIES_EXHAUSTED,
                            503
                    );
                },
                8
        );

        processor.runPass();

        assertEquals(
                1,
                processor.retryStates().size()
        );

        assertEquals(
                WorkerPendingResults.ReportAttempt.ACKNOWLEDGED,

                pending.tryReport(
                        21L,
                        report -> DURABLE_DUPLICATE
                )
        );

        assertEquals(0, processor.runPass());

        assertTrue(
                processor.retryStates().isEmpty()
        );

        assertTrue(pending.isDrained());
    }

    @Test
    void shouldAutomaticallyReportAndStopRetryRuntime()
            throws Exception {

        var pending = new WorkerPendingResults(1);

        addReport(pending, 21L);

        var reported = new CountDownLatch(1);

        var calls = new AtomicInteger();

        var processor = processor(
                pending,
                report -> {

                    calls.incrementAndGet();

                    reported.countDown();

                    return DURABLY_RECEIVED;
                },
                8
        );

        try (var runtime =
                     new WorkerResultRetryRuntime(
                             processor,
                             Duration.ofMillis(20)
                     )) {

            assertFalse(runtime.isRunning());

            runtime.start();

            runtime.start();

            assertTrue(runtime.isRunning());

            assertTrue(
                    reported.await(
                            5,
                            TimeUnit.SECONDS
                    )
            );

            assertTrue(
                    runtime.stop(
                            Duration.ofSeconds(5)
                    )
            );

            assertFalse(runtime.isRunning());

            assertTrue(pending.isDrained());

            assertEquals(1, calls.get());

            assertThrows(
                    IllegalStateException.class,
                    runtime::start
            );
        }
    }
}
