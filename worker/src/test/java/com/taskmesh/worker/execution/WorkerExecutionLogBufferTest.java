package com.taskmesh.worker.execution;

import com.taskmesh.common.domain.*;

import com.taskmesh.common.execution.*;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;

class WorkerExecutionLogBufferTest {

    private static final Instant START =
            Instant.parse("2026-12-27T12:00:00Z");

    private final UUID instanceId =
            UUID.randomUUID();

    private WorkerExecutionGrant grant(long attemptId) {

        return grant(
                UUID.randomUUID(),
                attemptId,
                1
        );
    }

    private WorkerExecutionGrant grant(

            UUID executionId,

            long attemptId,

            int attemptNumber

    ) {

        return new WorkerExecutionGrant(

                UUID.randomUUID(),

                executionId,

                15L,

                attemptId,

                attemptNumber,

                "worker-1",

                instanceId,

                attemptId + 100,

                4L,

                JobType.SIMULATION,

                JobPriority.NORMAL,

                Map.of(
                        "input",
                        "private-grant-fixture"
                ),

                60,

                START,

                START.plusSeconds(60)
        );
    }

    private WorkerExecutionResult result(

            WorkerExecutionGrant grant,

            HandlerExecutionOutcome outcome

    ) {

        return WorkerExecutionResult.fromGrant(

                UUID.randomUUID(),

                grant,

                START.plusSeconds(2),

                outcome
        );
    }

    private WorkerExecutionResult success(
            WorkerExecutionGrant grant
    ) {

        return result(

                grant,

                HandlerExecutionOutcome.success(

                        JobHandlerResult.success(

                                Map.of(
                                        "output",
                                        "private-result-fixture"
                                )
                        )
                )
        );
    }

    @Test
    void shouldCollectImmutableBatchWithExactGrantIdentity() {

        var buffer = new WorkerExecutionLogBuffer(2);

        var grant = grant(42);

        assertTrue(buffer.offer(grant, success(grant)));

        var batch = buffer.peek().orElseThrow();

        assertNotNull(batch.batchId());

        assertEquals(
                grant.assignmentEventId(),
                batch.assignmentEventId()
        );

        assertEquals(grant.executionId(), batch.executionId());
        assertEquals(grant.jobId(), batch.jobId());
        assertEquals(grant.attemptId(), batch.attemptId());

        assertEquals(
                grant.attemptNumber(),
                batch.attemptNumber()
        );

        assertEquals(grant.workerId(), batch.workerId());

        assertEquals(
                grant.workerInstanceId(),
                batch.workerInstanceId()
        );

        assertEquals(
                grant.fencingToken(),
                batch.fencingToken()
        );

        assertEquals(
                grant.executionVersion(),
                batch.executionVersion()
        );

        assertEquals(2, batch.logs().size());

        for (var log : batch.logs()) {

            assertEquals(
                    ExecutionEngine.DISTRIBUTED,
                    log.engine()
            );

            assertEquals(grant.executionId(), log.executionId());

            assertEquals(
                    grant.executionId(),
                    log.correlationId()
            );

            assertEquals(grant.attemptId(), log.attemptId());

            assertEquals(
                    grant.attemptNumber(),
                    log.attemptNumber()
            );
        }

        assertEquals(
                "ATTEMPT_STARTED",
                batch.logs().get(0).context().get("event")
        );

        assertEquals(
                "ATTEMPT_OUTCOME_READY",
                batch.logs().get(1).context().get("event")
        );

        assertEquals(
                "SUCCEEDED",
                batch.logs().get(1).context().get("reportedOutcome")
        );

        assertNotEquals(

                batch.logs().get(0).logId(),

                batch.logs().get(1).logId()
        );

        assertEquals(
                START,
                batch.logs().get(0).loggedAt()
        );

        assertEquals(
                START.plusSeconds(2),
                batch.logs().get(1).loggedAt()
        );

        assertThrows(

                UnsupportedOperationException.class,

                () -> batch.logs().clear()
        );

        assertFalse(
                batch.toString().contains("private-grant-fixture")
        );

        assertFalse(
                batch.toString().contains("private-result-fixture")
        );
    }

    @Test
    void shouldUseCorrectSeverityWithoutRetainingRawFailureMessage() {

        for (var code : new JobHandlerException.Code[]{

                JobHandlerException.Code.PERMANENT_FAILURE,

                JobHandlerException.Code.TIMED_OUT,

                JobHandlerException.Code.CANCELLED
        }) {

            var buffer = new WorkerExecutionLogBuffer(1);

            var grant = grant(42);

            var result = result(

                    grant,

                    HandlerExecutionOutcome.failure(

                            code,

                            "private-error-fixture"
                    )
            );

            assertTrue(buffer.offer(grant, result));

            var batch = buffer.peek().orElseThrow();

            var finished = batch.logs().get(1);

            assertEquals(

                    code == JobHandlerException.Code.PERMANENT_FAILURE

                            ? LogLevel.ERROR

                            : LogLevel.WARN,

                    finished.level()
            );

            assertEquals(
                    code.name(),
                    finished.context().get("errorCode")
            );

            assertFalse(
                    batch.toString().contains("private-error-fixture")
            );
        }
    }

    @Test
    void shouldKeepStableBatchAndLogIdsUntilAcknowledged() {

        var buffer = new WorkerExecutionLogBuffer(1);

        var grant = grant(42);

        assertTrue(buffer.offer(grant, success(grant)));

        var first = buffer.peek().orElseThrow();

        for (int i = 0; i < 5; i++) {

            assertSame(
                    first,
                    buffer.peek().orElseThrow()
            );
        }

        assertFalse(
                buffer.acknowledge(UUID.randomUUID())
        );

        assertSame(
                first,
                buffer.peek().orElseThrow()
        );

        assertTrue(
                buffer.acknowledge(first.batchId())
        );

        assertFalse(
                buffer.acknowledge(first.batchId())
        );

        assertTrue(buffer.peek().isEmpty());

        assertTrue(buffer.snapshot().empty());
    }

    @Test
    void shouldRejectOverflowWithoutEvictingPendingBatches() {

        var buffer = new WorkerExecutionLogBuffer(2);

        var first = grant(1);
        var second = grant(2);
        var third = grant(3);

        assertTrue(buffer.offer(first, success(first)));

        var head = buffer.peek().orElseThrow();

        assertTrue(buffer.offer(second, success(second)));

        assertFalse(buffer.offer(third, success(third)));

        assertEquals(2, buffer.snapshot().pendingBatches());

        assertEquals(0, buffer.snapshot().available());

        assertEquals(1L, buffer.snapshot().droppedBatches());

        assertSame(head, buffer.peek().orElseThrow());

        assertTrue(buffer.acknowledge(head.batchId()));

        assertEquals(
                second.attemptId(),
                buffer.peek().orElseThrow().attemptId()
        );

        assertTrue(buffer.offer(third, success(third)));

        assertEquals(2, buffer.snapshot().pendingBatches());
    }

    @Test
    void shouldRejectResultFromDifferentExecutionGrant() {

        var buffer = new WorkerExecutionLogBuffer(2);

        var first = grant(1);

        var second = grant(2);

        assertThrows(

                IllegalArgumentException.class,

                () -> buffer.offer(first, success(second))
        );

        assertTrue(buffer.snapshot().empty());

        assertEquals(0L, buffer.snapshot().droppedBatches());
    }

    @Test
    void shouldPreserveExecutionCorrelationAcrossRetryAttempts() {

        var buffer = new WorkerExecutionLogBuffer(2);

        UUID executionId = UUID.randomUUID();

        var first = grant(executionId, 1, 1);

        var second = grant(executionId, 2, 2);

        assertTrue(buffer.offer(first, success(first)));

        assertTrue(buffer.offer(second, success(second)));

        var initial = buffer.peek().orElseThrow();

        assertTrue(buffer.acknowledge(initial.batchId()));

        var retry = buffer.peek().orElseThrow();

        assertEquals(1, initial.attemptNumber());

        assertEquals(2, retry.attemptNumber());

        assertNotEquals(initial.attemptId(), retry.attemptId());

        assertEquals(

                initial.logs().get(0).correlationId(),

                retry.logs().get(0).correlationId()
        );

        assertNotEquals(

                initial.logs().get(0).logId(),

                retry.logs().get(0).logId()
        );
    }

    @Test
    void shouldEnforceBufferCapacityUnderConcurrentCollection() {

        var buffer = new WorkerExecutionLogBuffer(8);

        long accepted = IntStream.rangeClosed(1, 32)

                .parallel()

                .filter(index -> {

                    var grant = grant(index);

                    return buffer.offer(grant, success(grant));
                })

                .count();

        assertEquals(8L, accepted);

        assertEquals(8, buffer.snapshot().pendingBatches());

        assertEquals(24L, buffer.snapshot().droppedBatches());

        var seen = new java.util.HashSet<UUID>();

        for (int i = 0; i < 8; i++) {

            var batch = buffer.peek().orElseThrow();

            assertTrue(seen.add(batch.batchId()));

            assertTrue(buffer.acknowledge(batch.batchId()));
        }

        assertTrue(buffer.snapshot().empty());
    }

    @Test
    void shouldEnforceValidCapacityBoundaries() {

        for (int invalid : new int[]{-1, 0, 257}) {

            assertThrows(

                    IllegalArgumentException.class,

                    () -> new WorkerExecutionLogBuffer(invalid)
            );
        }

        assertEquals(

                1,

                new WorkerExecutionLogBuffer(1)
                        .snapshot().available()
        );

        assertEquals(

                256,

                new WorkerExecutionLogBuffer(256)
                        .snapshot().available()
        );
    }

    @Test
    void shouldUseSameCanonicalLogIdsAsBackendReceipt() {

        var buffer = new WorkerExecutionLogBuffer(2);

        var grant = grant(42);

        assertTrue(buffer.offer(grant, success(grant)));

        var batch = buffer.peek().orElseThrow();

        var receipt = batch.receipt();

        assertEquals(batch.batchId(), receipt.batchId());

        assertEquals(
                batch.logs().get(0).logId(),
                receipt.logId(
                        WorkerExecutionLogReceipt.Event.ATTEMPT_STARTED
                )
        );

        assertEquals(
                batch.logs().get(1).logId(),
                receipt.logId(
                        WorkerExecutionLogReceipt.Event.ATTEMPT_OUTCOME_READY
                )
        );

        assertTrue(buffer.acknowledge(batch.batchId()));

        assertTrue(buffer.offer(grant, success(grant)));

        var repeated = buffer.peek().orElseThrow();

        assertNotEquals(
                batch.batchId(),
                repeated.batchId()
        );

        assertEquals(
                batch.logs().get(0).logId(),
                repeated.logs().get(0).logId()
        );

        assertEquals(
                batch.logs().get(1).logId(),
                repeated.logs().get(1).logId()
        );
    }

    @Test
    void shouldRetainIdenticalReceiptUntilDeliveryAcknowledgment() {

        var buffer = new WorkerExecutionLogBuffer(2);

        var grant = grant(42);

        assertTrue(buffer.offer(grant, success(grant)));

        var receipt = buffer.peek().orElseThrow().receipt();

        var observed =
                new java.util.ArrayList<WorkerExecutionLogReceipt>();

        var processor = new WorkerExecutionLogRetryProcessor(

                buffer,

                request -> {

                    observed.add(request);

                    return observed.size() == 1

                            ? WorkerExecutionLogHttpClient.Delivery.RETRY

                            : WorkerExecutionLogHttpClient.Delivery
                                    .ACKNOWLEDGED;
                },

                3
        );

        assertEquals(
                WorkerExecutionLogRetryProcessor.TickResult.RETAINED,
                processor.tick()
        );

        assertEquals(1, buffer.snapshot().pendingBatches());

        assertEquals(
                WorkerExecutionLogRetryProcessor.TickResult.ACKNOWLEDGED,
                processor.tick()
        );

        assertEquals(
                java.util.List.of(receipt, receipt),
                observed
        );

        assertTrue(buffer.snapshot().empty());

        assertEquals(0L, buffer.snapshot().droppedBatches());

        assertEquals(
                WorkerExecutionLogRetryProcessor.TickResult.IDLE,
                processor.tick()
        );
    }

    @Test
    void shouldDiscardOnlyExhaustedHeadAndResetRetryBudget() {

        var buffer = new WorkerExecutionLogBuffer(2);

        var first = grant(1);

        var second = grant(2);

        assertTrue(buffer.offer(first, success(first)));

        assertTrue(buffer.offer(second, success(second)));

        var processor = new WorkerExecutionLogRetryProcessor(

                buffer,

                request -> {

                    throw new IllegalStateException(
                            "Controlled transport outage"
                    );
                },

                2
        );

        assertEquals(
                WorkerExecutionLogRetryProcessor.TickResult.RETAINED,
                processor.tick()
        );

        assertEquals(
                WorkerExecutionLogRetryProcessor.TickResult.DISCARDED,
                processor.tick()
        );

        assertEquals(
                second.attemptId(),
                buffer.peek().orElseThrow().attemptId()
        );

        assertEquals(1L, buffer.snapshot().droppedBatches());

        assertEquals(
                WorkerExecutionLogRetryProcessor.TickResult.RETAINED,
                processor.tick()
        );

        assertEquals(
                WorkerExecutionLogRetryProcessor.TickResult.DISCARDED,
                processor.tick()
        );

        assertTrue(buffer.snapshot().empty());

        assertEquals(2L, buffer.snapshot().droppedBatches());
    }

    @Test
    void shouldDiscardPermanentRejectionWithoutAcknowledgingNextBatch() {

        var buffer = new WorkerExecutionLogBuffer(2);

        var first = grant(1);

        var second = grant(2);

        assertTrue(buffer.offer(first, success(first)));

        assertTrue(buffer.offer(second, success(second)));

        var rejected = buffer.peek().orElseThrow();

        var processor = new WorkerExecutionLogRetryProcessor(

                buffer,

                request -> WorkerExecutionLogHttpClient
                        .Delivery.REJECTED,

                10
        );

        assertEquals(
                WorkerExecutionLogRetryProcessor.TickResult.DISCARDED,
                processor.tick()
        );

        assertEquals(
                second.attemptId(),
                buffer.peek().orElseThrow().attemptId()
        );

        assertFalse(
                buffer.acknowledge(rejected.batchId())
        );

        assertEquals(1L, buffer.snapshot().droppedBatches());

        assertEquals(1, buffer.snapshot().pendingBatches());
    }

    @Test
    void shouldDeliverPendingBatchThroughScheduledRuntime()
            throws Exception {

        var buffer = new WorkerExecutionLogBuffer(2);

        var grant = grant(42);

        assertTrue(buffer.offer(grant, success(grant)));

        var receipt = buffer.peek().orElseThrow().receipt();

        var client = org.mockito.Mockito.mock(
                WorkerExecutionLogHttpClient.class
        );

        var delivered = new java.util.concurrent.CountDownLatch(1);

        var calls = new java.util.concurrent.atomic.AtomicInteger();

        org.mockito.Mockito.when(client.deliver(receipt))
                .thenAnswer(invocation -> {

                    if (calls.incrementAndGet() == 1) {

                        return WorkerExecutionLogHttpClient
                                .Delivery.RETRY;
                    }

                    delivered.countDown();

                    return WorkerExecutionLogHttpClient
                            .Delivery.ACKNOWLEDGED;
                });

        try (var runtime = new WorkerExecutionLogRuntime(

                buffer,

                client,

                3,

                java.time.Duration.ofMillis(100)

        )) {

            runtime.start();
            runtime.start();

            assertTrue(runtime.isRunning());

            assertTrue(
                    delivered.await(
                            5,
                            java.util.concurrent.TimeUnit.SECONDS
                    )
            );

            long deadline = System.nanoTime()
                    + java.time.Duration.ofSeconds(3).toNanos();

            while (!runtime.isDrained()
                    && System.nanoTime() < deadline) {

                Thread.sleep(10);
            }

            assertTrue(runtime.isDrained());

            assertEquals(2, calls.get());

            assertEquals(
                    0L,
                    buffer.snapshot().droppedBatches()
            );
        }

        org.mockito.Mockito.verify(client).close();
    }

    @Test
    void shouldRetainInterruptedDiagnosticDeliveryWithoutUsingBudget() {

        var buffer = new WorkerExecutionLogBuffer(1);

        var grant = grant(42);

        assertTrue(buffer.offer(grant, success(grant)));

        var processor = new WorkerExecutionLogRetryProcessor(

                buffer,

                receipt -> {

                    Thread.currentThread().interrupt();

                    return WorkerExecutionLogHttpClient
                            .Delivery.RETRY;
                },

                1
        );

        try {

            assertEquals(

                    WorkerExecutionLogRetryProcessor
                            .TickResult.RETAINED,

                    processor.tick()
            );

            assertTrue(Thread.currentThread().isInterrupted());

            assertEquals(1, buffer.snapshot().pendingBatches());

            assertEquals(0L, buffer.snapshot().droppedBatches());

        } finally {

            Thread.interrupted();
        }
    }

    @Test
    void shouldTreatNullDiagnosticDeliveryAsRetryable() {
        var buffer = new WorkerExecutionLogBuffer(1);

        var grant = grant(42);

        assertTrue(buffer.offer(grant, success(grant)));

        var receipt = buffer.peek().orElseThrow().receipt();

        var processor = new WorkerExecutionLogRetryProcessor(
                buffer,
                ignored -> null,
                2
        );

        assertEquals(
                WorkerExecutionLogRetryProcessor.TickResult.RETAINED,
                processor.tick()
        );

        assertEquals(
                receipt,
                buffer.peek().orElseThrow().receipt()
        );

        assertEquals(
                WorkerExecutionLogRetryProcessor.TickResult.DISCARDED,
                processor.tick()
        );

        assertTrue(buffer.snapshot().empty());
        assertEquals(1L, buffer.snapshot().droppedBatches());
    }

    @Test
    void shouldAvoidTransportCallWhenAlreadyInterrupted() {
        var buffer = new WorkerExecutionLogBuffer(1);

        var grant = grant(42);

        assertTrue(buffer.offer(grant, success(grant)));

        var calls = new java.util.concurrent.atomic.AtomicInteger();

        var processor = new WorkerExecutionLogRetryProcessor(
                buffer,
                receipt -> {
                    calls.incrementAndGet();

                    return WorkerExecutionLogHttpClient.Delivery
                            .ACKNOWLEDGED;
                },
                1
        );

        Thread.currentThread().interrupt();

        try {
            assertEquals(
                    WorkerExecutionLogRetryProcessor.TickResult.RETAINED,
                    processor.tick()
            );

            assertTrue(Thread.currentThread().isInterrupted());
            assertEquals(0, calls.get());
            assertEquals(1, buffer.snapshot().pendingBatches());

        } finally {
            Thread.interrupted();
        }

        assertEquals(
                WorkerExecutionLogRetryProcessor.TickResult.ACKNOWLEDGED,
                processor.tick()
        );

        assertEquals(1, calls.get());
        assertTrue(buffer.snapshot().empty());
    }

    @Test
    void shouldAvoidDiagnosticDeliveryWhenBufferIsEmpty() {
        var buffer = new WorkerExecutionLogBuffer(1);

        var processor = new WorkerExecutionLogRetryProcessor(
                buffer,
                receipt -> {
                    fail("Empty buffer must not invoke transport");

                    return WorkerExecutionLogHttpClient.Delivery.RETRY;
                },
                1
        );

        assertEquals(
                WorkerExecutionLogRetryProcessor.TickResult.IDLE,
                processor.tick()
        );

        assertEquals(0L, buffer.snapshot().droppedBatches());
    }
}
