package com.taskmesh.backend.execution;

import com.taskmesh.common.execution.HandlerExecutionOutcome;

import com.taskmesh.common.domain.*;
import com.taskmesh.common.execution.*;

import org.junit.jupiter.api.Test;

import java.time.Instant;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class LocalExecutionProcessorTest {

    private JobHandlerRegistry registry(
            AtomicInteger invocations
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

                invocations.incrementAndGet();

                return JobHandlerResult.success(
                        Map.of("processed", true)
                );
            }
        };

        return new JobHandlerRegistry(
                List.of(handler)
        );
    }

    private ExecutionLifecycleService.ClaimedExecution claim() {

        return new ExecutionLifecycleService.ClaimedExecution(
                1L,
                UUID.randomUUID(),
                10L,
                JobType.SIMULATION,
                JobPriority.NORMAL,
                Map.of(),
                30,
                1,
                2,
                15,
                Instant.now(),
                2L
        );
    }

    @Test
    void shouldNotClaimExecutionsWithoutHandlerCapacity() {

        var queue = mock(ExecutionQueueService.class);

        var outcomes =
                mock(ExecutionOutcomeService.class);

        try (
                var executor = new LocalHandlerExecutor(
                        registry(new AtomicInteger()),
                        1
                );

                var reservation =
                        executor.tryReserve().orElseThrow()
        ) {

            var processor = new LocalExecutionProcessor(
                    queue,
                    executor,
                    outcomes
            );

            assertEquals(
                    LocalExecutionProcessor.Result.NO_CAPACITY,
                    processor.processNext(25)
            );

            verifyNoInteractions(queue, outcomes);
        }
    }

    @Test
    void shouldRetryOutcomePersistenceWithoutReexecutingHandler() {

        AtomicInteger invocations =
                new AtomicInteger();

        var queue = mock(ExecutionQueueService.class);

        var outcomes =
                mock(ExecutionOutcomeService.class);

        var claim = claim();

        when(queue.claimNext(
                any(Instant.class),
                eq(25)
        )).thenReturn(Optional.of(claim));

        when(outcomes.complete(
                eq(claim),
                any(HandlerExecutionOutcome.class),
                any(Instant.class)
        ))
                .thenThrow(new IllegalStateException(
                        "Controlled persistence failure"
                ))
                .thenReturn(
                        ExecutionOutcomeService.Result.APPLIED
                );

        try (var executor = new LocalHandlerExecutor(
                registry(invocations),
                1
        )) {

            var processor = new LocalExecutionProcessor(
                    queue,
                    executor,
                    outcomes
            );

            assertEquals(
                    LocalExecutionProcessor.Result
                            .PERSISTENCE_PENDING,
                    processor.processNext(25)
            );

            assertEquals(
                    1,
                    invocations.get()
            );

            assertEquals(
                    LocalExecutionProcessor.Result.APPLIED,
                    processor.processNext(25)
            );

            assertEquals(
                    1,
                    invocations.get()
            );

            verify(queue, times(1))
                    .claimNext(
                            any(Instant.class),
                            eq(25)
                    );

            verify(outcomes, times(2))
                    .complete(
                            eq(claim),
                            any(HandlerExecutionOutcome.class),
                            any(Instant.class)
                    );
        }
    }

    @Test
    void shouldPreserveExecutionOutcomeWhenBothDiagnosticWritesFail() {

        var queue = mock(ExecutionQueueService.class);
        var outcomes = mock(ExecutionOutcomeService.class);
        var recorder = mock(LocalExecutionLogRecorder.class);

        var claim = claim();

        when(queue.claimNext(any(Instant.class), eq(25)))
                .thenReturn(Optional.of(claim));

        when(outcomes.complete(
                eq(claim),
                any(HandlerExecutionOutcome.class),
                any(Instant.class)
        )).thenReturn(ExecutionOutcomeService.Result.APPLIED);

        when(recorder.recordStarted(claim))
                .thenThrow(new IllegalStateException("fixture"));

        when(recorder.recordCommittedOutcome(
                eq(claim),
                any(HandlerExecutionOutcome.class),
                any(Instant.class)
        )).thenThrow(new IllegalStateException("fixture"));

        AtomicInteger invocations = new AtomicInteger();

        try (var executor = new LocalHandlerExecutor(
                registry(invocations), 1
        )) {

            var processor = new LocalExecutionProcessor(
                    queue, executor, outcomes, null, recorder
            );

            assertEquals(
                    LocalExecutionProcessor.Result.APPLIED,
                    processor.processNext(25)
            );

            assertEquals(1, invocations.get());

            var order = inOrder(recorder, outcomes);

            order.verify(recorder).recordStarted(claim);

            order.verify(outcomes).complete(
                    eq(claim),
                    any(HandlerExecutionOutcome.class),
                    any(Instant.class)
            );

            order.verify(recorder).recordCommittedOutcome(
                    eq(claim),
                    any(HandlerExecutionOutcome.class),
                    any(Instant.class)
            );

            verifyNoMoreInteractions(recorder);
        }
    }

    @Test
    void shouldRecordOutcomeOnlyAfterSuccessfulPersistenceRetry() {

        var queue = mock(ExecutionQueueService.class);
        var outcomes = mock(ExecutionOutcomeService.class);
        var recorder = mock(LocalExecutionLogRecorder.class);

        var claim = claim();

        when(queue.claimNext(any(Instant.class), eq(25)))
                .thenReturn(Optional.of(claim));

        when(outcomes.complete(
                eq(claim),
                any(HandlerExecutionOutcome.class),
                any(Instant.class)
        ))
                .thenThrow(new IllegalStateException("fixture"))
                .thenReturn(ExecutionOutcomeService.Result.APPLIED);

        AtomicInteger invocations = new AtomicInteger();

        try (var executor = new LocalHandlerExecutor(
                registry(invocations), 1
        )) {

            var processor = new LocalExecutionProcessor(
                    queue, executor, outcomes, null, recorder
            );

            assertEquals(
                    LocalExecutionProcessor.Result.PERSISTENCE_PENDING,
                    processor.processNext(25)
            );

            verify(recorder).recordStarted(claim);

            verify(recorder, never()).recordCommittedOutcome(
                    any(), any(), any()
            );

            assertEquals(
                    LocalExecutionProcessor.Result.APPLIED,
                    processor.processNext(25)
            );

            assertEquals(1, invocations.get());

            verify(recorder, times(1)).recordStarted(claim);

            verify(recorder, times(1)).recordCommittedOutcome(
                    eq(claim),
                    any(HandlerExecutionOutcome.class),
                    any(Instant.class)
            );

            verify(queue, times(1)).claimNext(
                    any(Instant.class), eq(25)
            );

            verifyNoMoreInteractions(recorder);
        }
    }

    @Test
    void shouldNotRecordCommittedOutcomeForStaleClaim() {

        var queue = mock(ExecutionQueueService.class);
        var outcomes = mock(ExecutionOutcomeService.class);
        var recorder = mock(LocalExecutionLogRecorder.class);

        var claim = claim();

        when(queue.claimNext(any(Instant.class), eq(25)))
                .thenReturn(Optional.of(claim));

        when(outcomes.complete(
                eq(claim),
                any(HandlerExecutionOutcome.class),
                any(Instant.class)
        )).thenReturn(
                ExecutionOutcomeService.Result.STALE_OR_MISSING
        );

        try (var executor = new LocalHandlerExecutor(
                registry(new AtomicInteger()), 1
        )) {

            var processor = new LocalExecutionProcessor(
                    queue, executor, outcomes, null, recorder
            );

            assertEquals(
                    LocalExecutionProcessor.Result.STALE_OR_MISSING,
                    processor.processNext(25)
            );

            verify(recorder).recordStarted(claim);

            verify(recorder, never()).recordCommittedOutcome(
                    any(), any(), any()
            );

            verifyNoMoreInteractions(recorder);
        }
    }
}
