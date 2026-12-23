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
}
