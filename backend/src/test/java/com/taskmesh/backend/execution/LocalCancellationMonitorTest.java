package com.taskmesh.backend.execution;

import com.taskmesh.common.domain.*;
import com.taskmesh.common.execution.*;

import org.junit.jupiter.api.Test;

import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.jdbc.core.JdbcTemplate;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class LocalCancellationMonitorTest {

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
    void shouldCancelOnlyAfterMatchingDurableRequest() {

        JdbcTemplate jdbc =
                mock(JdbcTemplate.class);

        var claim = claim();

        var control = new ExecutionControl(
                Duration.ofSeconds(30)
        );

        when(jdbc.queryForObject(
                LocalCancellationMonitor.SQL,
                Boolean.class,
                claim.id(),
                claim.executionId(),
                claim.jobId(),
                claim.attemptNumber(),
                claim.startedAt()
                        .atOffset(ZoneOffset.UTC),
                claim.version() + 1
        )).thenReturn(false, true);

        try (
                var monitor =
                        new LocalCancellationMonitor(jdbc)
        ) {

            monitor.pollOnce(claim, control);

            assertFalse(
                    control.isCancellationRequested()
            );

            monitor.pollOnce(claim, control);

            assertTrue(
                    control.isCancellationRequested()
            );

            monitor.pollOnce(claim, control);

            verify(jdbc, times(2)).queryForObject(
                    LocalCancellationMonitor.SQL,
                    Boolean.class,
                    claim.id(),
                    claim.executionId(),
                    claim.jobId(),
                    claim.attemptNumber(),
                    claim.startedAt()
                            .atOffset(ZoneOffset.UTC),
                    claim.version() + 1
            );
        }
    }

    @Test
    void shouldNotCancelOnDatabaseFailure() {

        JdbcTemplate jdbc =
                mock(JdbcTemplate.class);

        var claim = claim();

        var control = new ExecutionControl(
                Duration.ofSeconds(30)
        );

        when(jdbc.queryForObject(
                LocalCancellationMonitor.SQL,
                Boolean.class,
                claim.id(),
                claim.executionId(),
                claim.jobId(),
                claim.attemptNumber(),
                claim.startedAt()
                        .atOffset(ZoneOffset.UTC),
                claim.version() + 1
        )).thenThrow(
                new DataAccessResourceFailureException(
                        "Controlled database failure"
                )
        );

        try (
                var monitor =
                        new LocalCancellationMonitor(jdbc)
        ) {

            assertDoesNotThrow(
                    () -> monitor.pollOnce(
                            claim,
                            control
                    )
            );

            assertFalse(
                    control.isCancellationRequested()
            );
        }
    }

    @Test
    void shouldNotPersistCancellationUntilHandlerActuallyExits()
            throws Exception {

        JdbcTemplate jdbc =
                mock(JdbcTemplate.class);

        var claim = claim();

        AtomicBoolean requested =
                new AtomicBoolean(false);

        CountDownLatch entered =
                new CountDownLatch(1);

        CountDownLatch interrupted =
                new CountDownLatch(1);

        CountDownLatch release =
                new CountDownLatch(1);

        var queue =
                mock(ExecutionQueueService.class);

        var outcomes =
                mock(ExecutionOutcomeService.class);

        when(queue.claimNext(
                any(Instant.class),
                eq(25)
        )).thenReturn(
                Optional.of(claim)
        );

        when(outcomes.complete(
                eq(claim),
                any(HandlerExecutionOutcome.class),
                any(Instant.class)
        )).thenReturn(
                ExecutionOutcomeService.Result.APPLIED
        );

        when(jdbc.queryForObject(
                LocalCancellationMonitor.SQL,
                Boolean.class,
                claim.id(),
                claim.executionId(),
                claim.jobId(),
                claim.attemptNumber(),
                claim.startedAt()
                        .atOffset(ZoneOffset.UTC),
                claim.version() + 1
        )).thenAnswer(
                invocation -> requested.get()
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

                entered.countDown();

                /*
                 * Deliberately ignore interruption
                 * until the test releases the handler.
                 */
                while (release.getCount() > 0) {

                    try {

                        release.await();

                    } catch (
                            InterruptedException exception
                    ) {

                        interrupted.countDown();
                    }
                }

                return JobHandlerResult.success(
                        Map.of("processed", true)
                );
            }
        };

        var registry = new JobHandlerRegistry(
                List.of(handler)
        );

        var caller =
                Executors.newSingleThreadExecutor();

        try (
                var monitor =
                        new LocalCancellationMonitor(jdbc);

                var executor =
                        new LocalHandlerExecutor(
                                registry,
                                1
                        )
        ) {

            var processor =
                    new LocalExecutionProcessor(
                            queue,
                            executor,
                            outcomes,
                            monitor
                    );

            var first = caller.submit(
                    () -> processor.processNext(25)
            );

            try {

                assertTrue(
                        entered.await(
                                5,
                                TimeUnit.SECONDS
                        )
                );

                requested.set(true);

                assertTrue(
                        interrupted.await(
                                5,
                                TimeUnit.SECONDS
                        )
                );

                assertEquals(
                        LocalExecutionProcessor.Result
                                .HANDLER_STOP_PENDING,

                        first.get(
                                5,
                                TimeUnit.SECONDS
                        )
                );

                verifyNoInteractions(outcomes);

                assertEquals(
                        LocalExecutionProcessor.Result
                                .HANDLER_STOP_PENDING,

                        processor.processNext(25)
                );

                verifyNoInteractions(outcomes);

                release.countDown();

                long deadline = System.nanoTime()
                        + TimeUnit.SECONDS.toNanos(5);

                LocalExecutionProcessor.Result result;

                do {

                    result = processor.processNext(25);

                } while (

                        result ==
                            LocalExecutionProcessor.Result
                                .HANDLER_STOP_PENDING

                        && System.nanoTime() < deadline
                );

                assertEquals(
                        LocalExecutionProcessor.Result.APPLIED,
                        result
                );

                verify(outcomes, times(1)).complete(
                        eq(claim),

                        argThat(
                                outcome ->
                                        outcome.errorCode()
                                        == JobHandlerException
                                            .Code.CANCELLED
                        ),

                        any(Instant.class)
                );

                verify(queue, times(1)).claimNext(
                        any(Instant.class),
                        eq(25)
                );

            } finally {

                release.countDown();
            }

        } finally {

            caller.shutdownNow();
        }
    }
}
