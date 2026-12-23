package com.taskmesh.backend.execution;

import com.taskmesh.common.execution.HandlerExecutionOutcome;

import com.taskmesh.common.domain.*;
import com.taskmesh.common.execution.*;
import com.taskmesh.common.execution.handler.DefaultJobHandlers;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.*;

class LocalHandlerExecutorTest {

    private JobExecutionContext context(
            Map<String, Object> payload
    ) {

        return context(
                payload,
                new ExecutionControl(
                        Duration.ofSeconds(30)
                )
        );
    }

    private JobExecutionContext context(
            Map<String, Object> payload,
            ExecutionControl control
    ) {

        return new JobExecutionContext(
                UUID.randomUUID(),
                1L,
                JobType.SIMULATION,
                JobPriority.NORMAL,
                payload,
                1,
                Instant.now(),
                control
        );
    }

    private JobHandlerRegistry registry(
            Function<JobExecutionContext, JobHandlerResult> operation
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

                return operation.apply(context);
            }
        };

        return new JobHandlerRegistry(
                List.of(handler)
        );
    }

    private void await(CountDownLatch latch)
            throws InterruptedException {

        assertTrue(
                latch.await(5, TimeUnit.SECONDS),
                "Latch was not released"
        );
    }

    private JobHandlerResult blockUntilInterrupted(
            CountDownLatch entered,
            CountDownLatch interrupted
    ) {

        entered.countDown();

        try {

            new CountDownLatch(1).await(
                    5,
                    TimeUnit.SECONDS
            );

            throw new IllegalStateException(
                    "Expected handler interruption"
            );

        } catch (InterruptedException exception) {

            interrupted.countDown();

            Thread.currentThread().interrupt();

            throw new JobHandlerException(
                    JobHandlerException.Code.CANCELLED,
                    "Controlled interruption"
            );
        }
    }

    @Test
    void shouldExecuteRegisteredHandlerSuccessfully() {

        try (var executor = new LocalHandlerExecutor(
                DefaultJobHandlers.createRegistry(), 2
        )) {

            var outcome = executor.run(
                    context(Map.of("durationMs", 0))
            );

            assertTrue(outcome.successful());
            assertFalse(outcome.retryable());

            assertEquals(
                    ExecutionStatus.SUCCEEDED,
                    outcome.status()
            );

            assertEquals(
                    true,
                    outcome.result().output().get("processed")
            );

            assertNull(outcome.errorCode());
            assertNull(outcome.errorMessage());
        }
    }

    @Test
    void shouldClassifyInvalidPayloadAsPermanentFailure() {

        try (var executor = new LocalHandlerExecutor(
                DefaultJobHandlers.createRegistry(), 1
        )) {

            var outcome = executor.run(
                    context(Map.of("durationMs", -1))
            );

            assertEquals(
                    ExecutionStatus.FAILED,
                    outcome.status()
            );

            assertEquals(
                    JobHandlerException.Code.INVALID_PAYLOAD,
                    outcome.errorCode()
            );

            assertFalse(outcome.retryable());
            assertFalse(outcome.successful());
            assertNull(outcome.result());
        }
    }

    @Test
    void shouldPreserveControlledFailureClassification() {

        for (String mode : List.of(
                "TRANSIENT",
                "PERMANENT"
        )) {

            try (var executor = new LocalHandlerExecutor(
                    DefaultJobHandlers.createRegistry(), 1
            )) {

                var outcome = executor.run(
                        context(Map.of(
                                "durationMs", 0,
                                "failureMode", mode
                        ))
                );

                assertEquals(
                        ExecutionStatus.FAILED,
                        outcome.status()
                );

                assertEquals(
                        mode.equals("TRANSIENT")
                                ? JobHandlerException.Code.TRANSIENT_FAILURE
                                : JobHandlerException.Code.PERMANENT_FAILURE,
                        outcome.errorCode()
                );

                assertEquals(
                        mode.equals("TRANSIENT"),
                        outcome.retryable()
                );
            }
        }
    }

    @Test
    void shouldSanitizeUnexpectedHandlerExceptions() {

        var registry = registry(context -> {

            throw new IllegalStateException(
                    "internal-sensitive-test-detail"
            );
        });

        try (var executor =
                new LocalHandlerExecutor(registry, 1)) {

            var outcome = executor.run(
                    context(Map.of())
            );

            assertEquals(
                    JobHandlerException.Code.PERMANENT_FAILURE,
                    outcome.errorCode()
            );

            assertEquals(
                    "Unexpected handler failure",
                    outcome.errorMessage()
            );

            assertFalse(
                    outcome.errorMessage().contains(
                            "internal-sensitive-test-detail"
                    )
            );

            assertFalse(outcome.retryable());
        }
    }

    @Test
    void shouldClassifyMissingHandler() {

        var registry = new JobHandlerRegistry(
                List.of()
        );

        try (var executor =
                new LocalHandlerExecutor(registry, 1)) {

            var outcome = executor.run(
                    context(Map.of())
            );

            assertEquals(
                    JobHandlerException.Code.HANDLER_NOT_FOUND,
                    outcome.errorCode()
            );

            assertFalse(outcome.retryable());
        }
    }

    @Test
    void shouldNotInvokeHandlerAfterCancellation() {

        AtomicBoolean invoked = new AtomicBoolean();

        var registry = registry(context -> {

            invoked.set(true);

            return JobHandlerResult.success(Map.of());
        });

        var context = context(Map.of());

        context.control().cancel();

        try (var executor =
                new LocalHandlerExecutor(registry, 1)) {

            var outcome = executor.run(context);

            assertEquals(
                    ExecutionStatus.CANCELLED,
                    outcome.status()
            );

            assertFalse(invoked.get());
            assertFalse(outcome.retryable());
        }
    }

    @Test
    void shouldNotInvokeHandlerAfterDeadline() {

        AtomicLong clock = new AtomicLong();

        AtomicBoolean invoked = new AtomicBoolean();

        ExecutionControl control =
                new ExecutionControl(
                        Duration.ofNanos(100),
                        clock::get
                );

        var context = context(Map.of(), control);

        clock.set(100);

        var registry = registry(value -> {

            invoked.set(true);

            return JobHandlerResult.success(Map.of());
        });

        try (var executor =
                new LocalHandlerExecutor(registry, 1)) {

            var outcome = executor.run(context);

            assertEquals(
                    ExecutionStatus.TIMED_OUT,
                    outcome.status()
            );

            assertTrue(outcome.retryable());
            assertFalse(invoked.get());
        }
    }

    @Test
    void shouldInterruptRunningHandlerWhenDeadlineExpires()
            throws Exception {

        AtomicLong clock = new AtomicLong();

        ExecutionControl control =
                new ExecutionControl(
                        Duration.ofSeconds(1),
                        clock::get
                );

        CountDownLatch entered =
                new CountDownLatch(1);

        CountDownLatch interrupted =
                new CountDownLatch(1);

        var registry = registry(context ->
                blockUntilInterrupted(
                        entered,
                        interrupted
                )
        );

        try (
                var executor =
                        new LocalHandlerExecutor(registry, 1);

                var caller =
                        Executors.newSingleThreadExecutor()
        ) {

            var future = caller.submit(() ->
                    executor.run(
                            context(Map.of(), control)
                    )
            );

            await(entered);

            clock.set(
                    Duration.ofSeconds(1).toNanos()
            );

            var outcome = future.get(
                    5,
                    TimeUnit.SECONDS
            );

            assertEquals(
                    ExecutionStatus.TIMED_OUT,
                    outcome.status()
            );

            assertTrue(outcome.retryable());

            await(interrupted);
        }
    }

    @Test
    void shouldInterruptRunningHandlerOnCancellation()
            throws Exception {

        CountDownLatch entered =
                new CountDownLatch(1);

        CountDownLatch interrupted =
                new CountDownLatch(1);

        var context = context(Map.of());

        var registry = registry(value ->
                blockUntilInterrupted(
                        entered,
                        interrupted
                )
        );

        try (
                var executor =
                        new LocalHandlerExecutor(registry, 1);

                var caller =
                        Executors.newSingleThreadExecutor()
        ) {

            var future = caller.submit(
                    () -> executor.run(context)
            );

            await(entered);

            context.control().cancel();

            var outcome = future.get(
                    5,
                    TimeUnit.SECONDS
            );

            assertEquals(
                    ExecutionStatus.CANCELLED,
                    outcome.status()
            );

            assertFalse(outcome.retryable());

            await(interrupted);
        }
    }

    @Test
    void shouldPreserveCallerThreadInterruption()
            throws Exception {

        CountDownLatch entered =
                new CountDownLatch(1);

        CountDownLatch interrupted =
                new CountDownLatch(1);

        AtomicReference<Thread> callerThread =
                new AtomicReference<>();

        var registry = registry(value ->
                blockUntilInterrupted(
                        entered,
                        interrupted
                )
        );

        try (
                var executor =
                        new LocalHandlerExecutor(registry, 1);

                var caller =
                        Executors.newSingleThreadExecutor()
        ) {

            var future = caller.submit(() -> {

                callerThread.set(
                        Thread.currentThread()
                );

                var outcome = executor.run(
                        context(Map.of())
                );

                assertEquals(
                        ExecutionStatus.CANCELLED,
                        outcome.status()
                );

                return Thread.currentThread()
                        .isInterrupted();
            });

            await(entered);

            callerThread.get().interrupt();

            assertTrue(
                    future.get(5, TimeUnit.SECONDS)
            );

            await(interrupted);
        }
    }

    @Test
    void shouldRejectAdditionalWorkWhileHandlerCapacityIsOccupied()
            throws Exception {

        CountDownLatch entered =
                new CountDownLatch(1);

        CountDownLatch release =
                new CountDownLatch(1);

        AtomicLong invocations =
                new AtomicLong();

        var registry = registry(context -> {

            invocations.incrementAndGet();

            entered.countDown();

            try {

                await(release);

            } catch (InterruptedException exception) {

                Thread.currentThread().interrupt();

                throw new JobHandlerException(
                        JobHandlerException.Code.CANCELLED,
                        "Interrupted"
                );
            }

            return JobHandlerResult.success(
                    Map.of("processed", true)
            );
        });

        try (
                var executor =
                        new LocalHandlerExecutor(registry, 1);

                var caller =
                        Executors.newSingleThreadExecutor()
        ) {

            var first = caller.submit(
                    () -> executor.run(context(Map.of()))
            );

            try {

                await(entered);

                var second = executor.run(
                        context(Map.of())
                );

                assertEquals(
                        JobHandlerException.Code.TRANSIENT_FAILURE,
                        second.errorCode()
                );

                assertEquals(
                        "Local handler capacity unavailable",
                        second.errorMessage()
                );

                assertTrue(second.retryable());

                assertEquals(1L, invocations.get());

            } finally {

                release.countDown();
            }

            assertTrue(
                    first.get(5, TimeUnit.SECONDS)
                            .successful()
            );
        }
    }

    @Test
    void shouldValidateExecutorLimitsAndRejectWorkAfterShutdown() {

        var registry =
                DefaultJobHandlers.createRegistry();

        assertThrows(
                IllegalArgumentException.class,
                () -> new LocalHandlerExecutor(registry, 0)
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> new LocalHandlerExecutor(registry, 9)
        );

        var executor =
                new LocalHandlerExecutor(registry, 2);

        assertEquals(
                2,
                executor.maxConcurrentHandlers()
        );

        executor.close();

        var outcome = executor.run(
                context(Map.of("durationMs", 0))
        );

        assertEquals(
                JobHandlerException.Code.TRANSIENT_FAILURE,
                outcome.errorCode()
        );
    }

    @Test
    void shouldRejectNullHandlerResult() {

        var registry = registry(context -> null);

        try (var executor =
                new LocalHandlerExecutor(registry, 1)) {

            var outcome = executor.run(
                    context(Map.of())
            );

            assertEquals(
                    ExecutionStatus.FAILED,
                    outcome.status()
            );

            assertEquals(
                    JobHandlerException.Code.PERMANENT_FAILURE,
                    outcome.errorCode()
            );

            assertNull(outcome.result());
        }
    }

    @Test
    void shouldValidateStructuredOutcomeInvariants() {

        JobHandlerResult result =
                JobHandlerResult.success(Map.of());

        assertThrows(
                IllegalArgumentException.class,
                () -> new HandlerExecutionOutcome(
                        result,
                        JobHandlerException.Code.TIMED_OUT,
                        "Invalid combined outcome"
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> HandlerExecutionOutcome.failure(
                        JobHandlerException.Code.PERMANENT_FAILURE,
                        ""
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> HandlerExecutionOutcome.failure(
                        JobHandlerException.Code.PERMANENT_FAILURE,
                        "a".repeat(4001)
                )
        );

        assertThrows(
                NullPointerException.class,
                () -> HandlerExecutionOutcome.success(null)
        );
    }
}
