package com.taskmesh.common.execution;

import com.taskmesh.common.domain.JobPriority;
import com.taskmesh.common.domain.JobType;
import com.taskmesh.common.domain.ExecutionStatus;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.*;

class BoundedHandlerExecutorTest {

    private JobHandlerRegistry registry(
            Function<JobExecutionContext,
                    JobHandlerResult> operation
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

    private JobHandlerRegistry successfulRegistry() {

        return registry(
                context -> JobHandlerResult.success(
                        Map.of("processed", 10)
                )
        );
    }

    private JobExecutionContext context() {

        return context(
                new ExecutionControl(
                        Duration.ofSeconds(30)
                )
        );
    }

    private JobExecutionContext context(
            ExecutionControl control
    ) {

        return new JobExecutionContext(
                UUID.randomUUID(),
                15L,
                JobType.SIMULATION,
                JobPriority.NORMAL,
                Map.of("durationMs", 500),
                1,
                Instant.now(),
                control
        );
    }

    private void awaitAvailableSlots(
            BoundedHandlerExecutor executor,
            int expected
    ) throws InterruptedException {

        long deadline = System.nanoTime()
                + TimeUnit.SECONDS.toNanos(5);

        while (executor.availableSlots() != expected
                && System.nanoTime() < deadline) {

            Thread.sleep(5);
        }

        assertEquals(
                expected,
                executor.availableSlots()
        );
    }

    @Test
    void shouldValidateConfiguredConcurrency() {

        var registry = successfulRegistry();

        for (int invalid : List.of(-1, 0, 65)) {

            assertThrows(
                    IllegalArgumentException.class,
                    () -> new BoundedHandlerExecutor(
                            registry,
                            invalid
                    )
            );
        }

        for (int valid : List.of(1, 8, 64)) {

            try (var executor =
                         new BoundedHandlerExecutor(
                                 registry,
                                 valid
                         )) {

                assertEquals(
                        valid,
                        executor.maxConcurrentHandlers()
                );

                assertEquals(
                        valid,
                        executor.availableSlots()
                );
            }
        }
    }

    @Test
    void shouldReserveAndReleaseCapacityExactlyOnce() {

        try (var executor =
                     new BoundedHandlerExecutor(
                             successfulRegistry(),
                             2
                     )) {

            var first =
                    executor.tryReserve().orElseThrow();

            var second =
                    executor.tryReserve().orElseThrow();

            assertEquals(0, executor.availableSlots());

            assertTrue(
                    executor.tryReserve().isEmpty()
            );

            first.close();
            first.close();

            assertEquals(1, executor.availableSlots());

            second.close();
            second.close();

            assertEquals(2, executor.availableSlots());
        }
    }

    @Test
    void shouldRejectReservationFromAnotherExecutor() {

        try (
                var first = new BoundedHandlerExecutor(
                        successfulRegistry(),
                        1
                );

                var second = new BoundedHandlerExecutor(
                        successfulRegistry(),
                        1
                );

                var reservation =
                        first.tryReserve().orElseThrow()
        ) {

            assertThrows(
                    IllegalArgumentException.class,
                    () -> second.runReserved(
                            context(),
                            reservation
                    )
            );

            assertEquals(0, first.availableSlots());

            assertEquals(1, second.availableSlots());
        }
    }

    @Test
    void shouldExecuteHandlerAndRestoreCapacity()
            throws Exception {

        try (var executor =
                     new BoundedHandlerExecutor(
                             successfulRegistry(),
                             1
                     )) {

            var outcome = executor.run(context());

            assertTrue(outcome.successful());

            assertEquals(
                    ExecutionStatus.SUCCEEDED,
                    outcome.status()
            );

            assertEquals(
                    Map.of("processed", 10),
                    outcome.result().output()
            );

            awaitAvailableSlots(executor, 1);
        }
    }

    @Test
    void shouldClassifyAndSanitizeHandlerFailures()
            throws Exception {

        var registry = registry(context -> {

            throw new JobHandlerException(
                    JobHandlerException.Code.TRANSIENT_FAILURE,
                    "private-test-information"
            );
        });

        try (var executor =
                     new BoundedHandlerExecutor(
                             registry,
                             1
                     )) {

            var outcome = executor.run(context());

            assertFalse(outcome.successful());

            assertTrue(outcome.retryable());

            assertEquals(
                    ExecutionStatus.FAILED,
                    outcome.status()
            );

            assertEquals(
                    JobHandlerException.Code.TRANSIENT_FAILURE,
                    outcome.errorCode()
            );

            assertFalse(
                    outcome.errorMessage().contains(
                            "private-test-information"
                    )
            );

            awaitAvailableSlots(executor, 1);
        }
    }

    @Test
    void shouldPreventCancelledContextFromExecuting() {

        AtomicInteger calls =
                new AtomicInteger();

        var registry = registry(context -> {

            calls.incrementAndGet();

            return JobHandlerResult.success(
                    Map.of()
            );
        });

        try (var executor =
                     new BoundedHandlerExecutor(
                             registry,
                             1
                     )) {

            var context = context();

            context.control().cancel();

            var outcome = executor.run(context);

            assertEquals(
                    ExecutionStatus.CANCELLED,
                    outcome.status()
            );

            assertEquals(0, calls.get());

            assertEquals(1, executor.availableSlots());
        }
    }

    @Test
    void shouldExecuteTwoHandlersConcurrentlyWithoutOverbooking()
            throws Exception {

        var entered = new CountDownLatch(2);

        var release = new CountDownLatch(1);

        AtomicInteger active =
                new AtomicInteger();

        AtomicInteger peak =
                new AtomicInteger();

        var registry = registry(context -> {

            int running = active.incrementAndGet();

            peak.accumulateAndGet(
                    running,
                    Math::max
            );

            entered.countDown();

            try {

                if (!release.await(
                        5,
                        TimeUnit.SECONDS
                )) {

                    throw new IllegalStateException(
                            "Test release timed out"
                    );
                }

                return JobHandlerResult.success(
                        Map.of("completed", true)
                );

            } catch (InterruptedException exception) {

                Thread.currentThread().interrupt();

                throw new JobHandlerException(
                        JobHandlerException.Code.CANCELLED,
                        "Interrupted"
                );

            } finally {

                active.decrementAndGet();
            }
        });

        try (var executor =
                     new BoundedHandlerExecutor(
                             registry,
                             2
                     )) {

            var first =
                    new FutureTask<HandlerExecutionOutcome>(
                            () -> executor.run(context())
                    );

            var second =
                    new FutureTask<HandlerExecutionOutcome>(
                            () -> executor.run(context())
                    );

            Thread.ofVirtual().start(first);

            Thread.ofVirtual().start(second);

            try {

                assertTrue(
                        entered.await(
                                3,
                                TimeUnit.SECONDS
                        )
                );

                assertEquals(2, active.get());

                assertEquals(0, executor.availableSlots());

                assertTrue(
                        executor.tryReserve().isEmpty()
                );

                var saturated =
                        executor.run(context());

                assertEquals(
                        JobHandlerException.Code.TRANSIENT_FAILURE,
                        saturated.errorCode()
                );

                assertEquals(2, peak.get());

            } finally {

                release.countDown();
            }

            assertTrue(
                    first.get(
                            5,
                            TimeUnit.SECONDS
                    ).successful()
            );

            assertTrue(
                    second.get(
                            5,
                            TimeUnit.SECONDS
                    ).successful()
            );

            awaitAvailableSlots(executor, 2);

            assertEquals(0, active.get());

            assertEquals(2, peak.get());
        }
    }

    @Test
    void shouldRetainCapacityUntilTimedOutHandlerActuallyExits()
            throws Exception {

        var entered = new CountDownLatch(1);

        var release = new CountDownLatch(1);

        var interrupted = new CountDownLatch(1);

        AtomicLong nanoClock =
                new AtomicLong();

        var control = new ExecutionControl(
                Duration.ofSeconds(1),
                nanoClock::get
        );

        var registry = registry(context -> {

            entered.countDown();

            // Deliberately ignore interruption to test
            // a handler that does not terminate promptly.
            while (true) {

                try {

                    if (!release.await(
                            5,
                            TimeUnit.SECONDS
                    )) {

                        throw new IllegalStateException(
                                "Test release timed out"
                        );
                    }

                    break;

                } catch (InterruptedException exception) {

                    interrupted.countDown();
                }
            }

            return JobHandlerResult.success(
                    Map.of("completed", true)
            );
        });

        try (var executor =
                     new BoundedHandlerExecutor(
                             registry,
                             1
                     )) {

            var execution =
                    new FutureTask<HandlerExecutionOutcome>(
                            () -> executor.run(
                                    context(control)
                            )
                    );

            Thread.ofVirtual().start(execution);

            try {

                assertTrue(
                        entered.await(
                                3,
                                TimeUnit.SECONDS
                        )
                );

                nanoClock.set(
                        TimeUnit.SECONDS.toNanos(1)
                );

                var outcome = execution.get(
                        5,
                        TimeUnit.SECONDS
                );

                assertEquals(
                        ExecutionStatus.TIMED_OUT,
                        outcome.status()
                );

                assertTrue(
                        interrupted.await(
                                3,
                                TimeUnit.SECONDS
                        )
                );

                // Monitoring has finished, but the
                // underlying handler is still active.
                assertEquals(0, executor.availableSlots());

                assertTrue(
                        executor.tryReserve().isEmpty()
                );

            } finally {

                release.countDown();
            }

            awaitAvailableSlots(executor, 1);
        }
    }

    @Test
    void shouldRejectNewReservationsAfterShutdown() {

        var executor = new BoundedHandlerExecutor(
                successfulRegistry(),
                2
        );

        var reservation =
                executor.tryReserve().orElseThrow();

        try {

            executor.close();
            executor.close();

            assertTrue(executor.isShutdown());

            assertEquals(0, executor.availableSlots());

            assertTrue(
                    executor.tryReserve().isEmpty()
            );

            var outcome = executor.run(context());

            assertEquals(
                    JobHandlerException.Code.TRANSIENT_FAILURE,
                    outcome.errorCode()
            );

        } finally {

            reservation.close();
            executor.close();
        }

        assertEquals(0, executor.availableSlots());
    }

    @Test
    void shouldSignalUnusedReservationRelease()
            throws Exception {

        try (var executor =
                     new BoundedHandlerExecutor(
                             successfulRegistry(),
                             1
                     )) {

            var reservation =
                    executor.tryReserve().orElseThrow();

            var released =
                    reservation.released()
                            .toCompletableFuture();

            assertFalse(released.isDone());

            assertEquals(1, executor.occupiedSlots());

            // A caller cannot complete the actual
            // reservation release signal.
            released.complete(null);

            assertFalse(
                    reservation.released()
                            .toCompletableFuture()
                            .isDone()
            );

            reservation.close();
            reservation.close();

            reservation.released()
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);

            assertEquals(0, executor.occupiedSlots());

            assertEquals(1, executor.availableSlots());
        }
    }

    @Test
    void shouldSignalPhysicalReleaseAfterExecution()
            throws Exception {

        try (var executor =
                     new BoundedHandlerExecutor(
                             successfulRegistry(),
                             1
                     )) {

            try (var reservation =
                         executor.tryReserve().orElseThrow()) {

                assertFalse(
                        reservation.released()
                                .toCompletableFuture()
                                .isDone()
                );

                var outcome = executor.runReserved(
                        context(),
                        reservation
                );

                assertTrue(outcome.successful());

                reservation.released()
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS);

                assertEquals(0, executor.occupiedSlots());

                assertEquals(1, executor.availableSlots());
            }

            assertEquals(1, executor.availableSlots());
        }
    }
}
