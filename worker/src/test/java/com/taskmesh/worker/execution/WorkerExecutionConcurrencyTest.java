package com.taskmesh.worker.execution;

import com.taskmesh.common.domain.ExecutionStatus;
import com.taskmesh.common.domain.JobPriority;
import com.taskmesh.common.domain.JobType;

import com.taskmesh.common.execution.*;

import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import java.util.concurrent.atomic.AtomicInteger;

import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.*;

class WorkerExecutionConcurrencyTest {

    private static final Instant NOW =
            Instant.parse("2026-12-23T00:00:00Z");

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

    private WorkerExecutionEngine engine(
            String workerId,
            UUID instanceId,
            int capacity,
            JobHandlerRegistry registry
    ) {

        return new WorkerExecutionEngine(
                workerId,
                instanceId,
                capacity,
                registry,
                Clock.fixed(NOW, ZoneOffset.UTC)
        );
    }

    private WorkerExecutionGrant grant(
            String workerId,
            UUID instanceId
    ) {

        return grant(
                workerId,
                instanceId,
                UUID.randomUUID(),
                1L,
                1L,
                1,
                30
        );
    }

    private WorkerExecutionGrant grant(
            String workerId,
            UUID instanceId,
            UUID executionId,
            long attemptId,
            long fencingToken,
            int attemptNumber,
            long leaseSeconds
    ) {

        return new WorkerExecutionGrant(
                UUID.randomUUID(),
                executionId,
                15L,
                attemptId,
                attemptNumber,
                workerId,
                instanceId,
                fencingToken,
                4L,
                JobType.SIMULATION,
                JobPriority.NORMAL,
                Map.of("durationMs", 0),
                60,
                NOW.minusSeconds(1),
                NOW.plusSeconds(leaseSeconds)
        );
    }

    private static <T> FutureTask<T> start(
            Callable<T> operation
    ) {

        var task = new FutureTask<>(operation);

        Thread.ofVirtual().start(task);

        return task;
    }

    private static JobHandlerResult success() {

        return JobHandlerResult.success(
                Map.of("completed", true)
        );
    }

    private static void await(
            CountDownLatch latch
    ) {

        try {

            if (!latch.await(
                    10,
                    TimeUnit.SECONDS
            )) {

                throw new IllegalStateException(
                        "Test latch timed out"
                );
            }

        } catch (InterruptedException exception) {

            Thread.currentThread().interrupt();

            throw new JobHandlerException(
                    JobHandlerException.Code.CANCELLED,
                    "Controlled interruption"
            );
        }
    }

    private static void awaitIgnoringInterrupt(
            CountDownLatch release,
            CountDownLatch interrupted
    ) {

        long deadline = System.nanoTime()
                + TimeUnit.SECONDS.toNanos(15);

        while (true) {

            long remaining =
                    deadline - System.nanoTime();

            if (remaining <= 0) {

                throw new IllegalStateException(
                        "Controlled handler timed out"
                );
            }

            try {

                if (!release.await(
                        remaining,
                        TimeUnit.NANOSECONDS
                )) {

                    throw new IllegalStateException(
                            "Controlled handler timed out"
                    );
                }

                return;

            } catch (InterruptedException exception) {

                interrupted.countDown();
            }
        }
    }

    private static void awaitIdle(
            WorkerExecutionEngine engine
    ) throws InterruptedException {

        long deadline = System.nanoTime()
                + TimeUnit.SECONDS.toNanos(5);

        while (
                (engine.occupiedSlots() != 0
                        || engine.activeExecutionCount() != 0)

                && System.nanoTime() < deadline
        ) {

            Thread.sleep(5);
        }

        assertEquals(0, engine.occupiedSlots());

        assertEquals(0, engine.activeExecutionCount());

        assertTrue(
                engine.activeExecutions().isEmpty()
        );
    }

    @Test
    void shouldExecuteFiveHandlersAcrossTwoIndependentWorkers()
            throws Exception {

        var entered = new CountDownLatch(5);

        var release = new CountDownLatch(1);

        var running = new AtomicInteger();

        var peak = new AtomicInteger();

        var completed = new AtomicInteger();

        var registry = registry(context -> {

            int current = running.incrementAndGet();

            peak.accumulateAndGet(
                    current,
                    Math::max
            );

            entered.countDown();

            try {

                await(release);

                completed.incrementAndGet();

                return success();

            } finally {

                running.decrementAndGet();
            }
        });

        UUID firstInstance = UUID.randomUUID();

        UUID secondInstance = UUID.randomUUID();

        try (
                var first = engine(
                        "worker-1",
                        firstInstance,
                        2,
                        registry
                );

                var second = engine(
                        "worker-2",
                        secondInstance,
                        3,
                        registry
                )
        ) {

            var tasks =
                    new ArrayList<
                            FutureTask<HandlerExecutionOutcome>>();

            try {

                for (int i = 0; i < 2; i++) {

                    var reservation =
                            first.tryReserve().orElseThrow();

                    tasks.add(
                            start(() -> first.execute(
                                    grant(
                                            "worker-1",
                                            firstInstance
                                    ),
                                    reservation
                            ))
                    );
                }

                for (int i = 0; i < 3; i++) {

                    var reservation =
                            second.tryReserve().orElseThrow();

                    tasks.add(
                            start(() -> second.execute(
                                    grant(
                                            "worker-2",
                                            secondInstance
                                    ),
                                    reservation
                            ))
                    );
                }

                assertTrue(
                        entered.await(
                                5,
                                TimeUnit.SECONDS
                        )
                );

                assertEquals(5, running.get());

                assertEquals(5, peak.get());

                assertEquals(
                        2,
                        first.activeExecutionCount()
                );

                assertEquals(
                        3,
                        second.activeExecutionCount()
                );

                assertEquals(2, first.occupiedSlots());

                assertEquals(3, second.occupiedSlots());

                assertTrue(first.tryReserve().isEmpty());

                assertTrue(second.tryReserve().isEmpty());

            } finally {

                release.countDown();
            }

            for (var task : tasks) {

                assertTrue(
                        task.get(
                                5,
                                TimeUnit.SECONDS
                        ).successful()
                );
            }

            awaitIdle(first);

            awaitIdle(second);

            assertEquals(5, completed.get());

            assertEquals(0, running.get());

            assertEquals(2, first.availableSlots());

            assertEquals(3, second.availableSlots());
        }
    }

    @Test
    void shouldAllowOnlyFourOfThirtyTwoCompetingReservations()
            throws Exception {

        int contenders = 32;

        var startingGate = new CountDownLatch(1);

        var attempted = new CountDownLatch(contenders);

        var release = new CountDownLatch(1);

        try (var engine = engine(
                "worker-1",
                UUID.randomUUID(),
                4,
                registry(context -> success())
        )) {

            var tasks =
                    new ArrayList<FutureTask<Boolean>>();

            try {

                for (int i = 0; i < contenders; i++) {

                    tasks.add(start(() -> {

                        await(startingGate);

                        var available = engine.tryReserve();

                        attempted.countDown();

                        if (available.isEmpty()) {

                            return false;
                        }

                        try (var reservation =
                                     available.orElseThrow()) {

                            await(release);

                            return true;
                        }
                    }));
                }

                startingGate.countDown();

                assertTrue(
                        attempted.await(
                                5,
                                TimeUnit.SECONDS
                        )
                );

                assertEquals(4, engine.occupiedSlots());

                assertEquals(0, engine.availableSlots());

                assertEquals(
                        0,
                        engine.activeExecutionCount()
                );

                assertTrue(engine.tryReserve().isEmpty());

            } finally {

                startingGate.countDown();

                release.countDown();
            }

            int accepted = 0;

            for (var task : tasks) {

                if (task.get(
                        5,
                        TimeUnit.SECONDS
                )) {

                    accepted++;
                }
            }

            assertEquals(4, accepted);

            assertEquals(28, contenders - accepted);

            awaitIdle(engine);

            assertEquals(4, engine.availableSlots());
        }
    }

    @Test
    void shouldExecuteOneHundredTwentyJobsWithoutCapacityLeaks()
            throws Exception {

        UUID instance = UUID.randomUUID();

        var completed = new AtomicInteger();

        var registry = registry(context -> {

            completed.incrementAndGet();

            return success();
        });

        try (var engine = engine(
                "worker-1",
                instance,
                4,
                registry
        )) {

            for (int batch = 0; batch < 30; batch++) {

                var tasks =
                        new ArrayList<
                                FutureTask<HandlerExecutionOutcome>>();

                for (int slot = 0; slot < 4; slot++) {

                    var reservation =
                            engine.tryReserve().orElseThrow();

                    tasks.add(
                            start(() -> engine.execute(
                                    grant(
                                            "worker-1",
                                            instance
                                    ),
                                    reservation
                            ))
                    );
                }

                for (var task : tasks) {

                    assertTrue(
                            task.get(
                                    5,
                                    TimeUnit.SECONDS
                            ).successful()
                    );
                }

                awaitIdle(engine);

                assertEquals(
                        4,
                        engine.availableSlots()
                );
            }

            assertEquals(120, completed.get());

            assertEquals(
                    WorkerExecutionEngine.ShutdownResult.DRAINED,
                    engine.shutdown(
                            Duration.ZERO,
                            Duration.ZERO
                    )
            );
        }
    }

    @Test
    void shouldResolveTwentyFiveExecutionAdmissionShutdownRaces()
            throws Exception {

        int accepted = 0;

        int rejected = 0;

        for (int round = 0; round < 25; round++) {

            UUID instance = UUID.randomUUID();

            var calls = new AtomicInteger();

            var registry = registry(context -> {

                calls.incrementAndGet();

                return success();
            });

            try (var engine = engine(
                    "worker-1",
                    instance,
                    1,
                    registry
            )) {

                var reservation =
                        engine.tryReserve().orElseThrow();

                var gate = new CountDownLatch(1);

                var execution = start(() -> {

                    await(gate);

                    try {

                        var outcome = engine.execute(
                                grant(
                                        "worker-1",
                                        instance
                                ),
                                reservation
                        );

                        assertTrue(outcome.successful());

                        return true;

                    } catch (
                            WorkerExecutionEngine
                                    .GrantRejectedException exception
                    ) {

                        assertEquals(
                                WorkerExecutionEngine
                                        .RejectionReason.ENGINE_SHUTDOWN,
                                exception.reason()
                        );

                        return false;
                    }
                });

                var shutdown = start(() -> {

                    await(gate);

                    return engine.shutdown(
                            Duration.ofSeconds(3),
                            Duration.ofSeconds(2)
                    );
                });

                gate.countDown();

                boolean executed = execution.get(
                        8,
                        TimeUnit.SECONDS
                );

                if (executed) {

                    accepted++;

                    assertEquals(1, calls.get());

                } else {

                    rejected++;

                    assertEquals(0, calls.get());
                }

                assertEquals(
                        WorkerExecutionEngine.ShutdownResult.DRAINED,
                        shutdown.get(
                                8,
                                TimeUnit.SECONDS
                        )
                );

                reservation.close();

                awaitIdle(engine);

                assertTrue(engine.isShutdown());

                assertEquals(0, engine.availableSlots());

                assertTrue(engine.tryReserve().isEmpty());
            }
        }

        assertEquals(25, accepted + rejected);
    }

    @Test
    void shouldRejectStaleCancellationOfNewerAttempt()
            throws Exception {

        UUID instance = UUID.randomUUID();

        UUID executionId = UUID.randomUUID();

        var entered = new CountDownLatch(1);

        var release = new CountDownLatch(1);

        var interrupted = new CountDownLatch(1);

        var registry = registry(context -> {

            if (context.attemptNumber() == 2) {

                entered.countDown();

                awaitIgnoringInterrupt(
                        release,
                        interrupted
                );
            }

            return success();
        });

        try (var engine = engine(
                "worker-1",
                instance,
                1,
                registry
        )) {

            var first = grant(
                    "worker-1",
                    instance,
                    executionId,
                    21L,
                    100L,
                    1,
                    30
            );

            var second = grant(
                    "worker-1",
                    instance,
                    executionId,
                    22L,
                    101L,
                    2,
                    30
            );

            assertTrue(
                    engine.execute(
                            first,
                            engine.tryReserve().orElseThrow()
                    ).successful()
            );

            awaitIdle(engine);

            var execution = start(() -> engine.execute(
                    second,
                    engine.tryReserve().orElseThrow()
            ));

            try {

                assertTrue(
                        entered.await(
                                5,
                                TimeUnit.SECONDS
                        )
                );

                assertFalse(
                        engine.cancel(
                                executionId,
                                first.attemptId(),
                                first.fencingToken()
                        )
                );

                assertFalse(
                        engine.cancel(
                                executionId,
                                second.attemptId(),
                                first.fencingToken()
                        )
                );

                var active =
                        engine.activeExecutions().getFirst();

                assertEquals(22L, active.attemptId());

                assertEquals(101L, active.fencingToken());

                assertFalse(
                        active.externalCancellationRequested()
                );

                assertTrue(
                        engine.cancel(
                                executionId,
                                second.attemptId(),
                                second.fencingToken()
                        )
                );

                assertEquals(
                        ExecutionStatus.CANCELLED,
                        execution.get(
                                5,
                                TimeUnit.SECONDS
                        ).status()
                );

                assertEquals(1, engine.occupiedSlots());

                assertEquals(
                        1,
                        engine.activeExecutionCount()
                );

            } finally {

                release.countDown();
            }

            awaitIdle(engine);

            assertEquals(1, engine.availableSlots());
        }
    }

    @Test
    void shouldRetainTimedOutExecutionUntilPhysicalTermination()
            throws Exception {

        UUID instance = UUID.randomUUID();

        var entered = new CountDownLatch(1);

        var release = new CountDownLatch(1);

        var interrupted = new CountDownLatch(1);

        var registry = registry(context -> {

            entered.countDown();

            awaitIgnoringInterrupt(
                    release,
                    interrupted
            );

            return success();
        });

        try (var engine = engine(
                "worker-1",
                instance,
                1,
                registry
        )) {

            var grant = grant(
                    "worker-1",
                    instance,
                    UUID.randomUUID(),
                    21L,
                    100L,
                    1,
                    2
            );

            var execution = start(() -> engine.execute(
                    grant,
                    engine.tryReserve().orElseThrow()
            ));

            try {

                assertTrue(
                        entered.await(
                                5,
                                TimeUnit.SECONDS
                        )
                );

                var outcome = execution.get(
                        7,
                        TimeUnit.SECONDS
                );

                assertEquals(
                        ExecutionStatus.TIMED_OUT,
                        outcome.status()
                );

                assertTrue(outcome.retryable());

                assertTrue(
                        interrupted.await(
                                3,
                                TimeUnit.SECONDS
                        )
                );

                assertEquals(1, engine.occupiedSlots());

                assertEquals(
                        1,
                        engine.activeExecutionCount()
                );

                assertEquals(0, engine.availableSlots());

                assertTrue(engine.tryReserve().isEmpty());

            } finally {

                release.countDown();
            }

            awaitIdle(engine);

            assertEquals(1, engine.availableSlots());
        }
    }
}
