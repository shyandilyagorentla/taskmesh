package com.taskmesh.worker.execution;

import com.taskmesh.common.domain.ExecutionStatus;
import com.taskmesh.common.domain.JobPriority;
import com.taskmesh.common.domain.JobType;

import com.taskmesh.common.execution.JobExecutionContext;
import com.taskmesh.common.execution.JobHandler;
import com.taskmesh.common.execution.JobHandlerException;
import com.taskmesh.common.execution.JobHandlerRegistry;
import com.taskmesh.common.execution.JobHandlerResult;
import com.taskmesh.common.execution.WorkerExecutionGrant;

import com.taskmesh.common.execution.handler.DefaultJobHandlers;

import com.taskmesh.worker.execution.WorkerExecutionEngine
        .GrantRejectedException;

import com.taskmesh.worker.execution.WorkerExecutionEngine
        .RejectionReason;

import com.taskmesh.worker.registration.WorkerLifecycleRuntime;

import org.junit.jupiter.api.Test;

import static org.mockito.Mockito.*;

import static com.taskmesh.worker.execution.WorkerExecutionEngine.ShutdownResult.*;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.*;

class WorkerExecutionEngineTest {

    private static final String WORKER_ID =
            "worker-1";

    private static final Instant NOW =
            Instant.parse("2026-12-23T00:00:00Z");

    private final UUID instanceId =
            UUID.randomUUID();

    private final UUID executionId =
            UUID.randomUUID();

    private final AtomicInteger calls =
            new AtomicInteger();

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

                calls.incrementAndGet();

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
                        Map.of("completed", true)
                )
        );
    }

    private WorkerExecutionEngine engine(
            int capacity,
            JobHandlerRegistry registry
    ) {

        return new WorkerExecutionEngine(
                WORKER_ID,
                instanceId,
                capacity,
                registry,
                Clock.fixed(NOW, ZoneOffset.UTC)
        );
    }

    private WorkerExecutionGrant grant() {

        return grant(
                WORKER_ID,
                instanceId,
                JobType.SIMULATION,
                NOW.minusSeconds(5),
                NOW.plusSeconds(20),
                60
        );
    }

    private WorkerExecutionGrant grant(
            String worker,
            UUID instance,
            JobType type,
            Instant startedAt,
            Instant leaseExpiry,
            int timeout
    ) {

        return new WorkerExecutionGrant(
                UUID.randomUUID(),
                executionId,
                15L,
                21L,
                2,
                worker,
                instance,
                100L,
                4L,
                type,
                JobPriority.NORMAL,
                Map.of("durationMs", 0),
                timeout,
                startedAt,
                leaseExpiry
        );
    }

    private void awaitCapacity(
            WorkerExecutionEngine engine,
            int expected
    ) throws InterruptedException {

        long deadline = System.nanoTime()
                + TimeUnit.SECONDS.toNanos(5);

        while (engine.availableSlots() != expected
                && System.nanoTime() < deadline) {

            Thread.sleep(5);
        }

        assertEquals(
                expected,
                engine.availableSlots()
        );
    }

    private void assertRejected(
            WorkerExecutionEngine engine,
            WorkerExecutionGrant grant,
            RejectionReason expected
    ) {

        try (var reservation =
                     engine.tryReserve().orElseThrow()) {

            var rejection = assertThrows(
                    GrantRejectedException.class,
                    () -> engine.execute(
                            grant,
                            reservation
                    )
            );

            assertEquals(
                    expected,
                    rejection.reason()
            );
        }
    }

    @Test
    void shouldExecuteGrantUsingAuthoritativeContext()
            throws Exception {

        var observed =
                new AtomicReference<JobExecutionContext>();

        var budget =
                new AtomicReference<Long>();

        var registry = registry(context -> {

            observed.set(context);

            budget.set(
                    context.control().remainingNanos()
            );

            return JobHandlerResult.success(
                    Map.of("completed", true)
            );
        });

        try (var engine = engine(2, registry)) {

            var grant = grant();

            var reservation =
                    engine.tryReserve().orElseThrow();

            var outcome = engine.execute(
                    grant,
                    reservation
            );

            assertTrue(outcome.successful());

            assertEquals(
                    ExecutionStatus.SUCCEEDED,
                    outcome.status()
            );

            var context = observed.get();

            assertNotNull(context);

            assertEquals(
                    grant.executionId(),
                    context.executionId()
            );

            assertEquals(
                    grant.jobId(),
                    context.jobId()
            );

            assertEquals(
                    grant.jobType(),
                    context.jobType()
            );

            assertEquals(
                    grant.priority(),
                    context.priority()
            );

            assertEquals(
                    grant.payload(),
                    context.payload()
            );

            assertEquals(
                    grant.attemptNumber(),
                    context.attemptNumber()
            );

            assertEquals(
                    grant.startedAt(),
                    context.startedAt()
            );

            // Lease has only 20 seconds remaining,
            // even though execution timeout is 60 seconds.
            assertTrue(budget.get() > 0);

            assertTrue(
                    budget.get()
                    <= TimeUnit.SECONDS.toNanos(20)
            );

            assertEquals(1, calls.get());

            awaitCapacity(engine, 2);
        }
    }

    @Test
    void shouldRejectGrantsForOtherWorkersAndInstances() {

        try (var engine =
                     engine(1, successfulRegistry())) {

            assertRejected(
                    engine,
                    grant(
                            "worker-2",
                            instanceId,
                            JobType.SIMULATION,
                            NOW.minusSeconds(5),
                            NOW.plusSeconds(20),
                            60
                    ),
                    RejectionReason.WRONG_WORKER_INSTANCE
            );

            assertRejected(
                    engine,
                    grant(
                            WORKER_ID,
                            UUID.randomUUID(),
                            JobType.SIMULATION,
                            NOW.minusSeconds(5),
                            NOW.plusSeconds(20),
                            60
                    ),
                    RejectionReason.WRONG_WORKER_INSTANCE
            );

            assertEquals(0, calls.get());

            assertEquals(1, engine.availableSlots());
        }
    }

    @Test
    void shouldRejectGrantBeforeItsStartTime() {

        try (var engine =
                     engine(1, successfulRegistry())) {

            assertRejected(
                    engine,
                    grant(
                            WORKER_ID,
                            instanceId,
                            JobType.SIMULATION,
                            NOW.plusSeconds(5),
                            NOW.plusSeconds(30),
                            60
                    ),
                    RejectionReason.GRANT_NOT_YET_VALID
            );

            assertEquals(0, calls.get());
            assertEquals(1, engine.availableSlots());
        }
    }

    @Test
    void shouldRejectExpiredLeaseBeforeHandlerInvocation() {

        try (var engine =
                     engine(1, successfulRegistry())) {

            assertRejected(
                    engine,
                    grant(
                            WORKER_ID,
                            instanceId,
                            JobType.SIMULATION,
                            NOW.minusSeconds(10),
                            NOW,
                            60
                    ),
                    RejectionReason.LEASE_EXPIRED
            );

            assertEquals(0, calls.get());
            assertEquals(1, engine.availableSlots());
        }
    }

    @Test
    void shouldRejectExpiredExecutionDeadline() {

        try (var engine =
                     engine(1, successfulRegistry())) {

            assertRejected(
                    engine,
                    grant(
                            WORKER_ID,
                            instanceId,
                            JobType.SIMULATION,
                            NOW.minusSeconds(60),
                            NOW.plusSeconds(30),
                            60
                    ),
                    RejectionReason.EXECUTION_DEADLINE_EXPIRED
            );

            assertEquals(0, calls.get());
            assertEquals(1, engine.availableSlots());
        }
    }

    @Test
    void shouldRejectUnsupportedJobType() {

        try (var engine =
                     engine(1, successfulRegistry())) {

            assertRejected(
                    engine,
                    grant(
                            WORKER_ID,
                            instanceId,
                            JobType.CHECKSUM,
                            NOW.minusSeconds(5),
                            NOW.plusSeconds(20),
                            60
                    ),
                    RejectionReason.UNSUPPORTED_JOB_TYPE
            );

            assertEquals(0, calls.get());
            assertEquals(1, engine.availableSlots());
        }
    }

    @Test
    void shouldEnforceCapacityDuringReservations() {

        try (var engine =
                     engine(2, successfulRegistry())) {

            assertEquals(2, engine.maxConcurrentJobs());

            try (
                    var first =
                            engine.tryReserve().orElseThrow();

                    var second =
                            engine.tryReserve().orElseThrow()
            ) {

                assertEquals(
                        0,
                        engine.availableSlots()
                );

                assertTrue(
                        engine.tryReserve().isEmpty()
                );

                first.close();
                first.close();

                assertEquals(
                        1,
                        engine.availableSlots()
                );
            }

            assertEquals(2, engine.availableSlots());
        }
    }

    @Test
    void shouldRejectForeignReservationWithoutReleasingIt() {

        try (
                var first =
                        engine(1, successfulRegistry());

                var second =
                        engine(1, successfulRegistry());

                var reservation =
                        first.tryReserve().orElseThrow()
        ) {

            assertThrows(
                    IllegalArgumentException.class,
                    () -> second.execute(
                            grant(),
                            reservation
                    )
            );

            assertEquals(0, first.availableSlots());
            assertEquals(1, second.availableSlots());

            assertEquals(0, calls.get());
        }
    }

    @Test
    void shouldPreventReservationReuse()
            throws Exception {

        try (var engine =
                     engine(1, successfulRegistry())) {

            var reservation =
                    engine.tryReserve().orElseThrow();

            assertTrue(
                    engine.execute(
                            grant(),
                            reservation
                    ).successful()
            );

            assertThrows(
                    IllegalStateException.class,
                    () -> engine.execute(
                            grant(),
                            reservation
                    )
            );

            assertEquals(1, calls.get());

            reservation.close();

            awaitCapacity(engine, 1);
        }
    }

    @Test
    void shouldReturnCancelledHandlerOutcome()
            throws Exception {

        var registry = registry(context -> {

            context.control().cancel();

            return JobHandlerResult.success(
                    Map.of("completed", true)
            );
        });

        try (var engine = engine(1, registry)) {

            var outcome = engine.execute(
                    grant(),
                    engine.tryReserve().orElseThrow()
            );

            assertEquals(
                    ExecutionStatus.CANCELLED,
                    outcome.status()
            );

            assertFalse(outcome.retryable());

            assertEquals(1, calls.get());

            awaitCapacity(engine, 1);
        }
    }

    @Test
    void shouldSanitizeExecutionFailure()
            throws Exception {

        var registry = registry(context -> {

            throw new JobHandlerException(
                    JobHandlerException.Code.TRANSIENT_FAILURE,
                    "private-handler-information"
            );
        });

        try (var engine = engine(1, registry)) {

            var outcome = engine.execute(
                    grant(),
                    engine.tryReserve().orElseThrow()
            );

            assertEquals(
                    ExecutionStatus.FAILED,
                    outcome.status()
            );

            assertTrue(outcome.retryable());

            assertEquals(
                    JobHandlerException.Code.TRANSIENT_FAILURE,
                    outcome.errorCode()
            );

            assertFalse(
                    outcome.errorMessage().contains(
                            "private-handler-information"
                    )
            );

            awaitCapacity(engine, 1);
        }
    }

    @Test
    void shouldRejectReservedExecutionAfterEngineShutdown() {

        try (var engine =
                     engine(1, successfulRegistry())) {

            try (var reservation =
                         engine.tryReserve().orElseThrow()) {

                engine.close();

                assertTrue(engine.isShutdown());

                assertTrue(
                        engine.tryReserve().isEmpty()
                );

                var rejection = assertThrows(
                        GrantRejectedException.class,
                        () -> engine.execute(
                                grant(),
                                reservation
                        )
                );

                assertEquals(
                        RejectionReason.ENGINE_SHUTDOWN,
                        rejection.reason()
                );

                assertEquals(0, calls.get());
                assertEquals(0, engine.availableSlots());
            }
        }
    }

    @Test
    void shouldExecuteRealSimulationHandler()
            throws Exception {

        try (var engine = engine(
                2,
                DefaultJobHandlers.createRegistry()
        )) {

            var outcome = engine.execute(
                    grant(),
                    engine.tryReserve().orElseThrow()
            );

            assertTrue(outcome.successful());

            assertEquals(
                    ExecutionStatus.SUCCEEDED,
                    outcome.status()
            );

            assertNotNull(outcome.result());

            awaitCapacity(engine, 2);
        }
    }

    private JobHandlerRegistry blockingRegistry(
            CountDownLatch entered,
            CountDownLatch release,
            CountDownLatch interrupted
    ) {

        return registry(context -> {

            entered.countDown();

            // Controlled non-cooperative handler:
            // cancellation must not release its slot
            // while the handler remains alive.
            while (true) {

                try {

                    if (!release.await(
                            15,
                            TimeUnit.SECONDS
                    )) {

                        throw new IllegalStateException(
                                "Controlled handler release timed out"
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
    }

    private void awaitInactive(
            WorkerExecutionEngine engine
    ) throws InterruptedException {

        long deadline = System.nanoTime()
                + TimeUnit.SECONDS.toNanos(5);

        while (
                (engine.activeExecutionCount() != 0
                        || engine.occupiedSlots() != 0)

                && System.nanoTime() < deadline
        ) {

            Thread.sleep(5);
        }

        assertEquals(0, engine.activeExecutionCount());
        assertEquals(0, engine.occupiedSlots());

        assertTrue(
                engine.activeExecutions().isEmpty()
        );
    }

    @Test
    void shouldTrackReservedCapacitySeparately() {

        try (var engine =
                     engine(2, successfulRegistry())) {

            try (var reservation =
                         engine.tryReserve().orElseThrow()) {

                assertEquals(1, engine.occupiedSlots());

                assertEquals(1, engine.availableSlots());

                assertEquals(
                        0,
                        engine.activeExecutionCount()
                );

                assertTrue(
                        engine.activeExecutions().isEmpty()
                );
            }

            assertEquals(0, engine.occupiedSlots());

            assertEquals(2, engine.availableSlots());
        }
    }

    @Test
    void shouldTrackActiveExecutionIdentity()
            throws Exception {

        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var interrupted = new CountDownLatch(1);

        try (var engine = engine(
                2,
                blockingRegistry(
                        entered,
                        release,
                        interrupted
                )
        )) {

            var grant = grant();

            var execution = new FutureTask<>(
                    () -> engine.execute(
                            grant,
                            engine.tryReserve().orElseThrow()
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

                assertEquals(
                        1,
                        engine.activeExecutionCount()
                );

                assertEquals(1, engine.occupiedSlots());
                assertEquals(1, engine.availableSlots());

                var snapshot =
                        engine.activeExecutions()
                                .getFirst();

                assertEquals(
                        grant.executionId(),
                        snapshot.executionId()
                );

                assertEquals(
                        grant.assignmentEventId(),
                        snapshot.assignmentEventId()
                );

                assertEquals(
                        grant.attemptId(),
                        snapshot.attemptId()
                );

                assertEquals(
                        grant.fencingToken(),
                        snapshot.fencingToken()
                );

                assertEquals(
                        grant.effectiveDeadline(),
                        snapshot.effectiveDeadline()
                );

                assertFalse(
                        snapshot.externalCancellationRequested()
                );

                assertThrows(
                        UnsupportedOperationException.class,
                        () -> engine.activeExecutions().clear()
                );

            } finally {

                release.countDown();
            }

            assertTrue(
                    execution.get(
                            5,
                            TimeUnit.SECONDS
                    ).successful()
            );

            awaitInactive(engine);
        }
    }

    @Test
    void shouldRejectConcurrentDuplicateExecution()
            throws Exception {

        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var interrupted = new CountDownLatch(1);

        try (var engine = engine(
                2,
                blockingRegistry(
                        entered,
                        release,
                        interrupted
                )
        )) {

            var grant = grant();

            var execution = new FutureTask<>(
                    () -> engine.execute(
                            grant,
                            engine.tryReserve().orElseThrow()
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

                assertRejected(
                        engine,
                        grant,
                        RejectionReason.EXECUTION_ALREADY_ACTIVE
                );

                assertEquals(1, calls.get());

                assertEquals(
                        1,
                        engine.activeExecutionCount()
                );

                assertEquals(1, engine.occupiedSlots());

                assertEquals(1, engine.availableSlots());

            } finally {

                release.countDown();
            }

            assertTrue(
                    execution.get(
                            5,
                            TimeUnit.SECONDS
                    ).successful()
            );

            awaitInactive(engine);
        }
    }

    @Test
    void shouldCancelOnlyMatchingAttemptAndFencingToken()
            throws Exception {

        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var interrupted = new CountDownLatch(1);

        try (var engine = engine(
                2,
                blockingRegistry(
                        entered,
                        release,
                        interrupted
                )
        )) {

            var grant = grant();

            var execution = new FutureTask<>(
                    () -> engine.execute(
                            grant,
                            engine.tryReserve().orElseThrow()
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

                assertFalse(
                        engine.cancel(
                                UUID.randomUUID(),
                                grant.attemptId(),
                                grant.fencingToken()
                        )
                );

                assertFalse(
                        engine.cancel(
                                grant.executionId(),
                                grant.attemptId() + 1,
                                grant.fencingToken()
                        )
                );

                assertFalse(
                        engine.cancel(
                                grant.executionId(),
                                grant.attemptId(),
                                grant.fencingToken() - 1
                        )
                );

                assertFalse(
                        engine.activeExecutions()
                                .getFirst()
                                .externalCancellationRequested()
                );

                assertTrue(
                        engine.cancel(
                                grant.executionId(),
                                grant.attemptId(),
                                grant.fencingToken()
                        )
                );

                var outcome = execution.get(
                        5,
                        TimeUnit.SECONDS
                );

                assertEquals(
                        ExecutionStatus.CANCELLED,
                        outcome.status()
                );

                assertTrue(
                        interrupted.await(
                                3,
                                TimeUnit.SECONDS
                        )
                );

                // Monitoring returned CANCELLED,
                // but the physical handler is alive.
                assertEquals(
                        1,
                        engine.activeExecutionCount()
                );

                assertEquals(1, engine.occupiedSlots());

                assertEquals(1, engine.availableSlots());

                assertTrue(
                        engine.activeExecutions()
                                .getFirst()
                                .externalCancellationRequested()
                );

                // A duplicate is still prohibited.
                assertRejected(
                        engine,
                        grant,
                        RejectionReason.EXECUTION_ALREADY_ACTIVE
                );

                assertEquals(1, calls.get());

            } finally {

                release.countDown();
            }

            awaitInactive(engine);

            assertFalse(
                    engine.cancel(
                            grant.executionId(),
                            grant.attemptId(),
                            grant.fencingToken()
                    )
            );

            assertEquals(2, engine.availableSlots());
        }
    }

    @Test
    void shouldRetainExecutionReservationDespiteCallerClose()
            throws Exception {

        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var interrupted = new CountDownLatch(1);

        try (var engine = engine(
                1,
                blockingRegistry(
                        entered,
                        release,
                        interrupted
                )
        )) {

            var reservation =
                    engine.tryReserve().orElseThrow();

            var execution = new FutureTask<>(
                    () -> engine.execute(
                            grant(),
                            reservation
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

                reservation.close();
                reservation.close();

                assertEquals(0, engine.availableSlots());

                assertEquals(1, engine.occupiedSlots());

                assertEquals(
                        1,
                        engine.activeExecutionCount()
                );

                assertTrue(
                        engine.tryReserve().isEmpty()
                );

            } finally {

                release.countDown();
            }

            assertTrue(
                    execution.get(
                            5,
                            TimeUnit.SECONDS
                    ).successful()
            );

            awaitInactive(engine);

            assertEquals(1, engine.availableSlots());
        }
    }

    private void awaitAdmissionClosed(
            WorkerExecutionEngine engine
    ) throws InterruptedException {

        long deadline = System.nanoTime()
                + TimeUnit.SECONDS.toNanos(5);

        while (!engine.isShutdown()
                && System.nanoTime() < deadline) {

            Thread.sleep(5);
        }

        assertTrue(engine.isShutdown());
    }

    @Test
    void shouldReleaseUnusedReservationsDuringShutdown() {

        try (var engine =
                     engine(3, successfulRegistry())) {

            var first =
                    engine.tryReserve().orElseThrow();

            var second =
                    engine.tryReserve().orElseThrow();

            assertEquals(2, engine.occupiedSlots());

            assertEquals(
                    DRAINED,
                    engine.shutdown(
                            Duration.ZERO,
                            Duration.ZERO
                    )
            );

            assertEquals(0, engine.occupiedSlots());

            assertEquals(0, engine.activeExecutionCount());

            assertEquals(0, engine.availableSlots());

            assertTrue(engine.tryReserve().isEmpty());

            var rejection = assertThrows(
                    GrantRejectedException.class,
                    () -> engine.execute(grant(), first)
            );

            assertEquals(
                    RejectionReason.ENGINE_SHUTDOWN,
                    rejection.reason()
            );

            first.close();
            second.close();

            assertEquals(0, engine.occupiedSlots());
        }
    }

    @Test
    void shouldAllowActiveExecutionToFinishGracefully()
            throws Exception {

        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var interrupted = new CountDownLatch(1);

        try (var engine = engine(
                2,
                blockingRegistry(
                        entered,
                        release,
                        interrupted
                )
        )) {

            var execution = new FutureTask<>(
                    () -> engine.execute(
                            grant(),
                            engine.tryReserve().orElseThrow()
                    )
            );

            Thread.ofVirtual().start(execution);

            var shutdown = new FutureTask<>(
                    () -> engine.shutdown(
                            Duration.ofSeconds(5),
                            Duration.ofSeconds(1)
                    )
            );

            try {

                assertTrue(
                        entered.await(
                                3,
                                TimeUnit.SECONDS
                        )
                );

                Thread.ofVirtual().start(shutdown);

                awaitAdmissionClosed(engine);

                assertFalse(shutdown.isDone());

                assertTrue(engine.tryReserve().isEmpty());

                assertEquals(0, engine.availableSlots());

                assertEquals(1, engine.occupiedSlots());

                assertFalse(
                        engine.activeExecutions()
                                .getFirst()
                                .externalCancellationRequested()
                );

            } finally {

                release.countDown();
            }

            assertTrue(
                    execution.get(
                            5,
                            TimeUnit.SECONDS
                    ).successful()
            );

            assertEquals(
                    DRAINED,
                    shutdown.get(
                            5,
                            TimeUnit.SECONDS
                    )
            );

            assertEquals(1L, interrupted.getCount());

            awaitInactive(engine);
        }
    }

    @Test
    void shouldCancelAndDrainCooperativeHandler()
            throws Exception {

        var entered = new CountDownLatch(1);
        var emergencyRelease = new CountDownLatch(1);

        var registry = registry(context -> {

            entered.countDown();

            try {

                emergencyRelease.await(
                        10,
                        TimeUnit.SECONDS
                );

                return JobHandlerResult.success(
                        Map.of("completed", true)
                );

            } catch (InterruptedException exception) {

                Thread.currentThread().interrupt();

                throw new JobHandlerException(
                        JobHandlerException.Code.CANCELLED,
                        "Controlled cancellation"
                );
            }
        });

        try (var engine = engine(1, registry)) {

            var execution = new FutureTask<>(
                    () -> engine.execute(
                            grant(),
                            engine.tryReserve().orElseThrow()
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

                var result = engine.shutdown(
                        Duration.ZERO,
                        Duration.ofSeconds(5)
                );

                assertEquals(
                        CANCELLED_AND_DRAINED,
                        result
                );

                assertEquals(
                        ExecutionStatus.CANCELLED,
                        execution.get(
                                5,
                                TimeUnit.SECONDS
                        ).status()
                );

                awaitInactive(engine);

            } finally {

                emergencyRelease.countDown();
            }
        }
    }

    @Test
    void shouldSuppressOfflineWhenHandlerCannotBeDrained()
            throws Exception {

        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var interrupted = new CountDownLatch(1);

        var lifecycle =
                mock(WorkerLifecycleRuntime.class);

        try (var engine = engine(
                1,
                blockingRegistry(
                        entered,
                        release,
                        interrupted
                )
        )) {

            var execution = new FutureTask<>(
                    () -> engine.execute(
                            grant(),
                            engine.tryReserve().orElseThrow()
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

                var result =
                        WorkerExecutionShutdown.stop(
                                engine,
                                lifecycle,
                                Duration.ZERO,
                                Duration.ofMillis(100)
                        );

                assertEquals(INCOMPLETE, result);

                assertFalse(result.clean());

                verify(lifecycle)
                        .suppressOfflineNotification();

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

                assertTrue(engine.tryReserve().isEmpty());

            } finally {

                release.countDown();
            }

            awaitInactive(engine);

            // Once physical execution has exited,
            // another drain check can complete.
            assertEquals(
                    DRAINED,
                    engine.shutdown(
                            Duration.ZERO,
                            Duration.ZERO
                    )
            );
        }
    }

    @Test
    void shouldPreserveShutdownInterruption() {

        try (var engine =
                     engine(1, successfulRegistry())) {

            var reservation =
                    engine.tryReserve().orElseThrow();

            Thread.currentThread().interrupt();

            try {

                assertEquals(
                        INTERRUPTED,
                        engine.shutdown(
                                Duration.ofSeconds(1),
                                Duration.ofSeconds(1)
                        )
                );

                assertTrue(
                        Thread.currentThread().isInterrupted()
                );

                assertTrue(engine.isShutdown());

                assertEquals(0, engine.occupiedSlots());

            } finally {

                Thread.interrupted();

                reservation.close();
            }
        }
    }

    @Test
    void shouldRejectInvalidShutdownTimeoutsWithoutClosingAdmission() {

        try (var engine =
                     engine(2, successfulRegistry())) {

            assertThrows(
                    IllegalArgumentException.class,
                    () -> engine.shutdown(
                            Duration.ofSeconds(-1),
                            Duration.ZERO
                    )
            );

            assertThrows(
                    IllegalArgumentException.class,
                    () -> engine.shutdown(
                            Duration.ZERO,
                            Duration.ofSeconds(61)
                    )
            );

            assertFalse(engine.isShutdown());

            assertEquals(2, engine.availableSlots());

            try (var reservation =
                         engine.tryReserve().orElseThrow()) {

                assertEquals(1, engine.occupiedSlots());
            }
        }
    }

    @Test
    void shouldPermitOfflineNotificationAfterCleanExecutionDrain() {

        var lifecycle =
                mock(WorkerLifecycleRuntime.class);

        try (var engine =
                     engine(1, successfulRegistry())) {

            assertEquals(
                    DRAINED,
                    WorkerExecutionShutdown.stop(
                            engine,
                            lifecycle,
                            Duration.ZERO,
                            Duration.ZERO
                    )
            );

            verifyNoInteractions(lifecycle);

            assertEquals(0, engine.occupiedSlots());

            assertEquals(
                    0,
                    engine.activeExecutionCount()
            );
        }
    }
}
