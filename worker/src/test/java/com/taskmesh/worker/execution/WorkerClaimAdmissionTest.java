package com.taskmesh.worker.execution;

import com.taskmesh.common.domain.JobPriority;
import com.taskmesh.common.domain.JobType;

import com.taskmesh.common.execution.HandlerExecutionOutcome;
import com.taskmesh.common.execution.JobHandlerResult;
import com.taskmesh.common.execution.WorkerExecutionGrant;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;

import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class WorkerClaimAdmissionTest {

    private WorkerExecutionEngine engine;

    private WorkerPendingResults pending;

    private WorkerExecutionCoordinator coordinator;

    private WorkerExecutionEngine.Reservation handlerSlot;

    private WorkerPendingResults.Reservation resultSlot;

    private final UUID instanceId = UUID.randomUUID();

    @BeforeEach
    void prepare() {

        engine = mock(WorkerExecutionEngine.class);

        pending = mock(WorkerPendingResults.class);

        handlerSlot = mock(
                WorkerExecutionEngine.Reservation.class
        );

        resultSlot = mock(
                WorkerPendingResults.Reservation.class
        );

        when(engine.availableSlots())
                .thenReturn(2);

        when(pending.snapshot())
                .thenReturn(
                        new WorkerPendingResults.Snapshot(
                                2,
                                0,
                                0,
                                0,
                                0,
                                true
                        )
                );

        when(pending.tryReserve(any()))
                .thenReturn(Optional.of(resultSlot));

        when(engine.tryReserve())
                .thenReturn(Optional.of(handlerSlot));

        when(handlerSlot.released())
                .thenReturn(
                        CompletableFuture.completedFuture(null)
                );

        when(engine.execute(any(), any()))
                .thenReturn(success());

        coordinator = new WorkerExecutionCoordinator(

                engine,

                pending,

                report ->
                        WorkerResultReportingClient
                                .Disposition.DURABLY_RECEIVED,

                Clock.systemUTC()
        );
    }

    private HandlerExecutionOutcome success() {

        return HandlerExecutionOutcome.success(
                JobHandlerResult.success(
                        Map.of("status", "completed")
                )
        );
    }

    private WorkerExecutionGrant grant(long attemptId) {

        Instant started = Instant.now();

        return new WorkerExecutionGrant(

                UUID.randomUUID(),

                UUID.randomUUID(),

                attemptId,

                attemptId,

                1,

                "claim-admission-worker",

                instanceId,

                1L,

                1L,

                JobType.SIMULATION,

                JobPriority.NORMAL,

                Map.of("durationMs", 500),

                30,

                started,

                started.plusSeconds(60)
        );
    }

    @Test
    void shouldNotClaimWithoutHandlerCapacity() {

        when(engine.availableSlots())
                .thenReturn(0);

        var result = coordinator.claimAndExecute(
                () -> {
                    fail("HTTP claim must not be called");
                    return Optional.empty();
                }
        );

        assertTrue(result.isEmpty());

        verify(engine, never()).tryReserve();

        verify(pending, never()).tryReserve(any());
    }

    @Test
    void shouldNotClaimWithoutResultCapacity() {

        when(pending.snapshot())
                .thenReturn(
                        new WorkerPendingResults.Snapshot(
                                2,
                                2,
                                0,
                                2,
                                0,
                                true
                        )
                );

        var result = coordinator.claimAndExecute(
                () -> {
                    fail("HTTP claim must not be called");
                    return Optional.empty();
                }
        );

        assertTrue(result.isEmpty());

        verify(engine, never()).tryReserve();
    }

    @Test
    void shouldNotReserveCapacityForEmptyClaim() {

        var result = coordinator.claimAndExecute(
                Optional::empty
        );

        assertTrue(result.isEmpty());

        verify(engine, never()).tryReserve();

        verify(pending, never()).tryReserve(any());
    }

    @Test
    void shouldExecuteAndBufferNewlyClaimedGrant() {

        var expected = grant(1L);

        var result = coordinator.claimAndExecute(
                () -> Optional.of(expected)
        ).orElseThrow();

        assertTrue(result.matchesGrant(expected));

        verify(pending).tryReserve(expected);

        verify(engine).execute(
                expected,
                handlerSlot
        );

        verify(resultSlot).complete(
                eq(result),
                any()
        );

        verify(handlerSlot).close();

        verify(resultSlot).close();
    }

    @Test
    void shouldNotReserveCapacityAfterClaimFailure() {

        assertThrows(
                IllegalStateException.class,
                () -> coordinator.claimAndExecute(
                        () -> {
                            throw new IllegalStateException(
                                    "Controlled claim failure"
                            );
                        }
                )
        );

        verify(engine, never()).tryReserve();

        verify(pending, never()).tryReserve(any());
    }

    @Test
    void shouldRejectCommittedGrantWithoutResultReservation() {

        var expected = grant(1L);

        when(pending.tryReserve(expected))
                .thenReturn(Optional.empty());

        assertThrows(
                IllegalStateException.class,
                () -> coordinator.claimAndExecute(
                        () -> Optional.of(expected)
                )
        );

        verify(engine, never()).tryReserve();
    }

    @Test
    void shouldReleaseResultReservationWhenHandlerAdmissionFails() {

        var expected = grant(1L);

        when(engine.tryReserve())
                .thenReturn(Optional.empty());

        assertThrows(
                IllegalStateException.class,
                () -> coordinator.claimAndExecute(
                        () -> Optional.of(expected)
                )
        );

        verify(resultSlot).close();

        verify(engine, never()).execute(any(), any());
    }

    @Test
    void shouldAllowSecondClaimDuringFirstHandlerExecution()
            throws Exception {

        var firstGrant = grant(1L);

        var secondGrant = grant(2L);

        var firstExecuting = new CountDownLatch(1);

        var releaseFirst = new CountDownLatch(1);

        var secondSlot = mock(
                WorkerExecutionEngine.Reservation.class
        );

        var secondResultSlot = mock(
                WorkerPendingResults.Reservation.class
        );

        when(secondSlot.released())
                .thenReturn(
                        CompletableFuture.completedFuture(null)
                );

        when(engine.tryReserve())
                .thenReturn(
                        Optional.of(handlerSlot),
                        Optional.of(secondSlot)
                );

        when(pending.tryReserve(secondGrant))
                .thenReturn(Optional.of(secondResultSlot));

        when(engine.execute(firstGrant, handlerSlot))
                .thenAnswer(invocation -> {

                    firstExecuting.countDown();

                    if (!releaseFirst.await(
                            10,
                            TimeUnit.SECONDS
                    )) {

                        throw new IllegalStateException(
                                "Controlled handler release timed out"
                        );
                    }

                    return success();
                });

        var executor =
                Executors.newFixedThreadPool(2);

        try {

            var first = executor.submit(
                    () -> coordinator.claimAndExecute(
                            () -> Optional.of(firstGrant)
                    )
            );

            assertTrue(
                    firstExecuting.await(
                            5,
                            TimeUnit.SECONDS
                    )
            );

            var second = executor.submit(
                    () -> coordinator.claimAndExecute(
                            () -> Optional.of(secondGrant)
                    )
            );

            var secondResult =
                    second.get(5, TimeUnit.SECONDS)
                            .orElseThrow();

            assertTrue(
                    secondResult.matchesGrant(secondGrant)
            );

            assertFalse(first.isDone());

            releaseFirst.countDown();

            var firstResult =
                    first.get(5, TimeUnit.SECONDS)
                            .orElseThrow();

            assertTrue(
                    firstResult.matchesGrant(firstGrant)
            );

            verify(engine).execute(
                    firstGrant,
                    handlerSlot
            );

            verify(engine).execute(
                    secondGrant,
                    secondSlot
            );

        } finally {

            releaseFirst.countDown();

            executor.shutdownNow();

            assertTrue(
                    executor.awaitTermination(
                            5,
                            TimeUnit.SECONDS
                    )
            );
        }
    }
}
