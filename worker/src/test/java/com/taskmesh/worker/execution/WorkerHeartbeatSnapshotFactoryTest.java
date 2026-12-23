package com.taskmesh.worker.execution;

import com.taskmesh.common.worker.WorkerPresenceSnapshot;
import com.taskmesh.worker.registration.WorkerLifecycleRuntime;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.UUID;

import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class WorkerHeartbeatSnapshotFactoryTest {

    private static final String WORKER_ID = "worker-1";

    private static final UUID INSTANCE_ID =
            UUID.randomUUID();

    private WorkerExecutionRuntime runtime;

    private WorkerHeartbeatSnapshotFactory factory;

    @BeforeEach
    void setup() {

        runtime = mock(
                WorkerExecutionRuntime.class
        );

        factory = new WorkerHeartbeatSnapshotFactory(
                WORKER_ID,
                INSTANCE_ID,
                4,
                runtime
        );

        when(runtime.capacitySnapshot())
                .thenReturn(
                        capacity(1, 8, 2, true)
                );
    }

    private static WorkerExecutionRuntime.CapacitySnapshot
    capacity(
            int occupied,
            int pendingCapacity,
            int pendingOccupied,
            boolean accepting
    ) {

        return new WorkerExecutionRuntime.CapacitySnapshot(
                occupied,
                pendingCapacity,
                pendingOccupied,
                accepting
        );
    }

    @Test
    void shouldGenerateSnapshotWithRegisteredIdentity() {

        var snapshot = factory.nextSnapshot();

        assertEquals(
                WORKER_ID,
                snapshot.workerId()
        );

        assertEquals(
                INSTANCE_ID,
                snapshot.workerInstanceId()
        );

        assertEquals(
                1L,
                snapshot.heartbeatSequence()
        );

        assertEquals(4, snapshot.maxConcurrentJobs());

        assertEquals(1, snapshot.occupiedExecutionSlots());

        assertEquals(8, snapshot.pendingResultCapacity());

        assertEquals(2, snapshot.occupiedPendingResultSlots());

        assertEquals(3, snapshot.availableExecutionSlots());

        assertTrue(snapshot.acceptingWork());
    }

    @Test
    void shouldGenerateMonotonicallyIncreasingSequences() {

        assertEquals(
                0L,
                factory.lastSequence()
        );

        for (long sequence = 1; sequence <= 100; sequence++) {

            assertEquals(
                    sequence,
                    factory.nextSnapshot()
                            .heartbeatSequence()
            );
        }

        assertEquals(
                100L,
                factory.lastSequence()
        );
    }

    @Test
    void shouldMeasureUpdatedCapacityForEveryHeartbeat() {

        var first = factory.nextSnapshot();

        assertEquals(
                3,
                first.availableExecutionSlots()
        );

        when(runtime.capacitySnapshot())
                .thenReturn(
                        capacity(3, 8, 7, true)
                );

        var second = factory.nextSnapshot();

        assertEquals(
                2L,
                second.heartbeatSequence()
        );

        assertEquals(
                1,
                second.availableExecutionSlots()
        );

        assertEquals(
                3,
                first.availableExecutionSlots()
        );
    }

    @Test
    void shouldAdvertiseZeroWhenAdmissionIsClosed() {

        when(runtime.capacitySnapshot())
                .thenReturn(
                        capacity(0, 8, 0, false)
                );

        var snapshot = factory.nextSnapshot();

        assertFalse(snapshot.acceptingWork());

        assertEquals(
                0,
                snapshot.availableExecutionSlots()
        );
    }

    @Test
    void shouldAccountForPendingResultBackpressure() {

        when(runtime.capacitySnapshot())
                .thenReturn(
                        capacity(0, 8, 8, true)
                );

        var snapshot = factory.nextSnapshot();

        assertEquals(4, snapshot.freeExecutionSlots());

        assertEquals(0, snapshot.freePendingResultSlots());

        assertEquals(0, snapshot.availableExecutionSlots());
    }

    @Test
    void shouldAllocateUniqueSequencesAcrossConcurrentCallers()
            throws Exception {

        try (var executor =
                     Executors.newVirtualThreadPerTaskExecutor()) {

            List<Future<WorkerPresenceSnapshot>> futures =
                    new ArrayList<>();

            for (int i = 0; i < 64; i++) {

                futures.add(
                        executor.submit(
                                factory::nextSnapshot
                        )
                );
            }

            var sequences = new HashSet<Long>();

            for (var future : futures) {

                var snapshot = future.get(
                        5,
                        TimeUnit.SECONDS
                );

                assertTrue(
                        sequences.add(
                                snapshot.heartbeatSequence()
                        )
                );

                assertTrue(
                        snapshot.targets(
                                WORKER_ID,
                                INSTANCE_ID
                        )
                );
            }

            assertEquals(64, sequences.size());

            for (long sequence = 1; sequence <= 64; sequence++) {

                assertTrue(
                        sequences.contains(sequence)
                );
            }

            assertEquals(
                    64L,
                    factory.lastSequence()
            );
        }
    }

    @Test
    void shouldNotConsumeSequenceWhenSnapshotGenerationFails() {

        when(runtime.capacitySnapshot())
                .thenReturn(
                        capacity(5, 8, 0, true)
                );

        assertThrows(
                IllegalArgumentException.class,
                factory::nextSnapshot
        );

        assertEquals(
                0L,
                factory.lastSequence()
        );

        when(runtime.capacitySnapshot())
                .thenReturn(
                        capacity(1, 8, 2, true)
                );

        assertEquals(
                1L,
                factory.nextSnapshot()
                        .heartbeatSequence()
        );
    }

    @Test
    void shouldRejectSequenceOverflowWithoutWrapping() {

        var nearLimit =
                new WorkerHeartbeatSnapshotFactory(
                        WORKER_ID,
                        INSTANCE_ID,
                        4,
                        runtime,
                        Long.MAX_VALUE - 1
                );

        assertEquals(
                Long.MAX_VALUE,
                nearLimit.nextSnapshot()
                        .heartbeatSequence()
        );

        assertThrows(
                ArithmeticException.class,
                nearLimit::nextSnapshot
        );

        assertEquals(
                Long.MAX_VALUE,
                nearLimit.lastSequence()
        );
    }

    @Test
    void shouldMeasurePhysicalOccupancyAndPendingReservations() {

        var engine = mock(
                WorkerExecutionEngine.class
        );

        var pending = mock(
                WorkerPendingResults.class
        );

        var buffer = mock(
                WorkerPendingResults.Snapshot.class
        );

        var lifecycle = mock(
                WorkerLifecycleRuntime.class
        );

        when(engine.occupiedSlots())
                .thenReturn(2, 3);

        when(pending.snapshot())
                .thenReturn(buffer);

        when(buffer.capacity())
                .thenReturn(8);

        when(buffer.occupied())
                .thenReturn(5);

        when(buffer.accepting())
                .thenReturn(true);

        when(lifecycle.isOnline())
                .thenReturn(true);

        var actualRuntime =
                new WorkerExecutionRuntime(
                        engine,
                        pending,
                        mock(
                                WorkerExecutionCoordinator.class
                        ),
                        mock(
                                WorkerResultRetryRuntime.class
                        ),
                        lifecycle
                );

        actualRuntime.run(null);

        var measurement =
                actualRuntime.capacitySnapshot();

        assertEquals(
                3,
                measurement.occupiedExecutionSlots()
        );

        assertEquals(
                8,
                measurement.pendingResultCapacity()
        );

        assertEquals(
                5,
                measurement.occupiedPendingResultSlots()
        );

        assertTrue(
                measurement.acceptingWork()
        );

        verify(engine, times(2))
                .occupiedSlots();
    }

    @Test
    void shouldCloseAdvertisedAdmissionWhenRuntimeOrBufferIsUnavailable() {

        var engine = mock(
                WorkerExecutionEngine.class
        );

        var pending = mock(
                WorkerPendingResults.class
        );

        var buffer = mock(
                WorkerPendingResults.Snapshot.class
        );

        var lifecycle = mock(
                WorkerLifecycleRuntime.class
        );

        when(engine.occupiedSlots())
                .thenReturn(0);

        when(pending.snapshot())
                .thenReturn(buffer);

        when(buffer.capacity())
                .thenReturn(8);

        when(buffer.occupied())
                .thenReturn(0);

        when(buffer.accepting())
                .thenReturn(true);

        when(lifecycle.isOnline())
                .thenReturn(true);

        var actualRuntime =
                new WorkerExecutionRuntime(
                        engine,
                        pending,
                        mock(
                                WorkerExecutionCoordinator.class
                        ),
                        mock(
                                WorkerResultRetryRuntime.class
                        ),
                        lifecycle
                );

        assertFalse(
                actualRuntime.capacitySnapshot()
                        .acceptingWork()
        );

        actualRuntime.run(null);

        assertTrue(
                actualRuntime.capacitySnapshot()
                        .acceptingWork()
        );

        when(buffer.accepting())
                .thenReturn(false);

        assertFalse(
                actualRuntime.capacitySnapshot()
                        .acceptingWork()
        );

        when(buffer.accepting())
                .thenReturn(true);

        when(lifecycle.isOnline())
                .thenReturn(false);

        assertFalse(
                actualRuntime.capacitySnapshot()
                        .acceptingWork()
        );
    }
}
