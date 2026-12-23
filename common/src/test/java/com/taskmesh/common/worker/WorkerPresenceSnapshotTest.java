package com.taskmesh.common.worker;

import org.junit.jupiter.api.Test;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class WorkerPresenceSnapshotTest {

    private static final UUID INSTANCE_ID =
            UUID.randomUUID();

    private WorkerPresenceSnapshot snapshot(
            int executionCapacity,
            int occupiedExecution,
            int pendingCapacity,
            int occupiedPending,
            boolean accepting
    ) {

        return new WorkerPresenceSnapshot(
                "worker-1",
                INSTANCE_ID,
                1L,
                executionCapacity,
                occupiedExecution,
                pendingCapacity,
                occupiedPending,
                accepting
        );
    }

    @Test
    void shouldRepresentValidWorkerPresence() {

        var presence = snapshot(8, 3, 16, 5, true);

        assertEquals("worker-1", presence.workerId());

        assertEquals(
                INSTANCE_ID,
                presence.workerInstanceId()
        );

        assertEquals(1L, presence.heartbeatSequence());

        assertEquals(5, presence.freeExecutionSlots());

        assertEquals(11, presence.freePendingResultSlots());

        assertEquals(5, presence.availableExecutionSlots());

        assertTrue(presence.hasAvailableCapacity());
    }

    @Test
    void shouldLimitCapacityByExecutionSlots() {

        var presence = snapshot(4, 3, 16, 0, true);

        assertEquals(1, presence.availableExecutionSlots());

        assertTrue(presence.hasAvailableCapacity());
    }

    @Test
    void shouldLimitCapacityByPendingResultStorage() {

        var presence = snapshot(8, 0, 4, 3, true);

        assertEquals(8, presence.freeExecutionSlots());

        assertEquals(1, presence.availableExecutionSlots());
    }

    @Test
    void shouldAdvertiseZeroWhenEitherResourceIsFull() {

        assertEquals(
                0,
                snapshot(4, 4, 8, 0, true)
                        .availableExecutionSlots()
        );

        assertEquals(
                0,
                snapshot(4, 0, 8, 8, true)
                        .availableExecutionSlots()
        );

        assertFalse(
                snapshot(4, 0, 8, 8, true)
                        .hasAvailableCapacity()
        );
    }

    @Test
    void shouldAdvertiseZeroWhenAdmissionIsClosed() {

        var presence = snapshot(8, 0, 16, 0, false);

        assertEquals(8, presence.freeExecutionSlots());

        assertEquals(16, presence.freePendingResultSlots());

        assertEquals(0, presence.availableExecutionSlots());

        assertFalse(presence.hasAvailableCapacity());
    }

    @Test
    void shouldRejectInvalidWorkerIdentity() {

        for (String invalid : new String[]{
                "",
                " worker-1",
                "worker/1",
                "-worker",
                "worker:1",
                "a".repeat(101)
        }) {

            assertThrows(
                    IllegalArgumentException.class,

                    () -> new WorkerPresenceSnapshot(
                            invalid,
                            INSTANCE_ID,
                            1L,
                            4,
                            0,
                            8,
                            0,
                            true
                    )
            );
        }
    }

    @Test
    void shouldRejectMissingOrNilInstanceIdentity() {

        assertThrows(
                NullPointerException.class,

                () -> new WorkerPresenceSnapshot(
                        "worker-1",
                        null,
                        1L,
                        4,
                        0,
                        8,
                        0,
                        true
                )
        );

        assertThrows(
                IllegalArgumentException.class,

                () -> new WorkerPresenceSnapshot(
                        "worker-1",
                        new UUID(0L, 0L),
                        1L,
                        4,
                        0,
                        8,
                        0,
                        true
                )
        );
    }

    @Test
    void shouldRequirePositiveHeartbeatSequence() {

        for (long sequence : new long[]{0L, -1L}) {

            assertThrows(
                    IllegalArgumentException.class,

                    () -> new WorkerPresenceSnapshot(
                            "worker-1",
                            INSTANCE_ID,
                            sequence,
                            4,
                            0,
                            8,
                            0,
                            true
                    )
            );
        }

        var presence = new WorkerPresenceSnapshot(
                "worker-1",
                INSTANCE_ID,
                Long.MAX_VALUE,
                4,
                0,
                8,
                0,
                true
        );

        assertEquals(
                Long.MAX_VALUE,
                presence.heartbeatSequence()
        );
    }

    @Test
    void shouldValidateCapacityAndOccupancyBoundaries() {

        assertThrows(
                IllegalArgumentException.class,
                () -> snapshot(0, 0, 8, 0, true)
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> snapshot(65, 0, 8, 0, true)
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> snapshot(4, -1, 8, 0, true)
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> snapshot(4, 5, 8, 0, true)
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> snapshot(4, 0, 0, 0, true)
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> snapshot(4, 0, 1025, 0, true)
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> snapshot(4, 0, 8, -1, true)
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> snapshot(4, 0, 8, 9, true)
        );

        assertEquals(
                64,
                snapshot(64, 0, 1024, 0, true)
                        .availableExecutionSlots()
        );
    }

    @Test
    void shouldDistinguishWorkerIdentityAndIncarnation() {

        var presence = snapshot(4, 0, 8, 0, true);

        assertTrue(
                presence.targets(
                        "worker-1",
                        INSTANCE_ID
                )
        );

        assertFalse(
                presence.targets(
                        "worker-2",
                        INSTANCE_ID
                )
        );

        assertFalse(
                presence.targets(
                        "worker-1",
                        UUID.randomUUID()
                )
        );

        assertFalse(
                presence.targets(null, null)
        );
    }
}
