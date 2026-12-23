package com.taskmesh.backend.worker.presence;

import com.taskmesh.backend.entity.Worker;
import com.taskmesh.common.domain.JobType;
import com.taskmesh.common.domain.WorkerStatus;
import com.taskmesh.common.worker.WorkerPresenceSnapshot;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static com.taskmesh.backend.worker.presence
        .WorkerAvailabilityPolicy.Reason.*;

import static org.junit.jupiter.api.Assertions.*;

class WorkerAvailabilityPolicyTest {

    private static final String WORKER_ID =
            "availability-worker-1";

    private static final UUID INSTANCE_ID =
            UUID.fromString(
                    "11111111-2222-4333-8444-555555555555"
            );

    private Worker worker;

    @BeforeEach
    void initialize() {

        worker = new Worker();

        worker.setWorkerId(WORKER_ID);
        worker.setInstanceId(INSTANCE_ID);
        worker.setStatus(WorkerStatus.ONLINE);
        worker.setMaxConcurrentJobs(4);
        worker.setActiveJobs(0);

        worker.setSupportedJobTypes(
                List.of(JobType.SIMULATION)
        );
    }

    private WorkerPresenceSnapshot snapshot(
            int occupiedExecution,
            int pendingCapacity,
            int occupiedPending,
            boolean accepting
    ) {

        return new WorkerPresenceSnapshot(
                WORKER_ID,
                INSTANCE_ID,
                1L,
                4,
                occupiedExecution,
                pendingCapacity,
                occupiedPending,
                accepting
        );
    }

    private WorkerAvailabilityPolicy.Decision evaluate(
            WorkerPresenceSnapshot snapshot
    ) {

        return WorkerAvailabilityPolicy.evaluate(
                worker,
                JobType.SIMULATION,
                Optional.of(snapshot)
        );
    }

    private void assertUnavailable(
            WorkerAvailabilityPolicy.Reason reason,
            WorkerAvailabilityPolicy.Decision decision
    ) {

        assertFalse(decision.available());
        assertEquals(reason, decision.reason());
        assertEquals(0, decision.availableSlots());
    }

    @Test
    void shouldAcceptHealthyOnlineWorker() {

        var decision = evaluate(
                snapshot(0, 16, 0, true)
        );

        assertTrue(decision.available());
        assertEquals(AVAILABLE, decision.reason());
        assertEquals(4, decision.availableSlots());
    }

    @Test
    void shouldAcceptBusyWorkerWithRemainingCapacity() {

        worker.setStatus(WorkerStatus.BUSY);
        worker.setActiveJobs(2);

        var decision = evaluate(
                snapshot(2, 16, 2, true)
        );

        assertTrue(decision.available());
        assertEquals(2, decision.availableSlots());
    }

    @Test
    void shouldRejectUnavailableDatabaseStatuses() {

        for (WorkerStatus status : List.of(
                WorkerStatus.REGISTERING,
                WorkerStatus.DRAINING,
                WorkerStatus.OFFLINE,
                WorkerStatus.UNHEALTHY
        )) {

            worker.setStatus(status);

            assertUnavailable(
                    INVALID_WORKER_STATUS,
                    evaluate(snapshot(0, 16, 0, true))
            );
        }
    }

    @Test
    void shouldRejectUnsupportedJobType() {

        var decision = WorkerAvailabilityPolicy.evaluate(
                worker,
                JobType.CHECKSUM,
                Optional.of(snapshot(0, 16, 0, true))
        );

        assertUnavailable(
                UNSUPPORTED_JOB_TYPE,
                decision
        );
    }

    @Test
    void shouldRejectMissingPresence() {

        var decision = WorkerAvailabilityPolicy.evaluate(
                worker,
                JobType.SIMULATION,
                Optional.empty()
        );

        assertUnavailable(PRESENCE_MISSING, decision);
    }

    @Test
    void shouldRejectDifferentWorkerIdentity() {

        var presence = new WorkerPresenceSnapshot(
                "different-worker",
                INSTANCE_ID,
                1L,
                4,
                0,
                16,
                0,
                true
        );

        assertUnavailable(
                INSTANCE_MISMATCH,
                evaluate(presence)
        );
    }

    @Test
    void shouldRejectStaleWorkerInstance() {

        var presence = new WorkerPresenceSnapshot(
                WORKER_ID,
                UUID.randomUUID(),
                1L,
                4,
                0,
                16,
                0,
                true
        );

        assertUnavailable(
                INSTANCE_MISMATCH,
                evaluate(presence)
        );
    }

    @Test
    void shouldRejectCapacityMismatch() {

        var presence = new WorkerPresenceSnapshot(
                WORKER_ID,
                INSTANCE_ID,
                1L,
                8,
                0,
                16,
                0,
                true
        );

        assertUnavailable(
                CAPACITY_MISMATCH,
                evaluate(presence)
        );
    }

    @Test
    void shouldRejectClosedAdmission() {

        assertUnavailable(
                ADMISSION_CLOSED,
                evaluate(snapshot(0, 16, 0, false))
        );
    }

    @Test
    void shouldRejectExhaustedDatabaseCapacity() {

        worker.setActiveJobs(4);

        assertUnavailable(
                DATABASE_CAPACITY_EXHAUSTED,
                evaluate(snapshot(0, 16, 0, true))
        );
    }

    @Test
    void shouldRejectExhaustedExecutionCapacity() {

        assertUnavailable(
                EXECUTION_CAPACITY_EXHAUSTED,
                evaluate(snapshot(4, 16, 0, true))
        );
    }

    @Test
    void shouldRejectExhaustedResultCapacity() {

        assertUnavailable(
                RESULT_CAPACITY_EXHAUSTED,
                evaluate(snapshot(0, 16, 16, true))
        );
    }

    @Test
    void shouldLimitCapacityUsingDatabaseReservations() {

        worker.setActiveJobs(3);

        var decision = evaluate(
                snapshot(0, 16, 0, true)
        );

        assertTrue(decision.available());
        assertEquals(1, decision.availableSlots());
    }

    @Test
    void shouldLimitCapacityUsingExecutionOccupancy() {

        var decision = evaluate(
                snapshot(3, 16, 0, true)
        );

        assertTrue(decision.available());
        assertEquals(1, decision.availableSlots());
    }

    @Test
    void shouldLimitCapacityUsingPendingResultOccupancy() {

        var decision = evaluate(
                snapshot(0, 16, 15, true)
        );

        assertTrue(decision.available());
        assertEquals(1, decision.availableSlots());
    }

    @Test
    void shouldRejectInvalidRegisteredCapacity() {

        worker.setActiveJobs(-1);

        assertUnavailable(
                INVALID_REGISTERED_CAPACITY,
                evaluate(snapshot(0, 16, 0, true))
        );

        worker.setActiveJobs(5);

        assertUnavailable(
                INVALID_REGISTERED_CAPACITY,
                evaluate(snapshot(0, 16, 0, true))
        );

        worker.setActiveJobs(0);
        worker.setMaxConcurrentJobs(0);

        assertUnavailable(
                INVALID_REGISTERED_CAPACITY,
                evaluate(snapshot(0, 16, 0, true))
        );

        worker.setMaxConcurrentJobs(65);

        assertUnavailable(
                INVALID_REGISTERED_CAPACITY,
                evaluate(snapshot(0, 16, 0, true))
        );
    }
}
