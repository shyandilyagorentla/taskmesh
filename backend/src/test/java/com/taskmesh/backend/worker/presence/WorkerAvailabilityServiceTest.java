package com.taskmesh.backend.worker.presence;

import com.taskmesh.backend.entity.Worker;
import com.taskmesh.backend.repository.WorkerRepository;
import com.taskmesh.common.domain.JobType;
import com.taskmesh.common.domain.WorkerStatus;
import com.taskmesh.common.worker.WorkerPresenceSnapshot;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.dao.DataAccessResourceFailureException;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static com.taskmesh.backend.worker.presence
        .WorkerAvailabilityPolicy.Reason.*;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class WorkerAvailabilityServiceTest {

    private static final String WORKER_ID =
            "availability-worker-1";

    private static final UUID INSTANCE_ID =
            UUID.fromString(
                    "11111111-2222-4333-8444-555555555555"
            );

    private WorkerRepository workers;

    private WorkerPresenceRedisRepository presence;

    private WorkerAvailabilityService service;

    private Worker worker;

    @BeforeEach
    void initialize() {

        workers = mock(WorkerRepository.class);

        presence = mock(
                WorkerPresenceRedisRepository.class
        );

        service = new WorkerAvailabilityService(
                workers,
                presence
        );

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

    private void registerWorker() {

        when(workers.findByWorkerId(WORKER_ID))
                .thenReturn(Optional.of(worker));
    }

    private WorkerPresenceSnapshot snapshot(
            int occupiedExecution,
            int occupiedPending,
            boolean accepting
    ) {

        return new WorkerPresenceSnapshot(
                WORKER_ID,
                INSTANCE_ID,
                1L,
                4,
                occupiedExecution,
                16,
                occupiedPending,
                accepting
        );
    }

    private void publishPresence(
            WorkerPresenceSnapshot snapshot
    ) {

        when(presence.find(WORKER_ID, INSTANCE_ID))
                .thenReturn(Optional.of(snapshot));
    }

    private WorkerAvailabilityPolicy.Decision evaluate() {

        return service.evaluate(
                WORKER_ID,
                JobType.SIMULATION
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
    void shouldReturnAvailableWorker() {

        registerWorker();

        publishPresence(snapshot(0, 0, true));

        var decision = evaluate();

        assertTrue(decision.available());
        assertEquals(AVAILABLE, decision.reason());
        assertEquals(4, decision.availableSlots());

        verify(workers).findByWorkerId(WORKER_ID);

        verify(presence).find(
                WORKER_ID,
                INSTANCE_ID
        );
    }

    @Test
    void shouldRejectUnknownWorkerWithoutRedisLookup() {

        when(workers.findByWorkerId(WORKER_ID))
                .thenReturn(Optional.empty());

        assertUnavailable(
                WORKER_NOT_FOUND,
                evaluate()
        );

        verifyNoInteractions(presence);
    }

    @Test
    void shouldRejectOfflineWorkerWithoutRedisLookup() {

        worker.setStatus(WorkerStatus.OFFLINE);

        registerWorker();

        assertUnavailable(
                INVALID_WORKER_STATUS,
                evaluate()
        );

        verifyNoInteractions(presence);
    }

    @Test
    void shouldRejectDrainingWorkerWithoutRedisLookup() {

        worker.setStatus(WorkerStatus.DRAINING);

        registerWorker();

        assertUnavailable(
                INVALID_WORKER_STATUS,
                evaluate()
        );

        verifyNoInteractions(presence);
    }

    @Test
    void shouldRejectUnsupportedJobWithoutRedisLookup() {

        registerWorker();

        var decision = service.evaluate(
                WORKER_ID,
                JobType.CHECKSUM
        );

        assertUnavailable(
                UNSUPPORTED_JOB_TYPE,
                decision
        );

        verifyNoInteractions(presence);
    }

    @Test
    void shouldRejectExpiredPresence() {

        registerWorker();

        when(presence.find(WORKER_ID, INSTANCE_ID))
                .thenReturn(Optional.empty());

        assertUnavailable(
                PRESENCE_MISSING,
                evaluate()
        );
    }

    @Test
    void shouldRejectClosedAdmission() {

        registerWorker();

        publishPresence(snapshot(0, 0, false));

        assertUnavailable(
                ADMISSION_CLOSED,
                evaluate()
        );
    }

    @Test
    void shouldRespectExecutionCapacity() {

        registerWorker();

        publishPresence(snapshot(3, 0, true));

        var decision = evaluate();

        assertTrue(decision.available());
        assertEquals(1, decision.availableSlots());
    }

    @Test
    void shouldRespectPendingResultCapacity() {

        registerWorker();

        publishPresence(snapshot(0, 16, true));

        assertUnavailable(
                RESULT_CAPACITY_EXHAUSTED,
                evaluate()
        );
    }

    @Test
    void shouldRespectDatabaseCapacity() {

        worker.setActiveJobs(3);

        registerWorker();

        publishPresence(snapshot(0, 0, true));

        var decision = evaluate();

        assertTrue(decision.available());
        assertEquals(1, decision.availableSlots());
    }

    @Test
    void shouldFailClosedDuringRedisOutage() {

        registerWorker();

        when(presence.find(WORKER_ID, INSTANCE_ID))
                .thenThrow(
                        new DataAccessResourceFailureException(
                                "Redis unavailable"
                        )
                );

        assertUnavailable(
                PRESENCE_LOOKUP_FAILED,
                evaluate()
        );
    }

    @Test
    void shouldFailClosedForInconsistentRedisState() {

        registerWorker();

        when(presence.find(WORKER_ID, INSTANCE_ID))
                .thenThrow(
                        new IllegalStateException(
                                "Inconsistent presence state"
                        )
                );

        assertUnavailable(
                PRESENCE_LOOKUP_FAILED,
                evaluate()
        );
    }

    @Test
    void shouldFailClosedForMalformedPresence() {

        registerWorker();

        when(presence.find(WORKER_ID, INSTANCE_ID))
                .thenThrow(
                        new IllegalArgumentException(
                                "Invalid presence payload"
                        )
                );

        assertUnavailable(
                PRESENCE_LOOKUP_FAILED,
                evaluate()
        );
    }

    @Test
    void shouldRecoverAutomaticallyAfterRedisOutage() {

        registerWorker();

        when(presence.find(WORKER_ID, INSTANCE_ID))
                .thenThrow(
                        new DataAccessResourceFailureException(
                                "Redis unavailable"
                        )
                )
                .thenReturn(
                        Optional.of(snapshot(0, 0, true))
                );

        assertUnavailable(
                PRESENCE_LOOKUP_FAILED,
                evaluate()
        );

        var recovered = evaluate();

        assertTrue(recovered.available());
        assertEquals(4, recovered.availableSlots());
    }

    @Test
    void shouldRejectStaleInstancePresence() {

        registerWorker();

        publishPresence(
                new WorkerPresenceSnapshot(
                        WORKER_ID,
                        UUID.randomUUID(),
                        1L,
                        4,
                        0,
                        16,
                        0,
                        true
                )
        );

        assertUnavailable(
                INSTANCE_MISMATCH,
                evaluate()
        );
    }

    @Test
    void shouldRejectBlankWorkerIdentity() {

        assertThrows(
                IllegalArgumentException.class,
                () -> service.evaluate(
                        " ",
                        JobType.SIMULATION
                )
        );

        verifyNoInteractions(workers, presence);
    }

    @Test
    void shouldNotHideDatabaseFailures() {

        when(workers.findByWorkerId(WORKER_ID))
                .thenThrow(
                        new DataAccessResourceFailureException(
                                "PostgreSQL unavailable"
                        )
                );

        assertThrows(
                DataAccessResourceFailureException.class,
                this::evaluate
        );

        verifyNoInteractions(presence);
    }
}
