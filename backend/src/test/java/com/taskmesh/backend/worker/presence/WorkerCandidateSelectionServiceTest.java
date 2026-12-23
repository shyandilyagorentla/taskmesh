package com.taskmesh.backend.worker.presence;

import com.taskmesh.backend.entity.Worker;
import com.taskmesh.backend.repository.WorkerRepository;

import com.taskmesh.common.domain.JobType;
import com.taskmesh.common.domain.WorkerStatus;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.data.domain.PageRequest;

import java.util.List;
import java.util.UUID;

import static com.taskmesh.backend.worker.presence
        .WorkerAvailabilityPolicy.Reason.*;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class WorkerCandidateSelectionServiceTest {

    private static final List<WorkerStatus> STATUSES =
            List.of(
                    WorkerStatus.ONLINE,
                    WorkerStatus.BUSY
            );

    private static final JobType JOB_TYPE =
            JobType.SIMULATION;

    private WorkerRepository workers;

    private WorkerAvailabilityService availability;

    private WorkerCandidateSelectionService service;

    @BeforeEach
    void initialize() {

        workers = mock(WorkerRepository.class);

        availability = mock(
                WorkerAvailabilityService.class
        );

        service = new WorkerCandidateSelectionService(
                workers,
                availability
        );
    }

    private Worker worker(String workerId) {

        var worker = new Worker();

        worker.setWorkerId(workerId);
        worker.setInstanceId(UUID.randomUUID());
        worker.setStatus(WorkerStatus.ONLINE);
        worker.setMaxConcurrentJobs(4);
        worker.setActiveJobs(0);

        worker.setSupportedJobTypes(
                List.of(JOB_TYPE)
        );

        return worker;
    }

    private void discover(
            int limit,
            Worker... candidates
    ) {

        when(
                workers.findWorkersWithAvailableCapacity(
                        STATUSES,
                        PageRequest.of(0, limit)
                )
        ).thenReturn(List.of(candidates));
    }

    private void available(
            Worker worker,
            int slots
    ) {

        when(
                availability.evaluateRegisteredWorker(
                        worker,
                        JOB_TYPE
                )
        ).thenReturn(
                new WorkerAvailabilityPolicy.Decision(
                        AVAILABLE,
                        slots
                )
        );
    }

    private void unavailable(
            Worker worker,
            WorkerAvailabilityPolicy.Reason reason
    ) {

        when(
                availability.evaluateRegisteredWorker(
                        worker,
                        JOB_TYPE
                )
        ).thenReturn(
                new WorkerAvailabilityPolicy.Decision(
                        reason,
                        0
                )
        );
    }

    @Test
    void shouldRankWorkersByEffectiveCapacity() {

        var first = worker("worker-1");
        var second = worker("worker-2");
        var third = worker("worker-3");
        var fourth = worker("worker-4");

        discover(10, fourth, second, third, first);

        available(first, 4);
        available(second, 2);
        available(third, 3);
        available(fourth, 4);

        var result = service.select(JOB_TYPE, 10);

        assertEquals(
                List.of(
                        "worker-1",
                        "worker-4",
                        "worker-3",
                        "worker-2"
                ),
                result.candidates()
                        .stream()
                        .map(
                                WorkerCandidateSelectionService
                                        .Candidate::workerId
                        )
                        .toList()
        );

        assertEquals(
                first.getInstanceId(),
                result.candidates()
                        .getFirst()
                        .workerInstanceId()
        );

        assertEquals(4, result.examined());
        assertEquals(0, result.rejected());
        assertEquals(0, result.presenceLookupFailures());

        assertFalse(result.windowMayBeTruncated());
    }

    @Test
    void shouldExcludeUnavailableWorkers() {

        var healthy = worker("healthy");
        var expired = worker("expired");
        var saturated = worker("saturated");
        var draining = worker("draining");
        var unsupported = worker("unsupported");

        discover(
                10,
                healthy,
                expired,
                saturated,
                draining,
                unsupported
        );

        available(healthy, 2);

        unavailable(expired, PRESENCE_MISSING);

        unavailable(
                saturated,
                EXECUTION_CAPACITY_EXHAUSTED
        );

        unavailable(draining, ADMISSION_CLOSED);

        unavailable(
                unsupported,
                UNSUPPORTED_JOB_TYPE
        );

        var result = service.select(JOB_TYPE, 10);

        assertEquals(1, result.candidates().size());

        assertEquals(
                "healthy",
                result.candidates().getFirst().workerId()
        );

        assertEquals(5, result.examined());
        assertEquals(4, result.rejected());
    }

    @Test
    void shouldIsolatePresenceLookupFailures() {

        var healthy = worker("healthy");
        var failed = worker("failed");

        discover(10, failed, healthy);

        unavailable(failed, PRESENCE_LOOKUP_FAILED);

        available(healthy, 3);

        var result = service.select(JOB_TYPE, 10);

        assertEquals(1, result.candidates().size());

        assertEquals(
                "healthy",
                result.candidates().getFirst().workerId()
        );

        assertEquals(1, result.presenceLookupFailures());
        assertEquals(1, result.rejected());
    }

    @Test
    void shouldReturnEmptySelectionDuringRedisOutage() {

        var first = worker("worker-1");
        var second = worker("worker-2");

        discover(10, first, second);

        unavailable(first, PRESENCE_LOOKUP_FAILED);
        unavailable(second, PRESENCE_LOOKUP_FAILED);

        var result = service.select(JOB_TYPE, 10);

        assertTrue(result.candidates().isEmpty());

        assertEquals(2, result.examined());
        assertEquals(2, result.rejected());
        assertEquals(2, result.presenceLookupFailures());
    }

    @Test
    void shouldHandleNoRegisteredCandidates() {

        discover(10);

        var result = service.select(JOB_TYPE, 10);

        assertTrue(result.candidates().isEmpty());

        assertEquals(0, result.examined());
        assertEquals(0, result.rejected());

        verifyNoInteractions(availability);
    }

    @Test
    void shouldIdentifyPotentiallyTruncatedSearchWindow() {

        var first = worker("worker-1");
        var second = worker("worker-2");

        discover(2, first, second);

        available(first, 1);
        available(second, 2);

        var result = service.select(JOB_TYPE, 2);

        assertTrue(result.windowMayBeTruncated());

        verify(workers).findWorkersWithAvailableCapacity(
                STATUSES,
                PageRequest.of(0, 2)
        );
    }

    @Test
    void shouldRejectInvalidSelectionArguments() {

        assertThrows(
                IllegalArgumentException.class,
                () -> service.select(JOB_TYPE, 0)
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> service.select(JOB_TYPE, 101)
        );

        assertThrows(
                NullPointerException.class,
                () -> service.select(null, 10)
        );

        verifyNoInteractions(workers, availability);
    }

    @Test
    void shouldPropagateDatabaseFailure() {

        when(
                workers.findWorkersWithAvailableCapacity(
                        STATUSES,
                        PageRequest.of(0, 10)
                )
        ).thenThrow(
                new DataAccessResourceFailureException(
                        "PostgreSQL unavailable"
                )
        );

        assertThrows(
                DataAccessResourceFailureException.class,
                () -> service.select(JOB_TYPE, 10)
        );

        verifyNoInteractions(availability);
    }
}
