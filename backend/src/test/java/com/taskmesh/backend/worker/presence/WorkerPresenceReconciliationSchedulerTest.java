package com.taskmesh.backend.worker.presence;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.dao.DataAccessResourceFailureException;

import java.util.Map;

import static com.taskmesh.backend.worker.presence
        .WorkerPresenceReconciliationPolicy.Outcome.*;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class WorkerPresenceReconciliationSchedulerTest {

    private WorkerPresenceReconciliationBatchService
            batches;

    private WorkerPresenceReconciliationScheduler
            scheduler;

    @BeforeEach
    void initialize() {

        batches = mock(
                WorkerPresenceReconciliationBatchService.class
        );

        scheduler =
                new WorkerPresenceReconciliationScheduler(
                        batches,
                        10
                );
    }

    private WorkerPresenceReconciliationBatchService.BatchResult
    healthyResult() {

        return new WorkerPresenceReconciliationBatchService
                .BatchResult(
                        2,
                        2,
                        0,
                        0,
                        Map.of(CONSISTENT, 2),
                        0L,
                        true
                );
    }

    @Test
    void shouldExecuteConfiguredBatchSize() {

        when(batches.runBatch(10))
                .thenReturn(healthyResult());

        scheduler.runScheduledBatch();

        verify(batches).runBatch(10);

        verifyNoMoreInteractions(batches);
    }

    @Test
    void shouldHandleDegradedReconciliationResults() {

        var degraded =
                new WorkerPresenceReconciliationBatchService
                        .BatchResult(
                                4,
                                3,
                                0,
                                1,

                                Map.of(
                                        LOOKUP_FAILED, 1,
                                        MISSING_BEYOND_GRACE, 1,
                                        CONSISTENT, 1
                                ),

                                0L,
                                true
                        );

        when(batches.runBatch(10))
                .thenReturn(degraded);

        assertDoesNotThrow(
                scheduler::runScheduledBatch
        );

        verify(batches).runBatch(10);
    }

    @Test
    void shouldContinueAfterInfrastructureFailure() {

        when(batches.runBatch(10))
                .thenThrow(
                        new DataAccessResourceFailureException(
                                "PostgreSQL unavailable"
                        )
                )
                .thenReturn(healthyResult());

        assertDoesNotThrow(
                scheduler::runScheduledBatch
        );

        assertDoesNotThrow(
                scheduler::runScheduledBatch
        );

        verify(batches, times(2))
                .runBatch(10);
    }

    @Test
    void shouldRejectInvalidBatchSizes() {

        assertThrows(
                IllegalArgumentException.class,

                () -> new WorkerPresenceReconciliationScheduler(
                        batches,
                        0
                )
        );

        assertThrows(
                IllegalArgumentException.class,

                () -> new WorkerPresenceReconciliationScheduler(
                        batches,
                        101
                )
        );

        verifyNoInteractions(batches);
    }

    @Test
    void shouldAcceptValidBatchSizeBoundaries() {

        when(batches.runBatch(1))
                .thenReturn(healthyResult());

        when(batches.runBatch(100))
                .thenReturn(healthyResult());

        var minimum =
                new WorkerPresenceReconciliationScheduler(
                        batches,
                        1
                );

        var maximum =
                new WorkerPresenceReconciliationScheduler(
                        batches,
                        100
                );

        minimum.runScheduledBatch();

        maximum.runScheduledBatch();

        verify(batches).runBatch(1);

        verify(batches).runBatch(100);
    }
}
