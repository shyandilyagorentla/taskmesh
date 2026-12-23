package com.taskmesh.backend.worker.presence;

import com.taskmesh.common.domain.WorkerStatus;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static com.taskmesh.backend.worker.presence
        .WorkerPresenceReconciliationPolicy.Outcome.*;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class WorkerPresenceReconciliationBatchServiceTest {

    private JdbcTemplate jdbc;

    private WorkerPresenceReconciliationService
            reconciliation;

    private WorkerPresenceReconciliationBatchService
            service;

    @BeforeEach
    void initialize() {

        jdbc = mock(JdbcTemplate.class);

        reconciliation = mock(
                WorkerPresenceReconciliationService.class
        );

        service =
                new WorkerPresenceReconciliationBatchService(
                        jdbc,
                        reconciliation
                );
    }

    private WorkerPresenceReconciliationBatchService
            .WorkerReference worker(
                    long id,
                    String workerId
            ) {

        return new WorkerPresenceReconciliationBatchService
                .WorkerReference(id, workerId);
    }

    private void discover(
            long cursor,
            int limit,

            WorkerPresenceReconciliationBatchService
                    .WorkerReference... workers
    ) {

        when(jdbc.query(
                eq(
                        WorkerPresenceReconciliationBatchService
                                .DISCOVER_WORKERS_SQL
                ),

                org.mockito.ArgumentMatchers
                        .<RowMapper<
                                WorkerPresenceReconciliationBatchService
                                        .WorkerReference
                        >>any(),

                eq(cursor),
                eq(limit)

        )).thenReturn(List.of(workers));
    }

    private void report(
            String workerId,
            WorkerPresenceReconciliationPolicy.Outcome outcome
    ) {

        var report =
                new WorkerPresenceReconciliationService
                        .Report(
                                workerId,
                                UUID.randomUUID(),
                                WorkerStatus.ONLINE,
                                1L,
                                Instant.now(),
                                Instant.now(),
                                outcome
                        );

        when(reconciliation.reconcile(workerId))
                .thenReturn(Optional.of(report));
    }

    @Test
    void shouldAggregateReconciliationOutcomes() {

        discover(
                0L,
                10,
                worker(1L, "worker-a"),
                worker(2L, "worker-b"),
                worker(3L, "worker-c"),
                worker(4L, "worker-d")
        );

        report("worker-a", CONSISTENT);

        report("worker-b", CONSISTENT);

        report(
                "worker-c",
                MISSING_BEYOND_GRACE
        );

        report("worker-d", LOOKUP_FAILED);

        var result = service.runBatch(10);

        assertEquals(4, result.discovered());
        assertEquals(4, result.reconciled());
        assertEquals(0, result.disappeared());
        assertEquals(0, result.failed());

        assertEquals(2, result.count(CONSISTENT));

        assertEquals(
                1,
                result.count(MISSING_BEYOND_GRACE)
        );

        assertEquals(
                1,
                result.count(LOOKUP_FAILED)
        );

        assertEquals(
                0,
                result.count(INSTANCE_MISMATCH)
        );

        assertTrue(result.sweepCompleted());
        assertEquals(0L, result.nextCursor());
    }

    @Test
    void shouldAdvanceCursorAndRestartCompletedSweep() {

        discover(
                0L,
                2,
                worker(10L, "worker-a"),
                worker(20L, "worker-b")
        );

        discover(
                20L,
                2,
                worker(30L, "worker-c")
        );

        report("worker-a", CONSISTENT);
        report("worker-b", CONSISTENT);
        report("worker-c", CONSISTENT);

        var first = service.runBatch(2);

        assertFalse(first.sweepCompleted());
        assertEquals(20L, first.nextCursor());

        var second = service.runBatch(2);

        assertTrue(second.sweepCompleted());
        assertEquals(0L, second.nextCursor());
        assertEquals(1, second.discovered());

        var restarted = service.runBatch(2);

        assertEquals(2, restarted.discovered());
        assertEquals(20L, restarted.nextCursor());

        verify(reconciliation, times(2))
                .reconcile("worker-a");

        verify(reconciliation, times(2))
                .reconcile("worker-b");

        verify(reconciliation)
                .reconcile("worker-c");
    }

    @Test
    void shouldResetCursorAfterEmptyFinalBatch() {

        discover(
                0L,
                1,
                worker(10L, "worker-a")
        );

        discover(10L, 1);

        report("worker-a", CONSISTENT);

        var first = service.runBatch(1);

        assertEquals(10L, first.nextCursor());

        assertFalse(first.sweepCompleted());

        var empty = service.runBatch(1);

        assertEquals(0, empty.discovered());

        assertEquals(0, empty.reconciled());

        assertTrue(empty.sweepCompleted());

        assertEquals(0L, empty.nextCursor());

        assertTrue(empty.outcomes().isEmpty());

        verify(reconciliation)
                .reconcile("worker-a");
    }

    @Test
    void shouldIsolateIndividualWorkerFailure() {

        discover(
                0L,
                3,
                worker(1L, "worker-a"),
                worker(2L, "worker-b"),
                worker(3L, "worker-c")
        );

        report("worker-a", CONSISTENT);

        when(reconciliation.reconcile("worker-b"))
                .thenThrow(
                        new DataAccessResourceFailureException(
                                "Worker reconciliation failed"
                        )
                );

        report("worker-c", CONSISTENT);

        var result = service.runBatch(3);

        assertEquals(3, result.discovered());

        assertEquals(2, result.reconciled());

        assertEquals(1, result.failed());

        assertEquals(2, result.count(CONSISTENT));

        assertEquals(3L, result.nextCursor());

        assertFalse(result.sweepCompleted());

        verify(reconciliation)
                .reconcile("worker-c");
    }

    @Test
    void shouldHandleWorkerRemovedAfterDiscovery() {

        discover(
                0L,
                10,
                worker(1L, "worker-removed"),
                worker(2L, "worker-present")
        );

        when(
                reconciliation.reconcile(
                        "worker-removed"
                )
        ).thenReturn(Optional.empty());

        report(
                "worker-present",
                CONSISTENT
        );

        var result = service.runBatch(10);

        assertEquals(2, result.discovered());

        assertEquals(1, result.reconciled());

        assertEquals(1, result.disappeared());

        assertEquals(0, result.failed());

        assertTrue(result.sweepCompleted());
    }

    @Test
    void shouldPreserveCursorWhenDiscoveryFails() {

        discover(
                0L,
                1,
                worker(10L, "worker-a")
        );

        report("worker-a", CONSISTENT);

        assertEquals(
                10L,
                service.runBatch(1).nextCursor()
        );

        when(jdbc.query(
                eq(
                        WorkerPresenceReconciliationBatchService
                                .DISCOVER_WORKERS_SQL
                ),

                org.mockito.ArgumentMatchers
                        .<RowMapper<
                                WorkerPresenceReconciliationBatchService
                                        .WorkerReference
                        >>any(),

                eq(10L),
                eq(1)

        )).thenThrow(
                new DataAccessResourceFailureException(
                        "PostgreSQL unavailable"
                )
        );

        assertThrows(
                DataAccessResourceFailureException.class,

                () -> service.runBatch(1)
        );

        discover(
                10L,
                1,
                worker(20L, "worker-b")
        );

        report("worker-b", CONSISTENT);

        var recovered = service.runBatch(1);

        assertEquals(
                20L,
                recovered.nextCursor()
        );

        assertEquals(1, recovered.reconciled());
    }

    @Test
    void shouldRejectInvalidBatchSizes() {

        assertThrows(
                IllegalArgumentException.class,

                () -> service.runBatch(0)
        );

        assertThrows(
                IllegalArgumentException.class,

                () -> service.runBatch(101)
        );

        verifyNoInteractions(
                jdbc,
                reconciliation
        );
    }

    @Test
    void shouldReturnImmutableOutcomeStatistics() {

        discover(
                0L,
                10,
                worker(1L, "worker-a")
        );

        report("worker-a", CONSISTENT);

        var result = service.runBatch(10);

        assertEquals(
                Map.of(CONSISTENT, 1),
                result.outcomes()
        );

        assertThrows(
                UnsupportedOperationException.class,

                () -> result.outcomes().put(
                        LOOKUP_FAILED,
                        100
                )
        );
    }
}
