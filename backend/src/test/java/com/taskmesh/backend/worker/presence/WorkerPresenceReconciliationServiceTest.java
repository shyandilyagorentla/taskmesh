package com.taskmesh.backend.worker.presence;

import com.taskmesh.backend.entity.Worker;
import com.taskmesh.common.domain.WorkerStatus;
import com.taskmesh.common.worker.WorkerPresenceSnapshot;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.dao.DataAccessResourceFailureException;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static com.taskmesh.backend.worker.presence
        .WorkerPresenceReconciliationPolicy.Outcome.*;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class WorkerPresenceReconciliationServiceTest {

    private static final String WORKER_ID =
            "reconciliation-service-worker";

    private static final UUID INSTANCE_ID =
            UUID.randomUUID();

    private static final Instant NOW =
            Instant.parse("2026-12-23T12:00:00Z");

    private JdbcTemplate jdbc;

    private WorkerPresenceRedisRepository presence;

    private WorkerPresenceReconciliationService service;

    private Worker worker;

    @BeforeEach
    void initialize() {

        jdbc = mock(JdbcTemplate.class);

        presence = mock(
                WorkerPresenceRedisRepository.class
        );

        var policy = new WorkerPresenceRedisPolicy(
                "test-reconciliation-service"
        );

        service =
                new WorkerPresenceReconciliationService(
                        jdbc,
                        presence,
                        policy
                );

        worker = new Worker();

        worker.setWorkerId(WORKER_ID);
        worker.setInstanceId(INSTANCE_ID);

        worker.setStatus(WorkerStatus.ONLINE);

        worker.setMaxConcurrentJobs(4);
        worker.setActiveJobs(1);

        worker.setHeartbeatIntervalSeconds(10);

        worker.setRegisteredAt(
                NOW.minusSeconds(120)
        );

        worker.setLastHeartbeatAt(
                NOW.minusSeconds(5)
        );

        when(jdbc.queryForObject(
                WorkerPresenceReconciliationService
                        .DATABASE_TIME_SQL,
                OffsetDateTime.class
        )).thenReturn(
                OffsetDateTime.ofInstant(
                        NOW,
                        ZoneOffset.UTC
                )
        );
    }

    private void register() {

        var locked =
                new WorkerPresenceReconciliationService
                        .LockedWorker(worker, 7L);

        when(jdbc.query(
                eq(
                        WorkerPresenceReconciliationService
                                .LOCK_WORKER_SQL
                ),

                org.mockito.ArgumentMatchers
                        .<RowMapper<
                                WorkerPresenceReconciliationService
                                        .LockedWorker
                        >>any(),

                eq(WORKER_ID)
        )).thenReturn(List.of(locked));
    }

    private WorkerPresenceSnapshot snapshot(
            UUID instanceId
    ) {

        return new WorkerPresenceSnapshot(
                WORKER_ID,
                instanceId,
                1L,
                4,
                1,
                16,
                1,
                true
        );
    }

    private WorkerPresenceReconciliationService.Report
    reconcile() {

        return service.reconcile(WORKER_ID)
                .orElseThrow();
    }

    @Test
    void shouldReturnConsistentReconciliationReport() {

        register();

        when(presence.find(WORKER_ID, INSTANCE_ID))
                .thenReturn(
                        Optional.of(snapshot(INSTANCE_ID))
                );

        var report = reconcile();

        assertEquals(CONSISTENT, report.outcome());

        assertEquals(WORKER_ID, report.workerId());

        assertEquals(
                INSTANCE_ID,
                report.workerInstanceId()
        );

        assertEquals(
                WorkerStatus.ONLINE,
                report.durableStatus()
        );

        assertEquals(7L, report.durableVersion());

        assertEquals(
                NOW.minusSeconds(5),
                report.lastHeartbeatAt()
        );

        assertEquals(NOW, report.evaluatedAt());

        var ordered = inOrder(jdbc, presence);

        ordered.verify(jdbc).query(
                eq(
                        WorkerPresenceReconciliationService
                                .LOCK_WORKER_SQL
                ),

                org.mockito.ArgumentMatchers
                        .<RowMapper<
                                WorkerPresenceReconciliationService
                                        .LockedWorker
                        >>any(),

                eq(WORKER_ID)
        );

        ordered.verify(presence).find(
                WORKER_ID,
                INSTANCE_ID
        );

        ordered.verify(jdbc).queryForObject(
                WorkerPresenceReconciliationService
                        .DATABASE_TIME_SQL,
                OffsetDateTime.class
        );

        ordered.verifyNoMoreInteractions();
    }

    @Test
    void shouldClassifyMissingPresenceWithinGrace() {

        register();

        when(presence.find(WORKER_ID, INSTANCE_ID))
                .thenReturn(Optional.empty());

        assertEquals(
                MISSING_WITHIN_GRACE,
                reconcile().outcome()
        );
    }

    @Test
    void shouldClassifyMissingPresenceBeyondGrace() {

        worker.setLastHeartbeatAt(
                NOW.minusSeconds(31)
        );

        register();

        when(presence.find(WORKER_ID, INSTANCE_ID))
                .thenReturn(Optional.empty());

        var report = reconcile();

        assertEquals(
                MISSING_BEYOND_GRACE,
                report.outcome()
        );

        assertEquals(
                WorkerStatus.ONLINE,
                report.durableStatus()
        );

        assertEquals(7L, report.durableVersion());

        assertEquals(1, worker.getActiveJobs());

        assertNull(worker.getDisconnectedAt());
    }

    @Test
    void shouldPreserveDurableStateDuringRedisFailure() {

        register();

        when(presence.find(WORKER_ID, INSTANCE_ID))
                .thenThrow(
                        new DataAccessResourceFailureException(
                                "Redis unavailable"
                        )
                );

        var report = reconcile();

        assertEquals(
                LOOKUP_FAILED,
                report.outcome()
        );

        assertEquals(
                WorkerStatus.ONLINE,
                report.durableStatus()
        );

        assertEquals(
                NOW.minusSeconds(5),
                report.lastHeartbeatAt()
        );

        assertEquals(7L, report.durableVersion());
    }

    @Test
    void shouldClassifyInvalidPresence() {

        register();

        when(presence.find(WORKER_ID, INSTANCE_ID))
                .thenThrow(
                        new IllegalStateException(
                                "Invalid Redis presence"
                        )
                );

        assertEquals(
                INVALID_PRESENCE,
                reconcile().outcome()
        );
    }

    @Test
    void shouldSkipRedisForNonMonitoredWorkers() {

        worker.setStatus(WorkerStatus.OFFLINE);

        register();

        assertEquals(
                NOT_MONITORED,
                reconcile().outcome()
        );

        verifyNoInteractions(presence);
    }

    @Test
    void shouldReturnEmptyForUnknownWorker() {

        when(jdbc.query(
                eq(
                        WorkerPresenceReconciliationService
                                .LOCK_WORKER_SQL
                ),

                org.mockito.ArgumentMatchers
                        .<RowMapper<
                                WorkerPresenceReconciliationService
                                        .LockedWorker
                        >>any(),

                eq(WORKER_ID)
        )).thenReturn(List.of());

        assertTrue(
                service.reconcile(WORKER_ID).isEmpty()
        );

        verifyNoInteractions(presence);

        verify(jdbc, never()).queryForObject(
                WorkerPresenceReconciliationService
                        .DATABASE_TIME_SQL,
                OffsetDateTime.class
        );
    }

    @Test
    void shouldRejectPresenceFromDifferentInstance() {

        register();

        when(presence.find(WORKER_ID, INSTANCE_ID))
                .thenReturn(
                        Optional.of(
                                snapshot(UUID.randomUUID())
                        )
                );

        assertEquals(
                INSTANCE_MISMATCH,
                reconcile().outcome()
        );
    }

    @Test
    void shouldPropagateDatabaseFailure() {

        when(jdbc.query(
                eq(
                        WorkerPresenceReconciliationService
                                .LOCK_WORKER_SQL
                ),

                org.mockito.ArgumentMatchers
                        .<RowMapper<
                                WorkerPresenceReconciliationService
                                        .LockedWorker
                        >>any(),

                eq(WORKER_ID)
        )).thenThrow(
                new DataAccessResourceFailureException(
                        "PostgreSQL unavailable"
                )
        );

        assertThrows(
                DataAccessResourceFailureException.class,
                this::reconcile
        );

        verifyNoInteractions(presence);
    }
}
