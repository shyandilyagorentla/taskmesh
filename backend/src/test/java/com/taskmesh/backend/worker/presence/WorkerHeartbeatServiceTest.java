package com.taskmesh.backend.worker.presence;

import com.taskmesh.common.worker.WorkerPresenceSnapshot;

import org.junit.jupiter.api.Test;

import org.springframework.dao.DataAccessResourceFailureException;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;

import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.mockito.ArgumentMatchers.*;

import static com.taskmesh.backend.worker.presence
        .WorkerHeartbeatService.RejectionReason.*;

import static com.taskmesh.backend.worker.presence
        .WorkerPresenceRedisRepository.UpdateResult.*;

class WorkerHeartbeatServiceTest {

    private static final String WORKER_ID = "worker-1";

    private static final UUID INSTANCE_ID =
            UUID.randomUUID();

    private final JdbcTemplate jdbc =
            mock(JdbcTemplate.class);

    private final WorkerPresenceRedisRepository repository =
            mock(WorkerPresenceRedisRepository.class);

    private final WorkerHeartbeatService service =
            new WorkerHeartbeatService(
                    jdbc,
                    repository
            );

    private WorkerPresenceSnapshot snapshot(
            boolean accepting
    ) {

        return new WorkerPresenceSnapshot(
                WORKER_ID,
                INSTANCE_ID,
                1L,
                4,
                1,
                8,
                2,
                accepting
        );
    }

    private void registered(
            UUID instanceId,
            String status,
            int capacity,
            int heartbeatInterval
    ) {

        var worker =
                new WorkerHeartbeatService.RegisteredWorker(
                        instanceId,
                        status,
                        capacity,
                        heartbeatInterval
                );

        when(jdbc.query(
                eq(WorkerHeartbeatService.LOCK_WORKER_SQL),

                org.mockito.ArgumentMatchers
                        .<RowMapper<
                                WorkerHeartbeatService.RegisteredWorker
                        >>any(),

                eq(WORKER_ID)
        )).thenReturn(List.of(worker));

        when(jdbc.update(
                WorkerHeartbeatService.RECORD_HEARTBEAT_SQL,
                WORKER_ID,
                INSTANCE_ID
        )).thenReturn(1);
    }

    private void registered(String status) {

        registered(
                INSTANCE_ID,
                status,
                4,
                10
        );
    }

    private void assertRejected(
            WorkerHeartbeatService.RejectionReason expected,
            WorkerPresenceSnapshot snapshot
    ) {

        var exception = assertThrows(
                WorkerHeartbeatService
                        .HeartbeatRejectedException.class,

                () -> service.receive(
                        WORKER_ID,
                        snapshot
                )
        );

        assertEquals(
                expected,
                exception.reason()
        );

        verifyNoInteractions(repository);

        verify(jdbc, never()).update(
                WorkerHeartbeatService.RECORD_HEARTBEAT_SQL,
                WORKER_ID,
                INSTANCE_ID
        );
    }

    @Test
    void shouldRejectMismatchedAuthenticatedIdentity() {

        assertThrows(
                SecurityException.class,

                () -> service.receive(
                        "worker-2",
                        snapshot(true)
                )
        );

        assertThrows(
                SecurityException.class,

                () -> service.receive(
                        null,
                        snapshot(true)
                )
        );

        verifyNoInteractions(jdbc, repository);
    }

    @Test
    void shouldRejectUnregisteredWorker() {

        when(jdbc.query(
                eq(WorkerHeartbeatService.LOCK_WORKER_SQL),

                org.mockito.ArgumentMatchers
                        .<RowMapper<
                                WorkerHeartbeatService.RegisteredWorker
                        >>any(),

                eq(WORKER_ID)
        )).thenReturn(List.of());

        assertThrows(
                SecurityException.class,

                () -> service.receive(
                        WORKER_ID,
                        snapshot(true)
                )
        );

        verifyNoInteractions(repository);
    }

    @Test
    void shouldRejectStaleWorkerIncarnation() {

        registered(
                UUID.randomUUID(),
                "ONLINE",
                4,
                10
        );

        assertRejected(
                STALE_INSTANCE,
                snapshot(true)
        );
    }

    @Test
    void shouldRejectNonOperationalWorkerStatuses() {

        for (String status : List.of(
                "REGISTERING",
                "OFFLINE",
                "UNKNOWN"
        )) {

            registered(status);

            assertRejected(
                    INVALID_WORKER_STATUS,
                    snapshot(true)
            );
        }
    }

    @Test
    void shouldRejectDrainingWorkerAdvertisingAdmission() {

        registered("DRAINING");

        assertRejected(
                DRAINING_WORKER_ACCEPTING_WORK,
                snapshot(true)
        );
    }

    @Test
    void shouldRejectCapacityDifferentFromRegistration() {

        registered(
                INSTANCE_ID,
                "ONLINE",
                8,
                10
        );

        assertRejected(
                CAPACITY_MISMATCH,
                snapshot(true)
        );
    }

    @Test
    void shouldAcceptOnlineWorkerUsingRegisteredInterval() {

        registered(
                INSTANCE_ID,
                "ONLINE",
                4,
                17
        );

        var snapshot = snapshot(true);

        when(repository.update(
                snapshot,
                17
        )).thenReturn(ACCEPTED);

        assertEquals(
                ACCEPTED,
                service.receive(
                        WORKER_ID,
                        snapshot
                )
        );

        var ordered = inOrder(
                jdbc,
                repository
        );

        ordered.verify(jdbc).query(
                eq(WorkerHeartbeatService.LOCK_WORKER_SQL),

                org.mockito.ArgumentMatchers
                        .<RowMapper<
                                WorkerHeartbeatService.RegisteredWorker
                        >>any(),

                eq(WORKER_ID)
        );

        ordered.verify(repository)
                .update(snapshot, 17);

        ordered.verify(jdbc).update(
                WorkerHeartbeatService.RECORD_HEARTBEAT_SQL,
                WORKER_ID,
                INSTANCE_ID
        );

        ordered.verifyNoMoreInteractions();
    }

    @Test
    void shouldAcceptBusyAndDrainingWorkerHeartbeats() {

        var busy = snapshot(true);

        var draining = snapshot(false);

        when(repository.update(
                busy,
                10
        )).thenReturn(ACCEPTED);

        when(repository.update(
                draining,
                10
        )).thenReturn(ACCEPTED);

        registered("BUSY");

        assertEquals(
                ACCEPTED,
                service.receive(
                        WORKER_ID,
                        busy
                )
        );

        registered("DRAINING");

        assertEquals(
                ACCEPTED,
                service.receive(
                        WORKER_ID,
                        draining
                )
        );

        assertEquals(
                0,
                draining.availableExecutionSlots()
        );

        verify(jdbc, times(2)).update(
                WorkerHeartbeatService.RECORD_HEARTBEAT_SQL,
                WORKER_ID,
                INSTANCE_ID
        );
    }

    @Test
    void shouldPreserveRepositoryDispositions() {

        registered("ONLINE");

        var snapshot = snapshot(true);

        for (var result : List.of(
                ACCEPTED,
                DUPLICATE,
                STALE,
                CONFLICT
        )) {

            when(repository.update(
                    snapshot,
                    10
            )).thenReturn(result);

            assertEquals(
                    result,
                    service.receive(
                            WORKER_ID,
                            snapshot
                    )
            );
        }

        verify(jdbc, times(1)).update(
                WorkerHeartbeatService.RECORD_HEARTBEAT_SQL,
                WORKER_ID,
                INSTANCE_ID
        );
    }

    @Test
    void shouldNotAcknowledgeHeartbeatWhenRedisFails() {

        registered("ONLINE");

        var snapshot = snapshot(true);

        when(repository.update(
                snapshot,
                10
        )).thenThrow(
                new DataAccessResourceFailureException(
                        "Simulated Redis outage"
                )
        );

        assertThrows(
                DataAccessResourceFailureException.class,

                () -> service.receive(
                        WORKER_ID,
                        snapshot
                )
        );

        verify(repository).update(
                snapshot,
                10
        );

        verify(jdbc, never()).update(
                WorkerHeartbeatService.RECORD_HEARTBEAT_SQL,
                WORKER_ID,
                INSTANCE_ID
        );
    }


    @Test
    void shouldRejectMissingDurableHeartbeatUpdate() {

        registered("ONLINE");

        var snapshot = snapshot(true);

        when(repository.update(
                snapshot,
                10
        )).thenReturn(ACCEPTED);

        when(jdbc.update(
                WorkerHeartbeatService.RECORD_HEARTBEAT_SQL,
                WORKER_ID,
                INSTANCE_ID
        )).thenReturn(0);

        var exception = assertThrows(
                IllegalStateException.class,

                () -> service.receive(
                        WORKER_ID,
                        snapshot
                )
        );

        assertEquals(
                "Durable heartbeat update failed",
                exception.getMessage()
        );

        verify(repository).update(snapshot, 10);

        verify(jdbc).update(
                WorkerHeartbeatService.RECORD_HEARTBEAT_SQL,
                WORKER_ID,
                INSTANCE_ID
        );
    }

    @Test
    void shouldPropagateDurableHeartbeatDatabaseFailure() {

        registered("ONLINE");

        var snapshot = snapshot(true);

        when(repository.update(
                snapshot,
                10
        )).thenReturn(ACCEPTED);

        when(jdbc.update(
                WorkerHeartbeatService.RECORD_HEARTBEAT_SQL,
                WORKER_ID,
                INSTANCE_ID
        )).thenThrow(
                new DataAccessResourceFailureException(
                        "PostgreSQL unavailable"
                )
        );

        assertThrows(
                DataAccessResourceFailureException.class,

                () -> service.receive(
                        WORKER_ID,
                        snapshot
                )
        );

        verify(repository).update(snapshot, 10);

        verify(jdbc).update(
                WorkerHeartbeatService.RECORD_HEARTBEAT_SQL,
                WORKER_ID,
                INSTANCE_ID
        );
    }

    @Test
    void shouldNotRefreshDurableStateForDuplicateRetry() {

        registered("ONLINE");

        var snapshot = snapshot(true);

        when(repository.update(
                snapshot,
                10
        )).thenReturn(
                ACCEPTED,
                DUPLICATE,
                DUPLICATE
        );

        assertEquals(
                ACCEPTED,
                service.receive(WORKER_ID, snapshot)
        );

        assertEquals(
                DUPLICATE,
                service.receive(WORKER_ID, snapshot)
        );

        assertEquals(
                DUPLICATE,
                service.receive(WORKER_ID, snapshot)
        );

        verify(repository, times(3)).update(
                snapshot,
                10
        );

        verify(jdbc, times(1)).update(
                WorkerHeartbeatService.RECORD_HEARTBEAT_SQL,
                WORKER_ID,
                INSTANCE_ID
        );
    }

}
