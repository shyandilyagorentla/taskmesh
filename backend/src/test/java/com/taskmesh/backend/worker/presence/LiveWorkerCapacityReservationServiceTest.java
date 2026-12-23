package com.taskmesh.backend.worker.presence;

import com.taskmesh.common.domain.JobType;
import com.taskmesh.common.worker.WorkerPresenceSnapshot;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;

import org.springframework.boot.test.context.SpringBootTest;

import org.springframework.data.redis.core.StringRedisTemplate;

import org.springframework.jdbc.core.JdbcTemplate;

import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import org.springframework.transaction.IllegalTransactionStateException;

import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
@Transactional
class LiveWorkerCapacityReservationServiceTest {

    private static final String NAMESPACE =
            "test-capacity-"
                    + UUID.randomUUID()
                          .toString()
                          .substring(0, 8);

    @DynamicPropertySource
    static void configurePresence(
            DynamicPropertyRegistry registry
    ) {

        registry.add(
                "taskmesh.worker.presence.enabled",
                () -> true
        );

        registry.add(
                "taskmesh.worker.presence.namespace",
                () -> NAMESPACE
        );

        registry.add(
                "taskmesh.worker.presence.reconciliation.enabled",
                () -> false
        );
    }

    @Autowired
    private LiveWorkerCapacityReservationService reservation;

    @Autowired
    private WorkerPresenceRedisRepository presence;

    @Autowired
    private WorkerPresenceRedisPolicy policy;

    @Autowired
    private StringRedisTemplate redis;

    @Autowired
    private JdbcTemplate jdbc;

    private final List<WorkerFixture> fixtures =
            new ArrayList<>();

    private record WorkerFixture(
            String workerId,
            UUID instanceId
    ) {}

    @BeforeEach
    void verifyEnvironment() {

        assertEquals(
                "taskmesh_test",
                jdbc.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );

        assertEquals(
                NAMESPACE,
                policy.namespace()
        );

        assertTrue(
                policy.namespace().startsWith("test-")
        );
    }

    @AfterEach
    void removeRedisFixtures() {

        for (WorkerFixture worker : fixtures) {

            var keys = policy.keysFor(
                    worker.workerId(),
                    worker.instanceId()
            );

            redis.delete(
                    List.of(
                            keys.presenceKey(),
                            keys.watermarkKey()
                    )
            );
        }
    }

    @Test
    void shouldReserveWorkerWithHealthyLivePresence() {

        var worker = createWorker("ONLINE", 2);

        publish(
                worker,
                1,
                2,
                0,
                2,
                0,
                true
        );

        assertTrue(reserve(worker));

        assertEquals(1, activeJobs(worker));

        assertEquals(1L, version(worker));
    }

    @Test
    void shouldRejectMissingLivePresence() {

        var worker = createWorker("ONLINE", 2);

        assertFalse(reserve(worker));

        assertUnchanged(worker);
    }

    @Test
    void shouldRejectClosedAdmission() {

        var worker = createWorker("ONLINE", 2);

        publish(
                worker,
                1,
                2,
                0,
                2,
                0,
                false
        );

        assertFalse(reserve(worker));

        assertUnchanged(worker);
    }

    @Test
    void shouldRejectExhaustedExecutionSlots() {

        var worker = createWorker("ONLINE", 2);

        publish(
                worker,
                1,
                2,
                2,
                2,
                0,
                true
        );

        assertFalse(reserve(worker));

        assertUnchanged(worker);
    }

    @Test
    void shouldRejectExhaustedPendingResultSlots() {

        var worker = createWorker("ONLINE", 2);

        publish(
                worker,
                1,
                2,
                0,
                2,
                2,
                true
        );

        assertFalse(reserve(worker));

        assertUnchanged(worker);
    }

    @Test
    void shouldRejectPresenceCapacityMismatch() {

        var worker = createWorker("ONLINE", 2);

        publish(
                worker,
                1,
                3,
                0,
                3,
                0,
                true
        );

        assertFalse(reserve(worker));

        assertUnchanged(worker);
    }

    @Test
    void shouldRejectStaleWorkerInstance() {

        var worker = createWorker("ONLINE", 2);

        publish(
                worker,
                1,
                2,
                0,
                2,
                0,
                true
        );

        assertFalse(
                reservation.tryReserve(
                        worker.workerId(),
                        UUID.randomUUID(),
                        JobType.SIMULATION
                )
        );

        assertUnchanged(worker);
    }

    @Test
    void shouldRejectUnsupportedJobType() {

        var worker = createWorker("ONLINE", 2);

        publish(
                worker,
                1,
                2,
                0,
                2,
                0,
                true
        );

        assertFalse(
                reservation.tryReserve(
                        worker.workerId(),
                        worker.instanceId(),
                        JobType.CHECKSUM
                )
        );

        assertUnchanged(worker);
    }

    @Test
    void shouldRejectOfflineWorkerDespiteLivePresence() {

        var worker = createWorker("OFFLINE", 2);

        publish(
                worker,
                1,
                2,
                0,
                2,
                0,
                true
        );

        assertFalse(reserve(worker));

        assertUnchanged(worker);
    }

    @Test
    void shouldFailClosedWhenRedisPresenceIsCorrupted() {

        var worker = createWorker("ONLINE", 2);

        publish(
                worker,
                1,
                2,
                0,
                2,
                0,
                true
        );

        var keys = policy.keysFor(
                worker.workerId(),
                worker.instanceId()
        );

        redis.opsForValue().set(
                keys.presenceKey(),
                "corrupted-presence",
                Duration.ofSeconds(60)
        );

        assertFalse(reserve(worker));

        assertUnchanged(worker);
    }

    @Test
    void shouldRevalidateDurableCapacityOnEveryReservation() {

        var worker = createWorker("ONLINE", 1);

        publish(
                worker,
                1,
                1,
                0,
                2,
                0,
                true
        );

        assertTrue(reserve(worker));

        assertEquals(1, activeJobs(worker));

        assertFalse(reserve(worker));

        assertEquals(1, activeJobs(worker));

        assertEquals(1L, version(worker));
    }

    @Test
    @Transactional(
            propagation = Propagation.NOT_SUPPORTED
    )
    void shouldRequireExistingTransaction() {

        assertThrows(
                IllegalTransactionStateException.class,

                () -> reservation.tryReserve(
                        "missing-" + UUID.randomUUID(),
                        UUID.randomUUID(),
                        JobType.SIMULATION
                )
        );
    }

    private boolean reserve(
            WorkerFixture worker
    ) {

        return reservation.tryReserve(
                worker.workerId(),
                worker.instanceId(),
                JobType.SIMULATION
        );
    }

    private WorkerFixture createWorker(
            String status,
            int maximumCapacity
    ) {

        String workerId =
                "capacity-presence-" + UUID.randomUUID();

        UUID instanceId =
                UUID.randomUUID();

        var worker = new WorkerFixture(
                workerId,
                instanceId
        );

        fixtures.add(worker);

        int inserted = jdbc.update(
                """
                INSERT INTO workers (
                    worker_id,
                    instance_id,
                    worker_name,
                    status,
                    software_version,
                    max_concurrent_jobs,
                    active_jobs,
                    heartbeat_interval_seconds,
                    supported_job_types
                )
                VALUES (
                    ?, ?,
                    'Capacity presence worker',
                    ?,
                    'test-1.0',
                    ?,
                    0,
                    10,
                    CAST(? AS jsonb)
                )
                """,

                workerId,
                instanceId,
                status,
                maximumCapacity,
                "[\"SIMULATION\"]"
        );

        assertEquals(1, inserted);

        return worker;
    }

    private void publish(
            WorkerFixture worker,
            long sequence,
            int maximumCapacity,
            int occupiedExecutions,
            int pendingCapacity,
            int occupiedPending,
            boolean accepting
    ) {

        WorkerPresenceSnapshot snapshot =
                new WorkerPresenceSnapshot(
                        worker.workerId(),
                        worker.instanceId(),
                        sequence,
                        maximumCapacity,
                        occupiedExecutions,
                        pendingCapacity,
                        occupiedPending,
                        accepting
                );

        assertEquals(
                WorkerPresenceRedisRepository
                        .UpdateResult.ACCEPTED,

                presence.update(
                        snapshot,
                        10
                )
        );
    }

    private void assertUnchanged(
            WorkerFixture worker
    ) {

        assertEquals(0, activeJobs(worker));

        assertEquals(0L, version(worker));
    }

    private int activeJobs(
            WorkerFixture worker
    ) {

        return jdbc.queryForObject(
                """
                SELECT active_jobs
                FROM workers
                WHERE worker_id = ?
                """,
                Integer.class,
                worker.workerId()
        );
    }

    private long version(
            WorkerFixture worker
    ) {

        return jdbc.queryForObject(
                """
                SELECT version
                FROM workers
                WHERE worker_id = ?
                """,
                Long.class,
                worker.workerId()
        );
    }
}
