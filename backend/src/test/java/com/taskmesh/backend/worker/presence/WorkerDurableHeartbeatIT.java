package com.taskmesh.backend.worker.presence;

import com.taskmesh.backend.entity.Worker;
import com.taskmesh.backend.repository.WorkerRepository;

import com.taskmesh.common.domain.JobType;
import com.taskmesh.common.domain.WorkerStatus;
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

import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static com.taskmesh.backend.worker.presence
        .WorkerPresenceRedisRepository.UpdateResult.*;

import static com.taskmesh.backend.worker.presence
        .WorkerHeartbeatService.RejectionReason.*;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
@Transactional
class WorkerDurableHeartbeatIT {

    private static final String NAMESPACE =
            "test-durable-"
                    + UUID.randomUUID()
                            .toString()
                            .replace("-", "")
                            .substring(0, 12);

    @DynamicPropertySource
    static void properties(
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
    }

    @Autowired
    private WorkerRepository workers;

    @Autowired
    private WorkerHeartbeatService heartbeat;

    @Autowired
    private WorkerPresenceRedisRepository presence;

    @Autowired
    private WorkerPresenceRedisPolicy policy;

    @Autowired
    private StringRedisTemplate redis;

    @Autowired
    private JdbcTemplate jdbc;

    private final List<String> redisKeys =
            new ArrayList<>();

    private record DurableState(
            UUID instanceId,
            String status,
            int activeJobs,
            Instant lastHeartbeatAt,
            Instant updatedAt,
            Instant disconnectedAt,
            long version
    ) {}

    @BeforeEach
    void initialize() {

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
    }

    @AfterEach
    void cleanup() {

        if (!redisKeys.isEmpty()) {

            redis.delete(redisKeys);
        }

        redisKeys.clear();
    }

    private Worker register(
            WorkerStatus status
    ) {

        var worker = new Worker();

        worker.setWorkerId(
                "durable-" + UUID.randomUUID()
        );

        worker.setInstanceId(UUID.randomUUID());

        worker.setWorkerName("Durable heartbeat worker");

        worker.setHostname("localhost");

        worker.setSoftwareVersion("0.0.1");

        worker.setStatus(status);

        worker.setMaxConcurrentJobs(4);

        worker.setActiveJobs(1);

        worker.setHeartbeatIntervalSeconds(10);

        worker.setRegisteredAt(
                Instant.now().minusSeconds(120)
        );

        worker.setLastHeartbeatAt(
                Instant.now().minusSeconds(60)
        );

        worker.setSupportedJobTypes(
                List.of(JobType.SIMULATION)
        );

        worker = workers.saveAndFlush(worker);

        trackKeys(
                worker.getWorkerId(),
                worker.getInstanceId()
        );

        return worker;
    }

    private void trackKeys(
            String workerId,
            UUID instanceId
    ) {

        var keys = policy.keysFor(
                workerId,
                instanceId
        );

        redisKeys.add(keys.presenceKey());

        redisKeys.add(keys.watermarkKey());
    }

    private WorkerPresenceSnapshot snapshot(
            Worker worker,
            long sequence,
            int occupied,
            boolean accepting
    ) {

        return new WorkerPresenceSnapshot(
                worker.getWorkerId(),
                worker.getInstanceId(),
                sequence,
                4,
                occupied,
                16,
                occupied,
                accepting
        );
    }

    private WorkerPresenceRedisRepository.UpdateResult
    receive(WorkerPresenceSnapshot snapshot) {

        return heartbeat.receive(
                snapshot.workerId(),
                snapshot
        );
    }

    private DurableState state(
            Worker worker
    ) {

        // Read directly from PostgreSQL to avoid
        // stale JPA persistence-context state.
        return jdbc.queryForObject(
                """
                SELECT
                    instance_id,
                    status,
                    active_jobs,
                    last_heartbeat_at,
                    updated_at,
                    disconnected_at,
                    version
                FROM workers
                WHERE worker_id = ?
                """,

                (rs, number) -> {

                    var disconnected =
                            rs.getTimestamp(
                                    "disconnected_at"
                            );

                    return new DurableState(
                            rs.getObject(
                                    "instance_id",
                                    UUID.class
                            ),

                            rs.getString("status"),

                            rs.getInt("active_jobs"),

                            rs.getTimestamp(
                                    "last_heartbeat_at"
                            ).toInstant(),

                            rs.getTimestamp(
                                    "updated_at"
                            ).toInstant(),

                            disconnected == null
                                    ? null
                                    : disconnected.toInstant(),

                            rs.getLong("version")
                    );
                },

                worker.getWorkerId()
        );
    }

    private void assertIdentityPreserved(
            DurableState before,
            DurableState after
    ) {

        assertEquals(
                before.instanceId(),
                after.instanceId()
        );

        assertEquals(
                before.status(),
                after.status()
        );

        assertEquals(
                before.activeJobs(),
                after.activeJobs()
        );

        assertEquals(
                before.disconnectedAt(),
                after.disconnectedAt()
        );
    }

    @Test
    void shouldPersistAcceptedHeartbeat() {

        var worker = register(WorkerStatus.ONLINE);

        var before = state(worker);

        var snapshot = snapshot(
                worker,
                1L,
                1,
                true
        );

        assertEquals(
                ACCEPTED,
                receive(snapshot)
        );

        var after = state(worker);

        assertTrue(
                after.lastHeartbeatAt()
                        .isAfter(before.lastHeartbeatAt())
        );

        assertFalse(
                after.updatedAt()
                        .isBefore(before.updatedAt())
        );

        assertEquals(
                before.version() + 1,
                after.version()
        );

        assertIdentityPreserved(before, after);

        assertEquals(
                snapshot,

                presence.find(
                        worker.getWorkerId(),
                        worker.getInstanceId()
                ).orElseThrow()
        );
    }

    @Test
    void shouldPreserveDurableStateForReplayAndConflict() {

        var worker = register(WorkerStatus.ONLINE);

        var accepted = snapshot(
                worker,
                2L,
                1,
                true
        );

        assertEquals(
                ACCEPTED,
                receive(accepted)
        );

        var baseline = state(worker);

        assertEquals(
                DUPLICATE,
                receive(accepted)
        );

        assertEquals(baseline, state(worker));

        assertEquals(
                STALE,

                receive(
                        snapshot(worker, 1L, 0, true)
                )
        );

        assertEquals(baseline, state(worker));

        assertEquals(
                CONFLICT,

                receive(
                        snapshot(worker, 2L, 3, true)
                )
        );

        assertEquals(baseline, state(worker));

        assertEquals(
                accepted,

                presence.find(
                        worker.getWorkerId(),
                        worker.getInstanceId()
                ).orElseThrow()
        );

        assertEquals(
                ACCEPTED,

                receive(
                        snapshot(worker, 3L, 2, true)
                )
        );

        var advanced = state(worker);

        assertEquals(
                baseline.version() + 1,
                advanced.version()
        );

        assertFalse(
                advanced.lastHeartbeatAt()
                        .isBefore(
                                baseline.lastHeartbeatAt()
                        )
        );

        assertIdentityPreserved(baseline, advanced);
    }

    @Test
    void shouldRejectPreviousInstanceWithoutDurableMutation() {

        var worker = register(WorkerStatus.ONLINE);

        var baseline = state(worker);

        UUID staleInstance = UUID.randomUUID();

        trackKeys(
                worker.getWorkerId(),
                staleInstance
        );

        var stale = new WorkerPresenceSnapshot(
                worker.getWorkerId(),
                staleInstance,
                1L,
                4,
                0,
                16,
                0,
                true
        );

        var exception = assertThrows(
                WorkerHeartbeatService
                        .HeartbeatRejectedException.class,

                () -> receive(stale)
        );

        assertEquals(
                STALE_INSTANCE,
                exception.reason()
        );

        assertEquals(baseline, state(worker));

        assertTrue(
                presence.find(
                        worker.getWorkerId(),
                        staleInstance
                ).isEmpty()
        );
    }

    @Test
    void shouldPersistClosedAdmissionHeartbeatForDrainingWorker() {

        var worker = register(WorkerStatus.DRAINING);

        var before = state(worker);

        assertEquals(
                ACCEPTED,

                receive(
                        snapshot(worker, 1L, 1, false)
                )
        );

        var after = state(worker);

        assertEquals(
                before.version() + 1,
                after.version()
        );

        assertTrue(
                after.lastHeartbeatAt()
                        .isAfter(before.lastHeartbeatAt())
        );

        assertIdentityPreserved(before, after);

        var stored = presence.find(
                worker.getWorkerId(),
                worker.getInstanceId()
        ).orElseThrow();

        assertFalse(stored.acceptingWork());

        assertEquals(
                0,
                stored.availableExecutionSlots()
        );
    }

    @Test
    void shouldRejectOpenAdmissionForDrainingWorker() {

        var worker = register(WorkerStatus.DRAINING);

        var baseline = state(worker);

        var exception = assertThrows(
                WorkerHeartbeatService
                        .HeartbeatRejectedException.class,

                () -> receive(
                        snapshot(worker, 1L, 0, true)
                )
        );

        assertEquals(
                DRAINING_WORKER_ACCEPTING_WORK,
                exception.reason()
        );

        assertEquals(baseline, state(worker));

        assertTrue(
                presence.find(
                        worker.getWorkerId(),
                        worker.getInstanceId()
                ).isEmpty()
        );
    }

    @Test
    void shouldPreserveDurableStateWhenRedisIsInconsistent() {

        var worker = register(WorkerStatus.ONLINE);

        assertEquals(
                ACCEPTED,

                receive(
                        snapshot(worker, 1L, 0, true)
                )
        );

        var baseline = state(worker);

        var keys = policy.keysFor(
                worker.getWorkerId(),
                worker.getInstanceId()
        );

        // Deliberately corrupt only this test's
        // isolated Redis presence state.
        assertEquals(
                Boolean.TRUE,
                redis.delete(keys.watermarkKey())
        );

        assertThrows(
                IllegalStateException.class,

                () -> receive(
                        snapshot(worker, 2L, 1, true)
                )
        );

        assertEquals(baseline, state(worker));
    }


    private void assertRegisteredHeartbeatTtl(
            int interval,
            long expectedTtlMillis
    ) {

        var worker = register(WorkerStatus.ONLINE);

        // Configure the registered interval in PostgreSQL.
        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE workers
                        SET heartbeat_interval_seconds = ?
                        WHERE worker_id = ?
                          AND instance_id = ?
                        """,

                        interval,
                        worker.getWorkerId(),
                        worker.getInstanceId()
                )
        );

        var before = state(worker);

        var snapshot = snapshot(
                worker,
                1L,
                0,
                true
        );

        long started = System.nanoTime();

        assertEquals(
                ACCEPTED,
                receive(snapshot)
        );

        var keys = policy.keysFor(
                worker.getWorkerId(),
                worker.getInstanceId()
        );

        Long presenceTtl = redis.getExpire(
                keys.presenceKey(),

                java.util.concurrent.TimeUnit.MILLISECONDS
        );

        Long watermarkTtl = redis.getExpire(
                keys.watermarkKey(),

                java.util.concurrent.TimeUnit.MILLISECONDS
        );

        long elapsedMillis =
                java.util.concurrent.TimeUnit.NANOSECONDS
                        .toMillis(
                                System.nanoTime() - started
                        );

        assertNotNull(presenceTtl);

        assertNotNull(watermarkTtl);

        assertTrue(
                presenceTtl > 0,

                "Presence must have an active expiration"
        );

        assertTrue(
                presenceTtl <= expectedTtlMillis,

                "Presence TTL exceeds registered interval policy"
        );

        // Account for command execution and observation delay.
        long minimumExpected = Math.max(
                0L,

                expectedTtlMillis
                        - elapsedMillis
                        - 250L
        );

        assertTrue(
                presenceTtl >= minimumExpected,

                "Presence TTL shorter than expected: "
                        + presenceTtl
        );

        long expectedWatermarkTtl =
                policy.watermarkTtl().toMillis();

        assertTrue(
                watermarkTtl > presenceTtl
        );

        assertTrue(
                watermarkTtl <= expectedWatermarkTtl
        );

        assertTrue(
                watermarkTtl >=
                        expectedWatermarkTtl
                                - elapsedMillis
                                - 250L
        );

        assertEquals(
                snapshot,

                presence.find(
                        worker.getWorkerId(),
                        worker.getInstanceId()
                ).orElseThrow()
        );

        var after = state(worker);

        assertEquals(
                before.version() + 1,
                after.version()
        );

        assertIdentityPreserved(before, after);

        System.out.printf(
                "VERIFIED: interval=%ds, "
                        + "expectedTTL=%dms, "
                        + "observedTTL=%dms, "
                        + "watermarkTTL=%dms%n",

                interval,
                expectedTtlMillis,
                presenceTtl,
                watermarkTtl
        );
    }

    @Test
    void shouldApplyMinimumRegisteredHeartbeatTtl() {

        assertRegisteredHeartbeatTtl(
                1,
                5000L
        );

        assertRegisteredHeartbeatTtl(
                2,
                6000L
        );
    }

    @Test
    void shouldApplyMaximumRegisteredHeartbeatTtl() {

        assertRegisteredHeartbeatTtl(
                299,
                897000L
        );

        assertRegisteredHeartbeatTtl(
                300,
                900000L
        );
    }

}
