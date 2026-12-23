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

import java.time.Duration;
import java.time.Instant;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static com.taskmesh.backend.worker.presence
        .WorkerAvailabilityPolicy.Reason.*;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
@Transactional
class WorkerCandidateSelectionIT {

    private static final String NAMESPACE =
            "test-selection-"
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
    private WorkerPresenceRedisRepository presence;

    @Autowired
    private WorkerPresenceRedisPolicy policy;

    @Autowired
    private WorkerAvailabilityService availability;

    @Autowired
    private WorkerCandidateSelectionService selection;

    @Autowired
    private StringRedisTemplate redis;

    @Autowired
    private JdbcTemplate jdbc;

    private final List<String> redisKeys =
            new ArrayList<>();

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
                0L,
                workers.count(),
                "Test worker registry must be empty"
        );

        assertEquals(
                NAMESPACE,
                policy.namespace()
        );
    }

    @AfterEach
    void cleanupRedis() {

        if (!redisKeys.isEmpty()) {

            redis.delete(redisKeys);
        }

        redisKeys.clear();

        // PostgreSQL test records are rolled back
        // by Spring's transactional test framework.
    }

    private Worker register(
            String workerId,
            WorkerStatus status,
            int activeJobs,
            JobType... supportedTypes
    ) {

        var worker = new Worker();

        worker.setWorkerId(workerId);
        worker.setInstanceId(UUID.randomUUID());

        worker.setWorkerName(workerId);
        worker.setHostname("localhost");
        worker.setSoftwareVersion("0.0.1");

        worker.setStatus(status);

        worker.setMaxConcurrentJobs(4);
        worker.setActiveJobs(activeJobs);

        worker.setHeartbeatIntervalSeconds(10);

        worker.setRegisteredAt(Instant.now());
        worker.setLastHeartbeatAt(Instant.now());

        worker.setSupportedJobTypes(
                List.of(supportedTypes)
        );

        return workers.saveAndFlush(worker);
    }

    private WorkerPresenceSnapshot publish(
            Worker worker,
            UUID instanceId,
            long sequence,
            int occupiedExecution,
            int occupiedPending,
            boolean accepting
    ) {

        var snapshot = new WorkerPresenceSnapshot(
                worker.getWorkerId(),
                instanceId,
                sequence,
                worker.getMaxConcurrentJobs(),
                occupiedExecution,
                16,
                occupiedPending,
                accepting
        );

        var keys = policy.keysFor(snapshot);

        redisKeys.add(keys.presenceKey());
        redisKeys.add(keys.watermarkKey());

        assertEquals(
                WorkerPresenceRedisRepository
                        .UpdateResult.ACCEPTED,

                presence.update(
                        snapshot,
                        worker.getHeartbeatIntervalSeconds()
                )
        );

        return snapshot;
    }

    private void publish(
            Worker worker,
            int occupiedExecution,
            int occupiedPending,
            boolean accepting
    ) {

        publish(
                worker,
                worker.getInstanceId(),
                1L,
                occupiedExecution,
                occupiedPending,
                accepting
        );
    }

    private WorkerCandidateSelectionService.Selection
    select() {

        return selection.select(
                JobType.SIMULATION,
                100
        );
    }

    private List<String> selectedIds() {

        return select()
                .candidates()
                .stream()
                .map(
                        WorkerCandidateSelectionService
                                .Candidate::workerId
                )
                .toList();
    }

    @Test
    void shouldSelectAndRankLiveWorkers() {

        var first = register(
                "selection-worker-a",
                WorkerStatus.ONLINE,
                0,
                JobType.SIMULATION
        );

        var second = register(
                "selection-worker-b",
                WorkerStatus.BUSY,
                2,
                JobType.SIMULATION
        );

        var third = register(
                "selection-worker-c",
                WorkerStatus.ONLINE,
                0,
                JobType.SIMULATION
        );

        publish(first, 0, 0, true);
        publish(second, 2, 2, true);
        publish(third, 1, 0, true);

        var result = select();

        assertEquals(
                List.of(
                        first.getWorkerId(),
                        third.getWorkerId(),
                        second.getWorkerId()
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
                List.of(4, 3, 2),

                result.candidates()
                        .stream()
                        .map(
                                WorkerCandidateSelectionService
                                        .Candidate::availableSlots
                        )
                        .toList()
        );

        assertEquals(3, result.examined());
        assertEquals(0, result.rejected());
    }

    @Test
    void shouldExcludeWorkerWithoutPresence() {

        var worker = register(
                "selection-missing",
                WorkerStatus.ONLINE,
                0,
                JobType.SIMULATION
        );

        assertTrue(selectedIds().isEmpty());

        assertEquals(
                PRESENCE_MISSING,

                availability.evaluate(
                        worker.getWorkerId(),
                        JobType.SIMULATION
                ).reason()
        );
    }

    @Test
    void shouldExcludeSaturatedWorkers() {

        var executionFull = register(
                "selection-execution-full",
                WorkerStatus.ONLINE,
                0,
                JobType.SIMULATION
        );

        var resultsFull = register(
                "selection-results-full",
                WorkerStatus.ONLINE,
                0,
                JobType.SIMULATION
        );

        var databaseFull = register(
                "selection-database-full",
                WorkerStatus.BUSY,
                4,
                JobType.SIMULATION
        );

        publish(executionFull, 4, 0, true);
        publish(resultsFull, 0, 16, true);
        publish(databaseFull, 0, 0, true);

        assertTrue(selectedIds().isEmpty());

        assertEquals(
                EXECUTION_CAPACITY_EXHAUSTED,

                availability.evaluate(
                        executionFull.getWorkerId(),
                        JobType.SIMULATION
                ).reason()
        );

        assertEquals(
                RESULT_CAPACITY_EXHAUSTED,

                availability.evaluate(
                        resultsFull.getWorkerId(),
                        JobType.SIMULATION
                ).reason()
        );

        assertEquals(
                DATABASE_CAPACITY_EXHAUSTED,

                availability.evaluate(
                        databaseFull.getWorkerId(),
                        JobType.SIMULATION
                ).reason()
        );
    }

    @Test
    void shouldExcludeClosedAndDrainingWorkers() {

        var closed = register(
                "selection-closed",
                WorkerStatus.ONLINE,
                0,
                JobType.SIMULATION
        );

        var draining = register(
                "selection-draining",
                WorkerStatus.DRAINING,
                0,
                JobType.SIMULATION
        );

        publish(closed, 0, 0, false);
        publish(draining, 0, 0, false);

        assertTrue(selectedIds().isEmpty());
    }

    @Test
    void shouldExcludeUnsupportedJobTypes() {

        var worker = register(
                "selection-checksum",
                WorkerStatus.ONLINE,
                0,
                JobType.CHECKSUM
        );

        publish(worker, 0, 0, true);

        assertTrue(selectedIds().isEmpty());

        assertEquals(
                UNSUPPORTED_JOB_TYPE,

                availability.evaluate(
                        worker.getWorkerId(),
                        JobType.SIMULATION
                ).reason()
        );
    }

    @Test
    void shouldIgnorePresenceFromPreviousInstance() {

        var worker = register(
                "selection-replaced",
                WorkerStatus.ONLINE,
                0,
                JobType.SIMULATION
        );

        publish(
                worker,
                UUID.randomUUID(),
                1L,
                0,
                0,
                true
        );

        assertTrue(selectedIds().isEmpty());

        publish(worker, 0, 0, true);

        assertEquals(
                List.of(worker.getWorkerId()),
                selectedIds()
        );
    }

    @Test
    void shouldRemoveWorkerAfterPresenceExpires()
            throws InterruptedException {

        var worker = register(
                "selection-expiring",
                WorkerStatus.ONLINE,
                0,
                JobType.SIMULATION
        );

        publish(worker, 0, 0, true);

        assertEquals(
                List.of(worker.getWorkerId()),
                selectedIds()
        );

        var keys = policy.keysFor(
                worker.getWorkerId(),
                worker.getInstanceId()
        );

        assertEquals(
                Boolean.TRUE,
                redis.expire(
                        keys.presenceKey(),
                        Duration.ofMillis(100)
                )
        );

        long deadline = System.nanoTime()
                + Duration.ofSeconds(3).toNanos();

        while (
                Boolean.TRUE.equals(
                        redis.hasKey(keys.presenceKey())
                )
                && System.nanoTime() < deadline
        ) {

            Thread.sleep(20);
        }

        assertEquals(
                Boolean.FALSE,
                redis.hasKey(keys.presenceKey())
        );

        assertTrue(selectedIds().isEmpty());

        assertEquals(
                Boolean.TRUE,
                redis.hasKey(keys.watermarkKey())
        );

        publish(
                worker,
                worker.getInstanceId(),
                2L,
                0,
                0,
                true
        );

        assertEquals(
                List.of(worker.getWorkerId()),
                selectedIds()
        );
    }

    @Test
    void shouldIsolateInconsistentRedisPresence() {

        var healthy = register(
                "selection-healthy",
                WorkerStatus.ONLINE,
                0,
                JobType.SIMULATION
        );

        var corrupted = register(
                "selection-corrupted",
                WorkerStatus.ONLINE,
                0,
                JobType.SIMULATION
        );

        publish(healthy, 0, 0, true);
        publish(corrupted, 0, 0, true);

        var keys = policy.keysFor(
                corrupted.getWorkerId(),
                corrupted.getInstanceId()
        );

        // Deliberately create inconsistent presence
        // within this isolated test namespace.
        assertEquals(
                Boolean.TRUE,
                redis.delete(keys.watermarkKey())
        );

        var result = select();

        assertEquals(2, result.examined());
        assertEquals(1, result.presenceLookupFailures());
        assertEquals(1, result.rejected());
        assertEquals(1, result.candidates().size());

        assertEquals(
                healthy.getWorkerId(),
                result.candidates()
                        .getFirst()
                        .workerId()
        );
    }


    @Test
    void shouldRemainConsistentDuringConcurrentHeartbeats()
            throws Exception {

        var worker = register(
                "selection-concurrent",
                WorkerStatus.ONLINE,
                0,
                JobType.SIMULATION
        );

        publish(worker, 0, 0, true);

        String workerId = worker.getWorkerId();
        UUID instanceId = worker.getInstanceId();
        int interval = worker.getHeartbeatIntervalSeconds();

        var executor =
                java.util.concurrent.Executors
                        .newSingleThreadExecutor();

        var start =
                new java.util.concurrent.CountDownLatch(1);

        try {

            var publisher = executor.submit(() -> {

                start.await();

                for (long sequence = 2;
                     sequence <= 33;
                     sequence++) {

                    int occupied = (int) (sequence % 4);

                    var snapshot = new WorkerPresenceSnapshot(
                            workerId,
                            instanceId,
                            sequence,
                            4,
                            occupied,
                            16,
                            12 + occupied,
                            true
                    );

                    assertEquals(
                            WorkerPresenceRedisRepository
                                    .UpdateResult.ACCEPTED,

                            presence.update(snapshot, interval)
                    );
                }

                return null;
            });

            start.countDown();

            for (int i = 0; i < 40; i++) {

                var result = select();

                assertEquals(1, result.examined());
                assertEquals(0, result.presenceLookupFailures());
                assertEquals(1, result.candidates().size());

                var candidate =
                        result.candidates().getFirst();

                assertEquals(
                        workerId,
                        candidate.workerId()
                );

                assertEquals(
                        instanceId,
                        candidate.workerInstanceId()
                );

                assertTrue(
                        candidate.availableSlots() >= 1
                                && candidate.availableSlots() <= 4
                );
            }

            publisher.get(
                    20,
                    java.util.concurrent.TimeUnit.SECONDS
            );

            var latest = presence.find(
                    workerId,
                    instanceId
            ).orElseThrow();

            assertEquals(
                    33L,
                    latest.heartbeatSequence()
            );

            assertEquals(
                    3,
                    select().candidates()
                            .getFirst()
                            .availableSlots()
            );

            assertEquals(0, worker.getActiveJobs());

        } finally {

            executor.shutdownNow();

            assertTrue(
                    executor.awaitTermination(
                            5,
                            java.util.concurrent.TimeUnit.SECONDS
                    )
            );
        }
    }

    @Test
    void shouldRespectDatabaseStatusChangesImmediately() {

        var worker = register(
                "selection-status-change",
                WorkerStatus.ONLINE,
                0,
                JobType.SIMULATION
        );

        publish(worker, 0, 0, true);

        assertEquals(
                List.of(worker.getWorkerId()),
                selectedIds()
        );

        for (WorkerStatus status : List.of(
                WorkerStatus.DRAINING,
                WorkerStatus.OFFLINE,
                WorkerStatus.UNHEALTHY
        )) {

            worker.setStatus(status);

            workers.saveAndFlush(worker);

            assertTrue(selectedIds().isEmpty());

            assertEquals(
                    INVALID_WORKER_STATUS,

                    availability.evaluate(
                            worker.getWorkerId(),
                            JobType.SIMULATION
                    ).reason()
            );
        }

        worker.setStatus(WorkerStatus.ONLINE);

        workers.saveAndFlush(worker);

        publish(
                worker,
                worker.getInstanceId(),
                2L,
                0,
                0,
                true
        );

        assertEquals(
                List.of(worker.getWorkerId()),
                selectedIds()
        );
    }

    @Test
    void shouldRejectOldPresenceAfterWorkerReplacement() {

        var worker = register(
                "selection-instance-change",
                WorkerStatus.ONLINE,
                0,
                JobType.SIMULATION
        );

        UUID previousInstance = worker.getInstanceId();

        publish(worker, 0, 0, true);

        assertEquals(
                previousInstance,
                select().candidates()
                        .getFirst()
                        .workerInstanceId()
        );

        UUID replacementInstance = UUID.randomUUID();

        worker.setInstanceId(replacementInstance);

        workers.saveAndFlush(worker);

        assertTrue(
                presence.find(
                        worker.getWorkerId(),
                        previousInstance
                ).isPresent()
        );

        assertTrue(selectedIds().isEmpty());

        assertEquals(
                PRESENCE_MISSING,

                availability.evaluate(
                        worker.getWorkerId(),
                        JobType.SIMULATION
                ).reason()
        );

        publish(worker, 1, 0, true);

        var candidate =
                select().candidates().getFirst();

        assertEquals(
                replacementInstance,
                candidate.workerInstanceId()
        );

        assertEquals(3, candidate.availableSlots());
    }

    @Test
    void shouldRecoverAfterInconsistentPresenceIsRestored() {

        var worker = register(
                "selection-presence-recovery",
                WorkerStatus.ONLINE,
                0,
                JobType.SIMULATION
        );

        publish(worker, 0, 0, true);

        var keys = policy.keysFor(
                worker.getWorkerId(),
                worker.getInstanceId()
        );

        String originalValue =
                redis.opsForValue().get(
                        keys.watermarkKey()
                );

        assertNotNull(originalValue);

        assertEquals(
                Boolean.TRUE,
                redis.delete(keys.watermarkKey())
        );

        var failed = select();

        assertTrue(failed.candidates().isEmpty());

        assertEquals(
                1,
                failed.presenceLookupFailures()
        );

        // Restore the valid watermark inside this
        // isolated test namespace.
        redis.opsForValue().set(
                keys.watermarkKey(),
                originalValue,
                policy.watermarkTtl()
        );

        publish(
                worker,
                worker.getInstanceId(),
                2L,
                1,
                0,
                true
        );

        var recovered = select();

        assertEquals(
                0,
                recovered.presenceLookupFailures()
        );

        assertEquals(
                1,
                recovered.candidates().size()
        );

        assertEquals(
                3,
                recovered.candidates()
                        .getFirst()
                        .availableSlots()
        );
    }

    @Test
    void shouldReflectDynamicCapacityAndAdmissionChanges() {

        var worker = register(
                "selection-dynamic-capacity",
                WorkerStatus.ONLINE,
                0,
                JobType.SIMULATION
        );

        publish(worker, 0, 0, true);

        assertEquals(
                4,
                select().candidates()
                        .getFirst()
                        .availableSlots()
        );

        publish(
                worker,
                worker.getInstanceId(),
                2L,
                3,
                0,
                true
        );

        assertEquals(
                1,
                select().candidates()
                        .getFirst()
                        .availableSlots()
        );

        publish(
                worker,
                worker.getInstanceId(),
                3L,
                0,
                16,
                true
        );

        assertTrue(selectedIds().isEmpty());

        publish(
                worker,
                worker.getInstanceId(),
                4L,
                0,
                0,
                false
        );

        assertTrue(selectedIds().isEmpty());

        publish(
                worker,
                worker.getInstanceId(),
                5L,
                0,
                0,
                true
        );

        assertEquals(
                4,
                select().candidates()
                        .getFirst()
                        .availableSlots()
        );
    }

}
