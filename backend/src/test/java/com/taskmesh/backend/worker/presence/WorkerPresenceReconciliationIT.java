package com.taskmesh.backend.worker.presence;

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

import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
import java.time.Instant;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

import static com.taskmesh.backend.worker.presence
        .WorkerPresenceReconciliationPolicy.Outcome.*;

import static com.taskmesh.backend.worker.presence
        .WorkerPresenceRedisRepository.UpdateResult.ACCEPTED;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
class WorkerPresenceReconciliationIT {

    private static final String NAMESPACE =
            "test-reconcile-it-"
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

        registry.add(
                "taskmesh.worker.presence.reconciliation.enabled",
                () -> false
        );
    }

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private StringRedisTemplate redis;

    @Autowired
    private WorkerHeartbeatService heartbeat;

    @Autowired
    private WorkerPresenceRedisPolicy redisPolicy;

    @Autowired
    private WorkerPresenceReconciliationService
            reconciliation;

    @Autowired
    private WorkerAvailabilityService availability;

    @Autowired
    private PlatformTransactionManager transactionManager;

    private final List<RegisteredWorker> fixtures =
            new ArrayList<>();

    private record RegisteredWorker(
            long id,
            String workerId,
            UUID instanceId
    ) {}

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
                redisPolicy.namespace()
        );
    }

    @AfterEach
    void cleanup() {

        try {

            List<String> keys = new ArrayList<>();

            for (var worker : fixtures) {

                var workerKeys = redisPolicy.keysFor(
                        worker.workerId(),
                        worker.instanceId()
                );

                keys.add(workerKeys.presenceKey());

                keys.add(workerKeys.watermarkKey());
            }

            if (!keys.isEmpty()) {

                redis.delete(keys);
            }

        } finally {

            for (var worker : fixtures) {

                jdbc.update(
                        """
                        DELETE FROM workers
                        WHERE id = ?
                          AND worker_id = ?
                          AND instance_id = ?
                        """,

                        worker.id(),
                        worker.workerId(),
                        worker.instanceId()
                );
            }

            fixtures.clear();
        }
    }

    private RegisteredWorker register(
            WorkerStatus status
    ) {

        String workerId =
                "reconcile-" + UUID.randomUUID();

        UUID instanceId = UUID.randomUUID();

        Long id = jdbc.queryForObject(
                """
                INSERT INTO workers (
                    worker_id,
                    instance_id,
                    worker_name,
                    hostname,
                    status,
                    software_version,
                    max_concurrent_jobs,
                    active_jobs,
                    heartbeat_interval_seconds,
                    supported_job_types,
                    registered_at,
                    last_heartbeat_at
                )
                VALUES (
                    ?, ?, ?, 'localhost', ?, '0.0.1',
                    4, 0, 10,
                    '["SIMULATION"]'::jsonb,
                    clock_timestamp() - INTERVAL '120 seconds',
                    clock_timestamp() - INTERVAL '60 seconds'
                )
                RETURNING id
                """,

                Long.class,

                workerId,
                instanceId,
                workerId,
                status.name()
        );

        var worker = new RegisteredWorker(
                Objects.requireNonNull(id),
                workerId,
                instanceId
        );

        fixtures.add(worker);

        return worker;
    }

    private void publish(
            RegisteredWorker worker,
            long sequence,
            boolean accepting
    ) {

        var snapshot = new WorkerPresenceSnapshot(
                worker.workerId(),
                worker.instanceId(),
                sequence,
                4,
                0,
                16,
                0,
                accepting
        );

        assertEquals(
                ACCEPTED,

                heartbeat.receive(
                        worker.workerId(),
                        snapshot
                )
        );
    }

    private DurableState state(
            RegisteredWorker worker
    ) {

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
                WHERE id = ?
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

                worker.id()
        );
    }

    private WorkerPresenceReconciliationService.Report
    reconcile(RegisteredWorker worker) {

        return reconciliation.reconcile(
                worker.workerId()
        ).orElseThrow();
    }

    @Test
    void shouldObserveCommittedHeartbeatAcrossTransactions() {

        var worker = register(WorkerStatus.ONLINE);

        var before = state(worker);

        publish(worker, 1L, true);

        var committed = state(worker);

        assertEquals(
                before.version() + 1,
                committed.version()
        );

        assertTrue(
                committed.lastHeartbeatAt()
                        .isAfter(before.lastHeartbeatAt())
        );

        var report = reconcile(worker);

        assertEquals(CONSISTENT, report.outcome());

        assertEquals(
                committed.lastHeartbeatAt(),
                report.lastHeartbeatAt()
        );

        assertEquals(
                committed.version(),
                report.durableVersion()
        );

        assertEquals(committed, state(worker));

        // Repeated reconciliation must remain read-only.
        assertEquals(
                CONSISTENT,
                reconcile(worker).outcome()
        );

        assertEquals(committed, state(worker));
    }

    @Test
    void shouldPreserveRegistrationWhenPresenceExpires() {

        var worker = register(WorkerStatus.ONLINE);

        publish(worker, 1L, true);

        var keys = redisPolicy.keysFor(
                worker.workerId(),
                worker.instanceId()
        );

        assertEquals(
                Boolean.TRUE,

                redis.expire(
                        keys.presenceKey(),
                        Duration.ofMillis(100)
                )
        );

        long deadline = System.nanoTime()
                + Duration.ofSeconds(5).toNanos();

        while (
                Boolean.TRUE.equals(
                        redis.hasKey(keys.presenceKey())
                )
                && System.nanoTime() < deadline
        ) {

            LockSupport.parkNanos(
                    Duration.ofMillis(20).toNanos()
            );
        }

        assertEquals(
                Boolean.FALSE,
                redis.hasKey(keys.presenceKey())
        );

        assertEquals(
                Boolean.TRUE,
                redis.hasKey(keys.watermarkKey())
        );

        var recent = state(worker);

        assertEquals(
                MISSING_WITHIN_GRACE,
                reconcile(worker).outcome()
        );

        assertEquals(recent, state(worker));

        // Simulate an older durable heartbeat without
        // introducing a 30-second test delay.
        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE workers
                        SET last_heartbeat_at =
                            clock_timestamp()
                            - INTERVAL '60 seconds',
                            version = version + 1
                        WHERE id = ?
                        """,

                        worker.id()
                )
        );

        var expired = state(worker);

        var report = reconcile(worker);

        assertEquals(
                MISSING_BEYOND_GRACE,
                report.outcome()
        );

        assertEquals(
                WorkerStatus.ONLINE,
                report.durableStatus()
        );

        assertEquals(expired, state(worker));

        publish(worker, 2L, true);

        assertEquals(
                CONSISTENT,
                reconcile(worker).outcome()
        );
    }

    @Test
    void shouldPreserveDatabaseDuringPresenceCorruption() {

        var worker = register(WorkerStatus.ONLINE);

        publish(worker, 1L, true);

        var baseline = state(worker);

        var keys = redisPolicy.keysFor(
                worker.workerId(),
                worker.instanceId()
        );

        String watermark =
                redis.opsForValue().get(
                        keys.watermarkKey()
                );

        assertNotNull(watermark);

        assertEquals(
                Boolean.TRUE,
                redis.delete(keys.watermarkKey())
        );

        var report = reconcile(worker);

        // Redis Lua errors may surface as DataAccessException
        // rather than a Java validation exception.
        assertTrue(
                report.outcome() == LOOKUP_FAILED
                || report.outcome() == INVALID_PRESENCE
        );

        assertEquals(baseline, state(worker));

        redis.opsForValue().set(
                keys.watermarkKey(),
                watermark,
                redisPolicy.watermarkTtl()
        );

        publish(worker, 2L, true);

        var recovered = reconcile(worker);

        assertEquals(
                CONSISTENT,
                recovered.outcome()
        );

        assertEquals(
                baseline.version() + 1,
                recovered.durableVersion()
        );
    }

    @Test
    void shouldPaginateActualPostgresWorkerRegistry() {

        assertEquals(
                0L,

                jdbc.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM workers
                        WHERE status IN (
                            'ONLINE',
                            'BUSY',
                            'DRAINING'
                        )
                        """,

                        Long.class
                ),

                "Monitored test worker registry must be empty"
        );

        var first = register(WorkerStatus.ONLINE);

        var second = register(WorkerStatus.BUSY);

        var third = register(WorkerStatus.DRAINING);

        publish(first, 1L, true);

        // Second worker deliberately has missing presence.

        publish(third, 1L, false);

        var firstBaseline = state(first);
        var secondBaseline = state(second);
        var thirdBaseline = state(third);

        // Use a fresh cursor and the real transactional service.
        var batches =
                new WorkerPresenceReconciliationBatchService(
                        jdbc,
                        reconciliation
                );

        var pageOne = batches.runBatch(2);

        assertEquals(2, pageOne.discovered());

        assertEquals(2, pageOne.reconciled());

        assertEquals(1, pageOne.count(CONSISTENT));

        assertEquals(
                1,
                pageOne.count(MISSING_BEYOND_GRACE)
        );

        assertEquals(second.id(), pageOne.nextCursor());

        assertFalse(pageOne.sweepCompleted());

        var pageTwo = batches.runBatch(2);

        assertEquals(1, pageTwo.discovered());

        assertEquals(1, pageTwo.count(CONSISTENT));

        assertEquals(0, pageTwo.failed());

        assertEquals(0L, pageTwo.nextCursor());

        assertTrue(pageTwo.sweepCompleted());

        var restarted = batches.runBatch(2);

        assertEquals(2, restarted.discovered());

        assertEquals(second.id(), restarted.nextCursor());

        assertEquals(firstBaseline, state(first));

        assertEquals(secondBaseline, state(second));

        assertEquals(thirdBaseline, state(third));
    }

    @Test
    void shouldSerializeHeartbeatAndReconciliationUsingRowLock()
            throws Exception {

        var worker = register(WorkerStatus.ONLINE);

        publish(worker, 1L, true);

        var baseline = state(worker);

        var transactions =
                new TransactionTemplate(
                        transactionManager
                );

        var executor =
                Executors.newSingleThreadExecutor();

        try {

            var pendingReport = transactions.execute(
                    status -> {

                        // Acquire the same worker row lock
                        // used by heartbeat processing.
                        assertEquals(
                                worker.id(),

                                jdbc.queryForObject(
                                        """
                                        SELECT id
                                        FROM workers
                                        WHERE worker_id = ?
                                        FOR UPDATE
                                        """,

                                        Long.class,

                                        worker.workerId()
                                )
                        );

                        int holderPid =
                                Objects.requireNonNull(
                                        jdbc.queryForObject(
                                                "SELECT pg_backend_pid()",
                                                Integer.class
                                        )
                                );

                        var future = executor.submit(
                                () -> reconcile(worker)
                        );

                        // Verify actual PostgreSQL lock contention,
                        // rather than relying only on thread timing.
                        assertTrue(
                                awaitBlockedTransaction(holderPid),

                                "Reconciliation did not wait "
                                + "for the worker row lock"
                        );

                        assertFalse(future.isDone());

                        // This joins the current transaction,
                        // which already owns the worker row lock.
                        publish(worker, 2L, true);

                        return future;
                    }
            );

            // The outer transaction has now committed.
            var report = Objects.requireNonNull(
                    pendingReport
            ).get(
                    15,
                    TimeUnit.SECONDS
            );

            var committed = state(worker);

            assertEquals(
                    CONSISTENT,
                    report.outcome()
            );

            assertEquals(
                    baseline.version() + 1,
                    committed.version()
            );

            assertEquals(
                    committed.version(),
                    report.durableVersion()
            );

            assertEquals(
                    committed.lastHeartbeatAt(),
                    report.lastHeartbeatAt()
            );

            assertEquals(
                    worker.instanceId(),
                    report.workerInstanceId()
            );

            assertEquals(0, committed.activeJobs());

        } finally {

            executor.shutdownNow();

            assertTrue(
                    executor.awaitTermination(
                            10,
                            TimeUnit.SECONDS
                    )
            );
        }
    }

    private boolean awaitBlockedTransaction(
            int holderPid
    ) {

        long deadline = System.nanoTime()
                + Duration.ofSeconds(8).toNanos();

        while (System.nanoTime() < deadline) {

            Boolean blocked = jdbc.queryForObject(
                    """
                    SELECT EXISTS (
                        SELECT 1
                        FROM pg_locks l
                        WHERE NOT l.granted
                          AND CAST(? AS integer) =
                              ANY(pg_blocking_pids(l.pid))
                    )
                    """,

                    Boolean.class,

                    holderPid
            );

            if (Boolean.TRUE.equals(blocked)) {

                return true;
            }

            LockSupport.parkNanos(
                    Duration.ofMillis(25).toNanos()
            );
        }

        return false;
    }


    @Test
    void shouldExecuteReconciliationAutomatically() {

        assertEquals(
                0L,

                jdbc.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM workers
                        WHERE status IN (
                            'ONLINE',
                            'BUSY',
                            'DRAINING'
                        )
                        """,

                        Long.class
                )
        );

        var worker = register(WorkerStatus.ONLINE);

        publish(worker, 1L, true);

        var baseline = state(worker);

        var completed =
                new java.util.concurrent.CompletableFuture<
                        WorkerPresenceReconciliationBatchService
                                .BatchResult
                >();

        var batches = org.mockito.Mockito.spy(
                new WorkerPresenceReconciliationBatchService(
                        jdbc,
                        reconciliation
                )
        );

        org.mockito.Mockito.doAnswer(invocation -> {

            try {

                var result =
                        (WorkerPresenceReconciliationBatchService
                                .BatchResult)
                                invocation.callRealMethod();

                completed.complete(result);

                return result;

            } catch (Throwable failure) {

                completed.completeExceptionally(failure);

                throw failure;
            }

        }).when(batches).runBatch(10);

        new org.springframework.boot.test.context.runner
                .ApplicationContextRunner()

                .withUserConfiguration(
                        WorkerPresenceReconciliationSchedulerConfiguration.class
                )

                .withBean(
                        WorkerPresenceReconciliationBatchService.class,
                        () -> batches
                )

                .withPropertyValues(
                        "taskmesh.worker.presence.enabled=true",
                        "taskmesh.worker.presence.reconciliation.enabled=true",
                        "taskmesh.worker.presence.reconciliation.batch-size=10",
                        "taskmesh.worker.presence.reconciliation.initial-delay-ms=50",
                        "taskmesh.worker.presence.reconciliation.fixed-delay-ms=3600000"
                )

                .run(context -> {

                    assertNull(context.getStartupFailure());

                    var result = assertDoesNotThrow(
                            () -> completed.get(
                                    10,
                                    TimeUnit.SECONDS
                            )
                    );

                    assertEquals(1, result.discovered());

                    assertEquals(1, result.reconciled());

                    assertEquals(
                            1,
                            result.count(CONSISTENT)
                    );

                    assertEquals(0, result.failed());

                    assertTrue(result.sweepCompleted());
                });

        assertEquals(baseline, state(worker));

        System.out.println(
                "VERIFIED: Automatic periodic reconciliation"
        );
    }

    @Test
    void shouldRecoverAfterDurableHeartbeatRollback() {

        var worker = register(WorkerStatus.ONLINE);

        publish(worker, 1L, true);

        var baseline = state(worker);

        var snapshot = new WorkerPresenceSnapshot(
                worker.workerId(),
                worker.instanceId(),
                2L,
                4,
                0,
                16,
                0,
                true
        );

        var transactions = new TransactionTemplate(
                transactionManager
        );

        // Redis accepts the heartbeat, but the
        // PostgreSQL transaction is rolled back.
        transactions.executeWithoutResult(status -> {

            assertEquals(
                    ACCEPTED,

                    heartbeat.receive(
                            worker.workerId(),
                            snapshot
                    )
            );

            assertEquals(
                    baseline.version() + 1,
                    state(worker).version()
            );

            status.setRollbackOnly();
        });

        assertEquals(baseline, state(worker));

        var presence = new WorkerPresenceRedisRepository(
                redis,
                redisPolicy
        );

        assertEquals(
                2L,

                presence.find(
                        worker.workerId(),
                        worker.instanceId()
                ).orElseThrow().heartbeatSequence()
        );

        // Redis remains ahead of PostgreSQL.
        // Reconciliation must not invent a durable timestamp.
        var report = reconcile(worker);

        assertEquals(CONSISTENT, report.outcome());

        assertEquals(
                baseline.lastHeartbeatAt(),
                report.lastHeartbeatAt()
        );

        assertEquals(
                baseline.version(),
                report.durableVersion()
        );

        // An identical retry must not refresh liveness.
        assertEquals(
                WorkerPresenceRedisRepository
                        .UpdateResult.DUPLICATE,

                heartbeat.receive(
                        worker.workerId(),
                        snapshot
                )
        );

        assertEquals(baseline, state(worker));

        // A fresh heartbeat restores durable consistency.
        publish(worker, 3L, true);

        var recovered = state(worker);

        assertEquals(
                baseline.version() + 1,
                recovered.version()
        );

        assertFalse(
                recovered.lastHeartbeatAt()
                        .isBefore(
                                baseline.lastHeartbeatAt()
                        )
        );

        assertEquals(
                3L,

                presence.find(
                        worker.workerId(),
                        worker.instanceId()
                ).orElseThrow().heartbeatSequence()
        );

        var recoveredReport = reconcile(worker);

        assertEquals(
                CONSISTENT,
                recoveredReport.outcome()
        );

        assertEquals(
                recovered.lastHeartbeatAt(),
                recoveredReport.lastHeartbeatAt()
        );

        assertEquals(
                recovered.version(),
                recoveredReport.durableVersion()
        );

        System.out.println(
                "VERIFIED: Redis and PostgreSQL partial failure recovery"
        );
    }



    private int availableSlots(
            RegisteredWorker worker
    ) {

        return availability.evaluate(
                worker.workerId(),

                com.taskmesh.common.domain
                        .JobType.SIMULATION

        ).availableSlots();
    }

    @Test
    void shouldCoordinateHealthAndAdmissionTransitions() {

        var worker = register(WorkerStatus.ONLINE);

        // Stage 1: Healthy worker with open admission.
        publish(worker, 1L, true);

        var first = state(worker);

        assertEquals(
                CONSISTENT,
                reconcile(worker).outcome()
        );

        assertEquals(4, availableSlots(worker));

        // Stage 2: Close admission without retiring
        // the registered worker.
        publish(worker, 2L, false);

        var closed = state(worker);

        assertEquals(
                CONSISTENT,
                reconcile(worker).outcome()
        );

        assertEquals(0, availableSlots(worker));

        assertEquals("ONLINE", closed.status());

        assertEquals(
                first.version() + 1,
                closed.version()
        );

        assertEquals(
                first.instanceId(),
                closed.instanceId()
        );

        assertEquals(
                first.activeJobs(),
                closed.activeJobs()
        );

        assertNull(closed.disconnectedAt());

        // Stage 3: Reopen admission using a fresh heartbeat.
        publish(worker, 3L, true);

        var reopened = state(worker);

        assertEquals(
                CONSISTENT,
                reconcile(worker).outcome()
        );

        assertEquals(4, availableSlots(worker));

        assertEquals(
                closed.version() + 1,
                reopened.version()
        );

        assertEquals("ONLINE", reopened.status());

        assertEquals(
                closed.instanceId(),
                reopened.instanceId()
        );

        assertEquals(
                closed.activeJobs(),
                reopened.activeJobs()
        );

        System.out.println(
                "VERIFIED: Open -> Closed -> Reopened admission"
        );
    }

    @Test
    void shouldCoordinateBusyAndDrainingWorkerHealth() {

        var worker = register(WorkerStatus.ONLINE);

        publish(worker, 1L, true);

        assertEquals(4, availableSlots(worker));

        // Simulate a durable BUSY registration with
        // three reserved execution slots.
        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE workers
                        SET status = 'BUSY',
                            active_jobs = 3,
                            version = version + 1,
                            updated_at = clock_timestamp()
                        WHERE id = ?
                          AND instance_id = ?
                        """,

                        worker.id(),
                        worker.instanceId()
                )
        );

        assertEquals(
                CONSISTENT,
                reconcile(worker).outcome()
        );

        assertEquals(1, availableSlots(worker));

        // Simulate entry into DRAINING while the previous
        // presence snapshot still advertises open admission.
        assertEquals(
                1,

                jdbc.update(
                        """
                        UPDATE workers
                        SET status = 'DRAINING',
                            version = version + 1,
                            updated_at = clock_timestamp()
                        WHERE id = ?
                          AND instance_id = ?
                        """,

                        worker.id(),
                        worker.instanceId()
                )
        );

        var draining = state(worker);

        assertEquals(
                ADMISSION_CONFLICT,
                reconcile(worker).outcome()
        );

        assertEquals(0, availableSlots(worker));

        assertEquals(draining, state(worker));

        var invalid = new WorkerPresenceSnapshot(
                worker.workerId(),
                worker.instanceId(),
                2L,
                4,
                3,
                16,
                0,
                true
        );

        var exception = assertThrows(
                WorkerHeartbeatService
                        .HeartbeatRejectedException.class,

                () -> heartbeat.receive(
                        worker.workerId(),
                        invalid
                )
        );

        assertEquals(
                WorkerHeartbeatService
                        .RejectionReason
                        .DRAINING_WORKER_ACCEPTING_WORK,

                exception.reason()
        );

        assertEquals(draining, state(worker));

        // A valid closed-admission heartbeat resolves
        // the observed conflict without changing ownership.
        var corrected = new WorkerPresenceSnapshot(
                worker.workerId(),
                worker.instanceId(),
                3L,
                4,
                3,
                16,
                0,
                false
        );

        assertEquals(
                ACCEPTED,

                heartbeat.receive(
                        worker.workerId(),
                        corrected
                )
        );

        var recovered = state(worker);

        assertEquals(
                CONSISTENT,
                reconcile(worker).outcome()
        );

        assertEquals(0, availableSlots(worker));

        assertEquals("DRAINING", recovered.status());

        assertEquals(3, recovered.activeJobs());

        assertEquals(
                draining.instanceId(),
                recovered.instanceId()
        );

        assertEquals(
                draining.version() + 1,
                recovered.version()
        );

        assertNull(recovered.disconnectedAt());

        System.out.println(
                "VERIFIED: BUSY -> DRAINING health coordination"
        );
    }

    @Test
    void shouldDistinguishHealthyWorkerFromResultBackpressure() {

        var worker = register(WorkerStatus.ONLINE);

        publish(worker, 1L, true);

        assertEquals(4, availableSlots(worker));

        // Execution slots remain free, but pending
        // result storage is completely exhausted.
        var saturated = new WorkerPresenceSnapshot(
                worker.workerId(),
                worker.instanceId(),
                2L,
                4,
                0,
                16,
                16,
                true
        );

        assertEquals(
                ACCEPTED,

                heartbeat.receive(
                        worker.workerId(),
                        saturated
                )
        );

        var baseline = state(worker);

        assertEquals(
                CONSISTENT,
                reconcile(worker).outcome()
        );

        assertEquals(0, availableSlots(worker));

        assertEquals("ONLINE", baseline.status());

        assertEquals(0, baseline.activeJobs());

        assertEquals(baseline, state(worker));

        // One pending result slot becomes available.
        var recovering = new WorkerPresenceSnapshot(
                worker.workerId(),
                worker.instanceId(),
                3L,
                4,
                0,
                16,
                15,
                true
        );

        assertEquals(
                ACCEPTED,

                heartbeat.receive(
                        worker.workerId(),
                        recovering
                )
        );

        assertEquals(1, availableSlots(worker));

        assertEquals(
                CONSISTENT,
                reconcile(worker).outcome()
        );

        // Result backpressure is fully resolved.
        publish(worker, 4L, true);

        assertEquals(4, availableSlots(worker));

        assertEquals(
                CONSISTENT,
                reconcile(worker).outcome()
        );

        var recovered = state(worker);

        assertEquals(
                baseline.version() + 2,
                recovered.version()
        );

        assertEquals(
                baseline.instanceId(),
                recovered.instanceId()
        );

        assertEquals(
                baseline.activeJobs(),
                recovered.activeJobs()
        );

        assertEquals("ONLINE", recovered.status());

        System.out.println(
                "VERIFIED: Result backpressure and capacity recovery"
        );
    }



    @Test
    void shouldIsolatePresenceFailuresAcrossWorkers() {

        var healthy = register(WorkerStatus.ONLINE);

        var corrupted = register(WorkerStatus.ONLINE);

        var missing = register(WorkerStatus.ONLINE);

        publish(healthy, 1L, true);

        publish(corrupted, 1L, true);

        // The third worker deliberately has no presence.

        var healthyBaseline = state(healthy);

        var corruptedBaseline = state(corrupted);

        var missingBaseline = state(missing);

        assertEquals(4, availableSlots(healthy));

        assertEquals(4, availableSlots(corrupted));

        assertEquals(0, availableSlots(missing));

        assertEquals(
                MISSING_BEYOND_GRACE,
                reconcile(missing).outcome()
        );

        var keys = redisPolicy.keysFor(
                corrupted.workerId(),
                corrupted.instanceId()
        );

        String watermark = redis.opsForValue().get(
                keys.watermarkKey()
        );

        assertNotNull(watermark);

        // Corrupt only the second worker's Redis state.
        assertEquals(
                Boolean.TRUE,
                redis.delete(keys.watermarkKey())
        );

        var corruptedReport = reconcile(corrupted);

        assertTrue(
                corruptedReport.outcome() == LOOKUP_FAILED
                || corruptedReport.outcome() == INVALID_PRESENCE
        );

        assertEquals(0, availableSlots(corrupted));

        // The healthy worker remains independently available.
        assertEquals(
                CONSISTENT,
                reconcile(healthy).outcome()
        );

        assertEquals(4, availableSlots(healthy));

        assertEquals(
                MISSING_BEYOND_GRACE,
                reconcile(missing).outcome()
        );

        assertEquals(0, availableSlots(missing));

        // Reconciliation must not change any durable state.
        assertEquals(
                healthyBaseline,
                state(healthy)
        );

        assertEquals(
                corruptedBaseline,
                state(corrupted)
        );

        assertEquals(
                missingBaseline,
                state(missing)
        );

        // Restore the corrupted worker's isolated watermark.
        redis.opsForValue().set(
                keys.watermarkKey(),
                watermark,
                redisPolicy.watermarkTtl()
        );

        publish(corrupted, 2L, true);

        assertEquals(
                CONSISTENT,
                reconcile(corrupted).outcome()
        );

        assertEquals(4, availableSlots(corrupted));

        assertEquals(
                corruptedBaseline.version() + 1,
                state(corrupted).version()
        );

        // The missing worker is still unavailable.
        assertEquals(0, availableSlots(missing));

        // A separate fresh heartbeat restores that worker.
        publish(missing, 1L, true);

        assertEquals(
                CONSISTENT,
                reconcile(missing).outcome()
        );

        assertEquals(4, availableSlots(missing));

        assertEquals(
                missingBaseline.version() + 1,
                state(missing).version()
        );

        // Recovery never changes the healthy registration.
        assertEquals(
                healthyBaseline,
                state(healthy)
        );

        assertEquals(4, availableSlots(healthy));

        System.out.println(
                "VERIFIED: Multi-worker presence failure isolation"
        );
    }

    @Test
    void shouldAllowIndependentWorkerProgressDuringRowLock()
            throws Exception {

        var first = register(WorkerStatus.ONLINE);

        var second = register(WorkerStatus.ONLINE);

        publish(first, 1L, true);

        publish(second, 1L, true);

        var firstBaseline = state(first);

        var secondBaseline = state(second);

        var transactions = new TransactionTemplate(
                transactionManager
        );

        var executor =
                Executors.newSingleThreadExecutor();

        try {

            transactions.executeWithoutResult(status -> {

                // Hold Worker A's PostgreSQL row lock.
                assertEquals(
                        first.id(),

                        jdbc.queryForObject(
                                """
                                SELECT id
                                FROM workers
                                WHERE id = ?
                                FOR UPDATE
                                """,

                                Long.class,
                                first.id()
                        )
                );

                // Worker B must continue independently
                // while Worker A remains locked.
                var future = executor.submit(() -> {

                    publish(second, 2L, true);

                    return reconcile(second);
                });

                var report = assertDoesNotThrow(
                        () -> future.get(
                                10,
                                TimeUnit.SECONDS
                        ),

                        "Independent worker must not be "
                                + "blocked by another worker's row lock"
                );

                assertEquals(
                        CONSISTENT,
                        report.outcome()
                );

                assertEquals(
                        second.workerId(),
                        report.workerId()
                );

                assertEquals(
                        second.instanceId(),
                        report.workerInstanceId()
                );

                assertEquals(
                        secondBaseline.version() + 1,
                        report.durableVersion()
                );

                assertEquals(
                        firstBaseline,
                        state(first)
                );
            });

            var secondCommitted = state(second);

            assertEquals(
                    secondBaseline.version() + 1,
                    secondCommitted.version()
            );

            assertFalse(
                    secondCommitted.lastHeartbeatAt()
                            .isBefore(
                                    secondBaseline.lastHeartbeatAt()
                            )
            );

            assertEquals(
                    firstBaseline,
                    state(first)
            );

            assertEquals(4, availableSlots(first));

            assertEquals(4, availableSlots(second));

            // Worker A can also advance after its lock
            // has been released.
            publish(first, 2L, true);

            assertEquals(
                    firstBaseline.version() + 1,
                    state(first).version()
            );

            assertEquals(
                    secondCommitted,
                    state(second)
            );

            assertEquals(
                    CONSISTENT,
                    reconcile(first).outcome()
            );

            assertEquals(
                    CONSISTENT,
                    reconcile(second).outcome()
            );

            System.out.println(
                    "VERIFIED: Independent worker row-lock isolation"
            );

        } finally {

            executor.shutdownNow();

            assertTrue(
                    executor.awaitTermination(
                            10,
                            TimeUnit.SECONDS
                    )
            );
        }
    }

}
