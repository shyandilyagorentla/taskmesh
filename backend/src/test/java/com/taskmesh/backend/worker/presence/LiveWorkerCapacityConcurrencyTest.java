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

import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
class LiveWorkerCapacityConcurrencyTest {

    private static final String NAMESPACE =
            "test-capacity-lock-"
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

    @Autowired
    private PlatformTransactionManager transactionManager;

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
    }

    @AfterEach
    void removeFixtures() {

        for (WorkerFixture worker : fixtures) {

            try {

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

            } finally {

                jdbc.update(
                        """
                        DELETE FROM workers
                        WHERE worker_id = ?
                          AND instance_id = ?
                        """,
                        worker.workerId(),
                        worker.instanceId()
                );
            }
        }
    }

    @Test
    void shouldRejectAdmissionClosedWhileWaitingForWorkerLock()
            throws Exception {

        var worker = createWorker();

        publish(worker, 1, true);

        verifyWaitingReservation(
                worker,
                lockedWorker -> publish(
                        lockedWorker,
                        2,
                        false
                ),
                false
        );

        assertUnchanged(worker);
    }

    @Test
    void shouldRejectMissingPresenceAfterWaitingForWorkerLock()
            throws Exception {

        var worker = createWorker();

        publish(worker, 1, true);

        verifyWaitingReservation(
                worker,
                lockedWorker -> {

                    var keys = policy.keysFor(
                            lockedWorker.workerId(),
                            lockedWorker.instanceId()
                    );

                    assertTrue(
                            Boolean.TRUE.equals(
                                    redis.delete(
                                            keys.presenceKey()
                                    )
                            )
                    );
                },
                false
        );

        assertUnchanged(worker);
    }

    @Test
    void shouldAllowIndependentWorkerReservationWhileAnotherIsLocked()
            throws Exception {

        var workerA = createWorker();

        var workerB = createWorker();

        publish(workerA, 1, true);

        publish(workerB, 1, true);

        verifyWaitingReservation(
                workerA,

                lockedWorker -> {

                    assertTrue(
                            reserveInTransaction(workerB),
                            "Worker B must not depend on worker A's lock"
                    );

                    assertEquals(
                            1,
                            activeJobs(workerB)
                    );

                    assertEquals(
                            0,
                            activeJobs(lockedWorker)
                    );
                },

                true
        );

        assertEquals(1, activeJobs(workerA));

        assertEquals(1, activeJobs(workerB));

        assertEquals(1L, version(workerA));

        assertEquals(1L, version(workerB));
    }

    @Test
    void shouldRestoreLiveReservationAfterTransactionRollback() {

        var worker = createWorker();

        publish(worker, 1, true);

        transaction().executeWithoutResult(status -> {

            configureTimeouts();

            assertTrue(reserve(worker));

            assertEquals(1, activeJobs(worker));

            assertEquals(1L, version(worker));

            status.setRollbackOnly();
        });

        assertUnchanged(worker);

        var snapshot = presence.find(
                worker.workerId(),
                worker.instanceId()
        ).orElseThrow();

        assertEquals(
                1L,
                snapshot.heartbeatSequence()
        );

        assertTrue(
                snapshot.acceptingWork()
        );

        assertTrue(
                reserveInTransaction(worker)
        );

        assertEquals(1, activeJobs(worker));

        assertEquals(1L, version(worker));
    }

    private void verifyWaitingReservation(
            WorkerFixture worker,
            Consumer<WorkerFixture> whileLocked,
            boolean expectedReservation
    ) throws Exception {

        ExecutorService executor =
                Executors.newSingleThreadExecutor();

        CountDownLatch workerLocked =
                new CountDownLatch(1);

        CompletableFuture<Integer> waitingPid =
                new CompletableFuture<>();

        Future<Boolean> waitingReservation =
                executor.submit(() -> {

                    if (!workerLocked.await(
                            10,
                            TimeUnit.SECONDS
                    )) {

                        throw new IllegalStateException(
                                "Worker lock acquisition timed out"
                        );
                    }

                    return transaction().execute(status -> {

                        configureTimeouts();

                        waitingPid.complete(
                                databasePid()
                        );

                        return reserve(worker);
                    });
                });

        try {

            transaction().executeWithoutResult(status -> {

                configureTimeouts();

                int ownerPid = databasePid();

                Long lockedWorkerId = jdbc.queryForObject(
                        """
                        SELECT id
                        FROM workers
                        WHERE worker_id = ?
                          AND instance_id = ?
                        FOR UPDATE
                        """,

                        Long.class,

                        worker.workerId(),
                        worker.instanceId()
                );

                assertNotNull(lockedWorkerId);

                workerLocked.countDown();

                int contenderPid =
                        awaitPid(waitingPid);

                assertNotEquals(
                        ownerPid,
                        contenderPid
                );

                awaitDatabaseBlocking(
                        ownerPid,
                        contenderPid
                );

                assertFalse(
                        waitingReservation.isDone(),
                        "Reservation must wait for the worker row lock"
                );

                // Change Redis presence or reserve an
                // independent worker while A remains locked.
                whileLocked.accept(worker);

                assertFalse(
                        waitingReservation.isDone(),
                        "Worker lock must still be held"
                );
            });

            boolean accepted = Boolean.TRUE.equals(
                    waitingReservation.get(
                            25,
                            TimeUnit.SECONDS
                    )
            );

            assertEquals(
                    expectedReservation,
                    accepted
            );

        } finally {

            workerLocked.countDown();

            executor.shutdownNow();

            assertTrue(
                    executor.awaitTermination(
                            35,
                            TimeUnit.SECONDS
                    ),
                    "Reservation executor did not terminate"
            );
        }
    }

    private void awaitDatabaseBlocking(
            int ownerPid,
            int contenderPid
    ) {

        long deadline =
                System.nanoTime()
                + TimeUnit.SECONDS.toNanos(5);

        while (System.nanoTime() < deadline) {

            Boolean blocked = jdbc.queryForObject(
                    """
                    SELECT ? = ANY(
                        pg_blocking_pids(?)
                    )
                    """,

                    Boolean.class,

                    ownerPid,
                    contenderPid
            );

            if (Boolean.TRUE.equals(blocked)) {

                return;
            }

            try {

                Thread.sleep(25);

            } catch (InterruptedException exception) {

                Thread.currentThread().interrupt();

                throw new AssertionError(
                        "Interrupted while observing worker lock",
                        exception
                );
            }
        }

        fail(
                "Expected PostgreSQL worker lock "
                + "contention was not observed"
        );
    }

    private static int awaitPid(
            CompletableFuture<Integer> future
    ) {

        try {

            return future.get(
                    5,
                    TimeUnit.SECONDS
            );

        } catch (InterruptedException exception) {

            Thread.currentThread().interrupt();

            throw new AssertionError(
                    "Interrupted while obtaining backend PID",
                    exception
            );

        } catch (Exception exception) {

            throw new AssertionError(
                    "Unable to obtain backend PID",
                    exception
            );
        }
    }

    private TransactionTemplate transaction() {

        TransactionTemplate template =
                new TransactionTemplate(
                        transactionManager
                );

        template.setPropagationBehavior(
                TransactionDefinition
                        .PROPAGATION_REQUIRES_NEW
        );

        template.setIsolationLevel(
                TransactionDefinition
                        .ISOLATION_READ_COMMITTED
        );

        template.setTimeout(30);

        return template;
    }

    private void configureTimeouts() {

        jdbc.execute(
                "SET LOCAL lock_timeout = '15s'"
        );

        jdbc.execute(
                "SET LOCAL statement_timeout = '20s'"
        );
    }

    private int databasePid() {

        return jdbc.queryForObject(
                "SELECT pg_backend_pid()",
                Integer.class
        );
    }

    private boolean reserveInTransaction(
            WorkerFixture worker
    ) {

        return Boolean.TRUE.equals(
                transaction().execute(status -> {

                    configureTimeouts();

                    return reserve(worker);
                })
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

    private WorkerFixture createWorker() {

        String workerId =
                "capacity-live-lock-"
                + UUID.randomUUID();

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
                    'Live capacity concurrency worker',
                    'ONLINE',
                    'test-1.0',
                    2,
                    0,
                    60,
                    CAST(? AS jsonb)
                )
                """,

                workerId,
                instanceId,
                "[\"SIMULATION\"]"
        );

        assertEquals(1, inserted);

        return worker;
    }

    private void publish(
            WorkerFixture worker,
            long sequence,
            boolean accepting
    ) {

        var snapshot = new WorkerPresenceSnapshot(
                worker.workerId(),
                worker.instanceId(),
                sequence,
                2,
                0,
                2,
                0,
                accepting
        );

        assertEquals(
                WorkerPresenceRedisRepository
                        .UpdateResult.ACCEPTED,

                presence.update(
                        snapshot,
                        60
                )
        );
    }

    private int activeJobs(
            WorkerFixture worker
    ) {

        return jdbc.queryForObject(
                """
                SELECT active_jobs
                FROM workers
                WHERE worker_id = ?
                  AND instance_id = ?
                """,

                Integer.class,

                worker.workerId(),
                worker.instanceId()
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
                  AND instance_id = ?
                """,

                Long.class,

                worker.workerId(),
                worker.instanceId()
        );
    }

    private void assertUnchanged(
            WorkerFixture worker
    ) {

        assertEquals(0, activeJobs(worker));

        assertEquals(0L, version(worker));
    }
}
