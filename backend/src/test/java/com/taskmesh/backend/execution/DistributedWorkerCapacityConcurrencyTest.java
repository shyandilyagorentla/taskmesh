package com.taskmesh.backend.execution;

import com.taskmesh.common.domain.JobType;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;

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

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
class DistributedWorkerCapacityConcurrencyTest {

    @Autowired
    private DistributedWorkerCapacityRepository capacity;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private PlatformTransactionManager transactionManager;

    private final List<String> fixtureIds =
            new ArrayList<>();

    private record WorkerFixture(
            String workerId,
            UUID instanceId
    ) {}

    @BeforeEach
    void verifyTestDatabase() {

        assertEquals(
                "taskmesh_test",
                jdbc.queryForObject(
                        "SELECT current_database()",
                        String.class
                ),
                "Concurrency fixtures require the test database"
        );
    }

    @AfterEach
    void removeFixtures() {

        for (String workerId : fixtureIds) {

            jdbc.update(
                    """
                    DELETE FROM workers
                    WHERE worker_id = ?
                    """,
                    workerId
            );
        }
    }

    @Test
    void shouldAllowOnlyOneConcurrentReservationForOneSlot()
            throws Exception {

        var worker = createWorker(1);

        long accepted = runConcurrentReservations(
                worker,
                6
        );

        assertEquals(1L, accepted);

        assertEquals(1, activeJobs(worker));

        assertEquals(1L, version(worker));
    }

    @Test
    void shouldNeverExceedCapacityUnderConcurrentReservations()
            throws Exception {

        var worker = createWorker(3);

        long accepted = runConcurrentReservations(
                worker,
                8
        );

        assertEquals(3L, accepted);

        assertEquals(3, activeJobs(worker));

        assertEquals(3L, version(worker));
    }

    @Test
    void shouldRestoreCapacityAndVersionAfterRollback() {

        var worker = createWorker(1);

        transaction().executeWithoutResult(status -> {

            configureTransactionTimeouts();

            assertTrue(reserve(worker));

            assertEquals(1, activeJobs(worker));

            assertEquals(1L, version(worker));

            status.setRollbackOnly();
        });

        assertEquals(0, activeJobs(worker));

        assertEquals(0L, version(worker));

        assertTrue(reserveInTransaction(worker));

        assertEquals(1, activeJobs(worker));

        assertEquals(1L, version(worker));
    }

    @Test
    void shouldRejectWaitingReservationAfterFirstTransactionCommits()
            throws Exception {

        verifyWaitingReservation(false);
    }

    @Test
    void shouldAcceptWaitingReservationAfterFirstTransactionRollsBack()
            throws Exception {

        verifyWaitingReservation(true);
    }

    private long runConcurrentReservations(
            WorkerFixture worker,
            int contenders
    ) throws Exception {

        ExecutorService executor =
                Executors.newFixedThreadPool(contenders);

        CountDownLatch ready =
                new CountDownLatch(contenders);

        CountDownLatch start =
                new CountDownLatch(1);

        List<Future<Boolean>> futures =
                new ArrayList<>();

        try {

            for (int i = 0; i < contenders; i++) {

                futures.add(
                        executor.submit(() -> {

                            ready.countDown();

                            if (!start.await(
                                    10,
                                    TimeUnit.SECONDS
                            )) {

                                throw new IllegalStateException(
                                        "Reservation start timed out"
                                );
                            }

                            return reserveInTransaction(
                                    worker
                            );
                        })
                );
            }

            assertTrue(
                    ready.await(
                            10,
                            TimeUnit.SECONDS
                    ),
                    "Reservation contenders did not become ready"
            );

            start.countDown();

            long accepted = 0;

            for (Future<Boolean> future : futures) {

                if (Boolean.TRUE.equals(
                        future.get(
                                30,
                                TimeUnit.SECONDS
                        )
                )) {

                    accepted++;
                }
            }

            return accepted;

        } finally {

            start.countDown();

            shutdown(executor);
        }
    }

    private void verifyWaitingReservation(
            boolean rollbackFirst
    ) throws Exception {

        var worker = createWorker(1);

        ExecutorService executor =
                Executors.newSingleThreadExecutor();

        CountDownLatch firstReserved =
                new CountDownLatch(1);

        CompletableFuture<Integer> contenderPid =
                new CompletableFuture<>();

        Future<Boolean> contender =
                executor.submit(() -> {

                    if (!firstReserved.await(
                            10,
                            TimeUnit.SECONDS
                    )) {

                        throw new IllegalStateException(
                                "First reservation timed out"
                        );
                    }

                    return transaction().execute(status -> {

                        configureTransactionTimeouts();

                        contenderPid.complete(
                                databasePid()
                        );

                        return reserve(worker);
                    });
                });

        try {

            transaction().executeWithoutResult(status -> {

                configureTransactionTimeouts();

                int ownerPid = databasePid();

                assertTrue(reserve(worker));

                assertEquals(1, activeJobs(worker));

                firstReserved.countDown();

                int waitingPid = awaitPid(
                        contenderPid
                );

                assertNotEquals(
                        ownerPid,
                        waitingPid,
                        "Transactions must use separate connections"
                );

                awaitDatabaseBlocking(
                        ownerPid,
                        waitingPid
                );

                assertFalse(
                        contender.isDone(),
                        "Competing reservation must wait for the row lock"
                );

                if (rollbackFirst) {

                    status.setRollbackOnly();
                }
            });

            boolean contenderAccepted =
                    Boolean.TRUE.equals(
                            contender.get(
                                    20,
                                    TimeUnit.SECONDS
                            )
                    );

            assertEquals(
                    rollbackFirst,
                    contenderAccepted
            );

            assertEquals(1, activeJobs(worker));

            assertEquals(1L, version(worker));

        } finally {

            firstReserved.countDown();

            shutdown(executor);
        }
    }

    private void awaitDatabaseBlocking(
            int ownerPid,
            int waitingPid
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
                    waitingPid
            );

            if (Boolean.TRUE.equals(blocked)) {

                return;
            }

            try {

                Thread.sleep(25);

            } catch (InterruptedException exception) {

                Thread.currentThread().interrupt();

                throw new AssertionError(
                        "Interrupted while observing database lock",
                        exception
                );
            }
        }

        fail(
                "Competing transaction did not wait "
                + "for the expected PostgreSQL row lock"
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
                    "Unable to obtain competing transaction PID",
                    exception
            );
        }
    }

    private int databasePid() {

        return jdbc.queryForObject(
                "SELECT pg_backend_pid()",
                Integer.class
        );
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

    private void configureTransactionTimeouts() {

        jdbc.execute(
                "SET LOCAL lock_timeout = '15s'"
        );

        jdbc.execute(
                "SET LOCAL statement_timeout = '20s'"
        );
    }

    private boolean reserveInTransaction(
            WorkerFixture worker
    ) {

        return Boolean.TRUE.equals(
                transaction().execute(status -> {

                    configureTransactionTimeouts();

                    return reserve(worker);
                })
        );
    }

    private boolean reserve(
            WorkerFixture worker
    ) {

        return capacity.tryReserve(
                worker.workerId(),
                worker.instanceId(),
                JobType.SIMULATION
        );
    }

    private WorkerFixture createWorker(
            int maximumCapacity
    ) {

        String workerId =
                "capacity-concurrency-" + UUID.randomUUID();

        UUID instanceId =
                UUID.randomUUID();

        fixtureIds.add(workerId);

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
                    supported_job_types
                )
                VALUES (
                    ?, ?,
                    'Capacity concurrency worker',
                    'ONLINE',
                    'test-1.0',
                    ?,
                    0,
                    CAST(? AS jsonb)
                )
                """,
                workerId,
                instanceId,
                maximumCapacity,
                "[\"SIMULATION\"]"
        );

        assertEquals(1, inserted);

        return new WorkerFixture(
                workerId,
                instanceId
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

    private static void shutdown(
            ExecutorService executor
    ) throws InterruptedException {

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
