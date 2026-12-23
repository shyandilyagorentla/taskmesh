package com.taskmesh.backend.execution;

import com.taskmesh.backend.entity.AppUser;
import com.taskmesh.backend.entity.Job;

import com.taskmesh.backend.repository.AppUserRepository;
import com.taskmesh.backend.repository.JobRepository;

import com.taskmesh.common.domain.*;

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

import java.time.OffsetDateTime;
import java.time.ZoneOffset;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

import static com.taskmesh.backend.execution
        .DistributedWorkerCapacityReleaseService.ReleaseMode.*;

import com.taskmesh.backend.execution
        .DistributedWorkerCapacityReleaseService.Ownership;

import com.taskmesh.backend.execution
        .DistributedWorkerCapacityReleaseService.ReleaseMode;

@SpringBootTest
@ActiveProfiles("test")
class DistributedWorkerCapacityReleaseConcurrencyTest {

    @Autowired
    private DistributedWorkerCapacityReleaseService release;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private AppUserRepository users;

    @Autowired
    private JobRepository jobs;

    @Autowired
    private PlatformTransactionManager transactionManager;

    private final List<Fixture> fixtures =
            new ArrayList<>();

    private record Fixture(
            long userId,
            long jobId,
            Ownership ownership
    ) {}

    private record DurableState(
            int activeJobs,
            long workerVersion,
            String leaseStatus,
            long leaseVersion,
            OffsetDateTime releasedAt,
            String releaseReason
    ) {}

    @BeforeEach
    void verifyTestDatabase() {

        assertEquals(
                "taskmesh_test",
                jdbc.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );
    }

    @AfterEach
    void removeFixtures() {

        for (Fixture fixture : fixtures) {

            transaction().executeWithoutResult(status -> {

                configureTimeouts();

                Ownership ownership =
                        fixture.ownership();

                jdbc.update(
                        """
                        DELETE FROM execution_leases
                        WHERE execution_id = ?
                          AND attempt_id = ?
                        """,
                        ownership.executionRowId(),
                        ownership.attemptId()
                );

                jdbc.update(
                        """
                        DELETE FROM execution_attempts
                        WHERE id = ?
                        """,
                        ownership.attemptId()
                );

                jdbc.update(
                        """
                        DELETE FROM job_executions
                        WHERE id = ?
                        """,
                        ownership.executionRowId()
                );

                jdbc.update(
                        """
                        DELETE FROM jobs
                        WHERE id = ?
                        """,
                        fixture.jobId()
                );

                jdbc.update(
                        """
                        DELETE FROM app_users
                        WHERE id = ?
                        """,
                        fixture.userId()
                );

                jdbc.update(
                        """
                        DELETE FROM workers
                        WHERE id = ?
                          AND instance_id = ?
                        """,
                        ownership.workerRegistryId(),
                        ownership.workerInstanceId()
                );
            });
        }
    }

    @Test
    void shouldRejectConcurrentDuplicateAfterFirstReleaseCommits()
            throws Exception {

        Fixture fixture = createFixture(false);

        verifyConcurrentRelease(
                fixture,
                RELEASED,
                false
        );
    }

    @Test
    void shouldAcceptWaitingReleaseAfterFirstReleaseRollsBack()
            throws Exception {

        Fixture fixture = createFixture(false);

        verifyConcurrentRelease(
                fixture,
                RELEASED,
                true
        );
    }

    @Test
    void shouldRestoreWorkerAndLeaseAfterReleaseRollback() {

        Fixture fixture = createFixture(false);

        DurableState before = readState(fixture);

        assertInitialState(before);

        transaction().executeWithoutResult(status -> {

            configureTimeouts();

            assertTrue(
                    release.tryRelease(
                            fixture.ownership(),
                            RELEASED
                    )
            );

            assertReleased(
                    readState(fixture),
                    RELEASED
            );

            status.setRollbackOnly();
        });

        assertEquals(
                before,
                readState(fixture),
                "Rollback must restore both worker and lease"
        );

        assertTrue(
                Boolean.TRUE.equals(
                        transaction().execute(status -> {

                            configureTimeouts();

                            return release.tryRelease(
                                    fixture.ownership(),
                                    RELEASED
                            );
                        })
                )
        );

        assertReleased(
                readState(fixture),
                RELEASED
        );
    }

    @Test
    void shouldRecoverExpiredOwnershipOnlyOnceConcurrently()
            throws Exception {

        Fixture fixture = createFixture(true);

        verifyConcurrentRelease(
                fixture,
                EXPIRED,
                false
        );
    }

    private void verifyConcurrentRelease(
            Fixture fixture,
            ReleaseMode mode,
            boolean rollbackFirst
    ) throws Exception {

        assertInitialState(
                readState(fixture)
        );

        ExecutorService executor =
                Executors.newSingleThreadExecutor();

        CountDownLatch firstReleased =
                new CountDownLatch(1);

        CompletableFuture<Integer> contenderPid =
                new CompletableFuture<>();

        Future<Boolean> contender =
                executor.submit(() -> {

                    if (!firstReleased.await(
                            10,
                            TimeUnit.SECONDS
                    )) {

                        throw new IllegalStateException(
                                "First release timed out"
                        );
                    }

                    return transaction().execute(status -> {

                        configureTimeouts();

                        contenderPid.complete(
                                databasePid()
                        );

                        return release.tryRelease(
                                fixture.ownership(),
                                mode
                        );
                    });
                });

        try {

            transaction().executeWithoutResult(status -> {

                configureTimeouts();

                int ownerPid = databasePid();

                assertTrue(
                        release.tryRelease(
                                fixture.ownership(),
                                mode
                        )
                );

                assertReleased(
                        readState(fixture),
                        mode
                );

                firstReleased.countDown();

                int waitingPid =
                        awaitPid(contenderPid);

                assertNotEquals(
                        ownerPid,
                        waitingPid,
                        "Transactions require independent connections"
                );

                awaitDatabaseBlocking(
                        ownerPid,
                        waitingPid
                );

                assertFalse(
                        contender.isDone(),
                        "Second release must wait for the worker lock"
                );

                if (rollbackFirst) {

                    status.setRollbackOnly();
                }
            });

            boolean accepted =
                    Boolean.TRUE.equals(
                            contender.get(
                                    25,
                                    TimeUnit.SECONDS
                            )
                    );

            assertEquals(
                    rollbackFirst,
                    accepted
            );

            // Regardless of which transaction succeeds,
            // the final durable release occurs only once.
            assertReleased(
                    readState(fixture),
                    mode
            );

        } finally {

            firstReleased.countDown();

            executor.shutdownNow();

            assertTrue(
                    executor.awaitTermination(
                            35,
                            TimeUnit.SECONDS
                    ),
                    "Release executor did not terminate"
            );
        }
    }

    private Fixture createFixture(
            boolean expired
    ) {

        Fixture fixture = transaction().execute(status -> {

            configureTimeouts();

            AppUser actor = new AppUser();

            actor.setEmail(
                    UUID.randomUUID()
                    + "@taskmesh.test"
            );

            actor.setFullName(
                    "Capacity Release Concurrency User"
            );

            actor.setPasswordHash(
                    "test-only-password-hash"
            );

            actor.setRole(UserRole.OPERATOR);

            actor.setEnabled(true);

            actor = users.saveAndFlush(actor);

            Job job = new Job();

            job.setCreatedBy(actor.getId());

            job.setName(
                    "Capacity release concurrency job"
            );

            job.setDescription(
                    "Concurrent ownership release fixture"
            );

            job.setJobType(JobType.SIMULATION);

            job.setStatus(JobStatus.ACTIVE);

            job.setPriority(JobPriority.NORMAL);

            job.setPayload(
                    Map.of("durationMs", 500)
            );

            job.setTimeoutSeconds(300);

            job.setMaxRetries(3);

            job.setRetryDelaySeconds(10);

            job = jobs.saveAndFlush(job);

            UUID instanceId = UUID.randomUUID();

            Long workerId = jdbc.queryForObject(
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
                        'Release concurrency worker',
                        'ONLINE',
                        'test-1.0',
                        2,
                        1,
                        CAST(? AS jsonb)
                    )
                    RETURNING id
                    """,

                    Long.class,

                    "capacity-release-concurrency-"
                            + UUID.randomUUID(),

                    instanceId,

                    "[\"SIMULATION\"]"
            );

            assertNotNull(workerId);

            OffsetDateTime started =
                    OffsetDateTime.now(ZoneOffset.UTC)
                            .minusMinutes(2);

            OffsetDateTime completed =
                    started.plusSeconds(10);

            OffsetDateTime expires =
                    started.plusSeconds(
                            expired ? 30 : 600
                    );

            Long executionId = jdbc.queryForObject(
                    """
                    INSERT INTO job_executions (
                        job_id,
                        trigger_type,
                        status,
                        job_type,
                        priority,
                        timeout_seconds,
                        max_retries,
                        retry_delay_seconds,
                        attempt_count,
                        scheduled_at,
                        available_at,
                        queued_at,
                        started_at
                    )
                    VALUES (
                        ?,
                        'DEPENDENCY',
                        'RUNNING',
                        'SIMULATION',
                        'NORMAL',
                        300,
                        3,
                        10,
                        1,
                        ?, ?, ?, ?
                    )
                    RETURNING id
                    """,

                    Long.class,

                    job.getId(),
                    started,
                    started,
                    started,
                    started
            );

            assertNotNull(executionId);

            Long attemptId = jdbc.queryForObject(
                    """
                    INSERT INTO execution_attempts (
                        execution_id,
                        worker_id,
                        worker_instance_id,
                        attempt_number,
                        fencing_token,
                        status,
                        started_at,
                        completed_at
                    )
                    VALUES (
                        ?, ?, ?,
                        1,
                        1,
                        ?,
                        ?,
                        ?
                    )
                    RETURNING id
                    """,

                    Long.class,

                    executionId,
                    workerId,
                    instanceId,
                    expired ? "ABANDONED" : "SUCCEEDED",
                    started,
                    completed
            );

            assertNotNull(attemptId);

            int inserted = jdbc.update(
                    """
                    INSERT INTO execution_leases (
                        execution_id,
                        attempt_id,
                        worker_id,
                        worker_instance_id,
                        fencing_token,
                        status,
                        acquired_at,
                        renewed_at,
                        expires_at
                    )
                    VALUES (
                        ?, ?, ?, ?,
                        1,
                        'ACTIVE',
                        ?, ?, ?
                    )
                    """,

                    executionId,
                    attemptId,
                    workerId,
                    instanceId,
                    started,
                    started,
                    expires
            );

            assertEquals(1, inserted);

            return new Fixture(
                    actor.getId(),
                    job.getId(),

                    new Ownership(
                            workerId,
                            instanceId,
                            executionId,
                            attemptId,
                            1L
                    )
            );
        });

        assertNotNull(fixture);

        fixtures.add(fixture);

        return fixture;
    }

    private DurableState readState(
            Fixture fixture
    ) {

        Ownership ownership =
                fixture.ownership();

        return jdbc.queryForObject(
                """
                SELECT
                    w.active_jobs,
                    w.version AS worker_version,
                    l.status AS lease_status,
                    l.version AS lease_version,
                    l.released_at,
                    l.release_reason
                FROM workers w
                JOIN execution_leases l
                    ON l.worker_id = w.id
                WHERE w.id = ?
                  AND w.instance_id = ?
                  AND l.execution_id = ?
                  AND l.attempt_id = ?
                """,

                (rs, number) -> new DurableState(
                        rs.getInt("active_jobs"),
                        rs.getLong("worker_version"),
                        rs.getString("lease_status"),
                        rs.getLong("lease_version"),
                        rs.getObject(
                                "released_at",
                                OffsetDateTime.class
                        ),
                        rs.getString("release_reason")
                ),

                ownership.workerRegistryId(),
                ownership.workerInstanceId(),
                ownership.executionRowId(),
                ownership.attemptId()
        );
    }

    private static void assertInitialState(
            DurableState state
    ) {

        assertNotNull(state);

        assertEquals(1, state.activeJobs());

        assertEquals(0L, state.workerVersion());

        assertEquals("ACTIVE", state.leaseStatus());

        assertEquals(0L, state.leaseVersion());

        assertNull(state.releasedAt());

        assertNull(state.releaseReason());
    }

    private static void assertReleased(
            DurableState state,
            ReleaseMode mode
    ) {

        assertNotNull(state);

        assertEquals(0, state.activeJobs());

        assertEquals(1L, state.workerVersion());

        assertEquals(
                mode.name(),
                state.leaseStatus()
        );

        assertEquals(1L, state.leaseVersion());

        assertNotNull(state.releasedAt());

        assertEquals(
                mode == EXPIRED
                        ? "LEASE_EXPIRED"
                        : "ATTEMPT_COMPLETED",

                state.releaseReason()
        );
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
                        "Interrupted while observing release lock",
                        exception
                );
            }
        }

        fail(
                "Expected PostgreSQL release lock "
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
                    "Interrupted while obtaining database PID",
                    exception
            );

        } catch (Exception exception) {

            throw new AssertionError(
                    "Unable to obtain competing database PID",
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

    private void configureTimeouts() {

        jdbc.execute(
                "SET LOCAL lock_timeout = '15s'"
        );

        jdbc.execute(
                "SET LOCAL statement_timeout = '20s'"
        );
    }
}
