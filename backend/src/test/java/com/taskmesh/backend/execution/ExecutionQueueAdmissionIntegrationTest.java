package com.taskmesh.backend.execution;

import com.taskmesh.backend.entity.AppUser;
import com.taskmesh.backend.entity.Job;

import com.taskmesh.backend.repository.AppUserRepository;
import com.taskmesh.backend.repository.JobRepository;

import com.taskmesh.common.domain.*;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import org.springframework.jdbc.core.JdbcTemplate;

import org.springframework.test.context.ActiveProfiles;

import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.OffsetDateTime;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(properties = {
        "taskmesh.execution.queue.max-queued=2"
})
@ActiveProfiles("test")
@Transactional
class ExecutionQueueAdmissionIntegrationTest {

    @Autowired
    private ExecutionQueueAdmissionPolicy admission;

    @Autowired
    private ExecutionLifecycleService lifecycle;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private AppUserRepository users;

    @Autowired
    private JobRepository jobs;

    @Autowired
    private PlatformTransactionManager transactionManager;

    private OffsetDateTime now;

    private Long actorId;

    private final List<Long> jobIds =
            new ArrayList<>();

    private record Fixture(
            long jobId,
            long executionId
    ) {}

    @BeforeEach
    void prepare() {

        assertEquals(
                "taskmesh_test",

                jdbc.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );

        assertEquals(2, admission.maximumQueued());

        assertEquals(0L, queuedCount());

        now = jdbc.queryForObject(
                "SELECT clock_timestamp()",
                OffsetDateTime.class
        );

        assertNotNull(now);

        AppUser actor = new AppUser();

        actor.setEmail(
                UUID.randomUUID()
                        + "@taskmesh.test"
        );

        actor.setFullName(
                "Queue Admission Integration User"
        );

        actor.setPasswordHash(
                "test-only-password-hash"
        );

        actor.setRole(UserRole.OPERATOR);

        actor.setEnabled(true);

        actorId = users.saveAndFlush(actor).getId();
    }

    @AfterEach
    void cleanupCommittedFixtures() {

        // Ordinary test transactions are rolled back.
        // The concurrency test uses committed fixtures.

        if (TransactionSynchronizationManager
                .isActualTransactionActive()) {

            return;
        }

        var transactions = new TransactionTemplate(
                transactionManager
        );

        transactions.executeWithoutResult(status -> {

            for (long jobId : jobIds) {

                jdbc.update(
                        """
                        DELETE FROM audit_logs

                        WHERE resource_type = 'EXECUTION'

                          AND resource_id IN (

                              SELECT execution_id::text

                              FROM job_executions

                              WHERE job_id = ?
                          )
                        """,

                        jobId
                );

                jdbc.update(
                        """
                        DELETE FROM outbox_events

                        WHERE aggregate_type = 'EXECUTION'

                          AND aggregate_id::text IN (

                              SELECT execution_id::text

                              FROM job_executions

                              WHERE job_id = ?
                          )
                        """,

                        jobId
                );

                jdbc.update(
                        "DELETE FROM job_executions WHERE job_id = ?",
                        jobId
                );

                jdbc.update(
                        "DELETE FROM jobs WHERE id = ?",
                        jobId
                );
            }

            if (actorId != null) {

                jdbc.update(
                        "DELETE FROM app_users WHERE id = ?",
                        actorId
                );
            }
        });
    }

    @Test
    void shouldEnforceConfiguredQueueAdmissionLimit() {

        Fixture first = createScheduled();

        Fixture second = createScheduled();

        Fixture third = createScheduled();

        assertTrue(enqueue(first));

        assertTrue(enqueue(second));

        assertEquals(2L, queuedCount());

        var before = snapshot(third);

        assertFalse(enqueue(third));

        assertEquals(before, snapshot(third));

        assertEquals("SCHEDULED", status(third));

        assertEquals(2L, queuedCount());

        assertFalse(enqueue(third));

        assertEquals(before, snapshot(third));
    }

    @Test
    void shouldResumeAdmissionAfterQueueCapacityBecomesAvailable() {

        Fixture first = createScheduled();

        Fixture second = createScheduled();

        Fixture waiting = createScheduled();

        assertTrue(enqueue(first));

        assertTrue(enqueue(second));

        assertFalse(enqueue(waiting));

        assertTrue(
                lifecycle.claim(
                        first.jobId(),
                        first.executionId(),
                        now.toInstant()
                ).isPresent()
        );

        assertEquals(1L, queuedCount());

        assertTrue(enqueue(waiting));

        assertEquals("QUEUED", status(waiting));

        assertEquals(2L, queuedCount());

        assertEquals("RUNNING", status(first));
    }

    @Test
    void shouldPreserveDueLocalRetryWhileQueueIsFull() {

        Fixture first = createScheduled();

        Fixture second = createScheduled();

        Fixture retry = createScheduled();

        assertTrue(enqueue(first));

        assertTrue(enqueue(second));

        assertEquals(

                1,

                jdbc.update(
                        """
                        UPDATE job_executions

                        SET status = 'RETRY_SCHEDULED',

                            execution_engine = 'LOCAL',

                            attempt_count = 1,

                            started_at = ?,

                            queued_at = ?,

                            next_retry_at = available_at,

                            error_message = 'TRANSIENT_FAILURE: test'

                        WHERE id = ?
                        """,

                        now.minusSeconds(120),

                        now.minusSeconds(180),

                        retry.executionId()
                )
        );

        var before = snapshot(retry);

        assertFalse(
                lifecycle.requeueRetry(
                        retry.jobId(),
                        retry.executionId(),
                        now.toInstant()
                )
        );

        assertEquals(before, snapshot(retry));

        assertEquals("RETRY_SCHEDULED", status(retry));

        assertEquals(2L, queuedCount());

        assertTrue(
                lifecycle.claim(
                        first.jobId(),
                        first.executionId(),
                        now.toInstant()
                ).isPresent()
        );

        assertTrue(
                lifecycle.requeueRetry(
                        retry.jobId(),
                        retry.executionId(),
                        now.toInstant()
                )
        );

        assertEquals("QUEUED", status(retry));

        assertEquals(2L, queuedCount());

        assertEquals(

                1,

                jdbc.queryForObject(
                        """
                        SELECT attempt_count
                        FROM job_executions
                        WHERE id = ?
                        """,

                        Integer.class,

                        retry.executionId()
                )
        );

        assertNull(
                jdbc.queryForObject(
                        """
                        SELECT next_retry_at
                        FROM job_executions
                        WHERE id = ?
                        """,

                        OffsetDateTime.class,

                        retry.executionId()
                )
        );
    }

    @Test
    @Transactional(propagation = Propagation.NOT_SUPPORTED)
    void shouldSerializeConcurrentAdmissionsAcrossDifferentJobs()
            throws Exception {

        Fixture occupied = createScheduled();

        Fixture first = createScheduled();

        Fixture second = createScheduled();

        assertTrue(enqueue(occupied));

        assertEquals(1L, queuedCount());

        var transactions = new TransactionTemplate(
                transactionManager
        );

        transactions.setIsolationLevel(
                TransactionDefinition.ISOLATION_READ_COMMITTED
        );

        transactions.setTimeout(30);

        var pool = Executors.newFixedThreadPool(2);

        var firstPid = new CompletableFuture<Integer>();

        var secondPid = new CompletableFuture<Integer>();

        var release = new CountDownLatch(1);

        try {

            var firstTask = pool.submit(
                    () -> transactions.execute(tx -> {

                        jdbc.execute(
                                "SET LOCAL lock_timeout = '15s'"
                        );

                        int pid = backendPid();

                        assertTrue(enqueue(first));

                        firstPid.complete(pid);

                        awaitRelease(release);

                        return true;
                    })
            );

            int blockingPid = firstPid.get(
                    10,
                    TimeUnit.SECONDS
            );

            var secondTask = pool.submit(
                    () -> transactions.execute(tx -> {

                        jdbc.execute(
                                "SET LOCAL lock_timeout = '15s'"
                        );

                        secondPid.complete(
                                backendPid()
                        );

                        return enqueue(second);
                    })
            );

            int waitingPid = secondPid.get(
                    10,
                    TimeUnit.SECONDS
            );

            assertNotEquals(
                    blockingPid,
                    waitingPid
            );

            boolean blocked = false;

            long deadline = System.nanoTime()
                    + TimeUnit.SECONDS.toNanos(8);

            while (System.nanoTime() < deadline) {

                blocked = Boolean.TRUE.equals(

                        jdbc.queryForObject(
                                """
                                SELECT CAST(? AS integer)
                                    = ANY(
                                        pg_blocking_pids(
                                            CAST(? AS integer)
                                        )
                                    )
                                """,

                                Boolean.class,

                                blockingPid,

                                waitingPid
                        )
                );

                if (blocked) {

                    break;
                }

                Thread.sleep(20);
            }

            assertTrue(
                    blocked,
                    "Expected real PostgreSQL admission contention"
            );

            assertFalse(secondTask.isDone());

            release.countDown();

            assertTrue(
                    firstTask.get(
                            20,
                            TimeUnit.SECONDS
                    )
            );

            assertFalse(
                    secondTask.get(
                            20,
                            TimeUnit.SECONDS
                    )
            );

            assertEquals(2L, queuedCount());

            assertEquals("QUEUED", status(first));

            assertEquals("SCHEDULED", status(second));

        } finally {

            release.countDown();

            pool.shutdownNow();

            assertTrue(
                    pool.awaitTermination(
                            25,
                            TimeUnit.SECONDS
                    )
            );
        }
    }

    @Test
    void shouldRejectInvalidAdmissionConfiguration() {

        assertThrows(
                IllegalArgumentException.class,

                () -> new ExecutionQueueAdmissionPolicy(
                        jdbc,
                        -1
                )
        );

        assertThrows(
                IllegalArgumentException.class,

                () -> new ExecutionQueueAdmissionPolicy(
                        jdbc,
                        1_000_001
                )
        );
    }

    private Fixture createScheduled() {

        Job job = new Job();

        job.setCreatedBy(actorId);

        job.setName(
                "Admission test " + UUID.randomUUID()
        );

        job.setDescription(
                "Durable queue admission fixture"
        );

        job.setJobType(JobType.SIMULATION);

        job.setPriority(JobPriority.NORMAL);

        job.setStatus(JobStatus.ACTIVE);

        job.setPayload(
                Map.of("durationMs", 500)
        );

        job.setTimeoutSeconds(300);

        job.setMaxRetries(3);

        job.setRetryDelaySeconds(10);

        long jobId = jobs.saveAndFlush(job).getId();

        jobIds.add(jobId);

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
                    available_at
                )

                VALUES (

                    ?,
                    'DEPENDENCY',
                    'SCHEDULED',
                    'SIMULATION',
                    'NORMAL',
                    300,
                    3,
                    10,
                    0,
                    ?,
                    ?
                )

                RETURNING id
                """,

                Long.class,

                jobId,

                now.minusSeconds(300),

                now.minusSeconds(60)
        );

        assertNotNull(executionId);

        return new Fixture(
                jobId,
                executionId
        );
    }

    private boolean enqueue(Fixture fixture) {

        return lifecycle.enqueue(
                fixture.jobId(),
                fixture.executionId(),
                now.toInstant()
        );
    }

    private long queuedCount() {

        return jdbc.queryForObject(
                """
                SELECT COUNT(*)
                FROM job_executions
                WHERE status = 'QUEUED'
                """,

                Long.class
        );
    }

    private String status(Fixture fixture) {

        return jdbc.queryForObject(
                "SELECT status FROM job_executions WHERE id = ?",

                String.class,

                fixture.executionId()
        );
    }

    private Map<String, Object> snapshot(
            Fixture fixture
    ) {

        return jdbc.queryForMap(
                "SELECT * FROM job_executions WHERE id = ?",

                fixture.executionId()
        );
    }

    private int backendPid() {

        return jdbc.queryForObject(
                "SELECT pg_backend_pid()",
                Integer.class
        );
    }

    private static void awaitRelease(
            CountDownLatch release
    ) {

        try {

            assertTrue(
                    release.await(
                            20,
                            TimeUnit.SECONDS
                    )
            );

        } catch (InterruptedException exception) {

            Thread.currentThread().interrupt();

            throw new IllegalStateException(exception);
        }
    }

    @Test
    void shouldPreventStarvationDuringRepeatedCriticalArrivals() {

        var queue = new ExecutionQueueService(
                jdbc,
                lifecycle,
                true
        );

        OffsetDateTime beginning =
                now.minusSeconds(240);

        Fixture low = createScheduled();

        configureAdmissionPriority(
                low,
                JobPriority.LOW,
                beginning
        );

        assertTrue(
                lifecycle.enqueue(
                        low.jobId(),
                        low.executionId(),
                        beginning.toInstant()
                )
        );

        assertEquals(1L, queuedCount());

        for (int cycle = 0; cycle < 4; cycle++) {

            OffsetDateTime reference =
                    beginning.plusSeconds(
                            cycle * 60L
                    );

            Fixture critical = createScheduled();

            configureAdmissionPriority(
                    critical,
                    JobPriority.CRITICAL,
                    reference
            );

            assertTrue(
                    lifecycle.enqueue(
                            critical.jobId(),
                            critical.executionId(),
                            reference.toInstant()
                    )
            );

            assertEquals(2L, queuedCount());

            var claimed = queue.claimNext(
                    reference.toInstant(),
                    100
            ).orElseThrow();

            if (cycle < 3) {

                assertEquals(
                        critical.executionId(),
                        claimed.id().longValue()
                );

                assertEquals(
                        "QUEUED",
                        status(low)
                );

            } else {

                // After 180 seconds, LOW reaches
                // effective CRITICAL priority and
                // wins the eligible-time FIFO tie.

                assertEquals(
                        low.executionId(),
                        claimed.id().longValue()
                );

                assertEquals(
                        JobPriority.LOW,
                        claimed.priority()
                );

                assertEquals(
                        "RUNNING",
                        status(low)
                );

                assertEquals(
                        "QUEUED",
                        status(critical)
                );

                var remaining = queue.claimNext(
                        reference.toInstant(),
                        100
                ).orElseThrow();

                assertEquals(
                        critical.executionId(),
                        remaining.id().longValue()
                );
            }

            assertTrue(
                    queuedCount() <= 2
            );
        }

        assertEquals(0L, queuedCount());

        assertEquals(
                "LOW",

                jdbc.queryForObject(
                        """
                        SELECT priority

                        FROM job_executions

                        WHERE id = ?
                        """,

                        String.class,

                        low.executionId()
                )
        );

        assertEquals(
                1,

                jdbc.queryForObject(
                        """
                        SELECT attempt_count

                        FROM job_executions

                        WHERE id = ?
                        """,

                        Integer.class,

                        low.executionId()
                )
        );
    }


    @Test
    void shouldBoundQueueDuringRepeatedBacklogProcessing() {

        var queue = new ExecutionQueueService(
                jdbc,
                lifecycle,
                true
        );

        List<Fixture> backlog =
                new ArrayList<>();

        for (int index = 0; index < 24; index++) {

            backlog.add(createScheduled());
        }

        assertEquals(0L, queuedCount());

        List<Long> claimedIds =
                new ArrayList<>();

        long peakQueued = 0;

        int totalEnqueued = 0;

        for (int cycle = 0; cycle < 24; cycle++) {

            var result = queue.enqueueDue(
                    now.toInstant(),
                    100
            );

            assertEquals(
                    0,
                    result.failed()
            );

            totalEnqueued += result.enqueued();

            peakQueued = Math.max(
                    peakQueued,
                    queuedCount()
            );

            assertTrue(
                    queuedCount() <= 2,
                    "Queue capacity exceeded"
            );

            var claimed = queue.claimNext(
                    now.toInstant(),
                    100
            ).orElseThrow();

            assertFalse(
                    claimedIds.contains(claimed.id()),
                    "Execution claimed more than once"
            );

            claimedIds.add(claimed.id());

            assertTrue(
                    queuedCount() <= 2
            );
        }

        assertEquals(24, totalEnqueued);

        assertEquals(24, claimedIds.size());

        assertEquals(2L, peakQueued);

        assertEquals(0L, queuedCount());

        assertEquals(

                backlog.stream()
                        .map(Fixture::executionId)
                        .toList(),

                claimedIds
        );

        for (Fixture fixture : backlog) {

            assertEquals(
                    "RUNNING",
                    status(fixture)
            );

            assertEquals(
                    1,

                    jdbc.queryForObject(
                            """
                            SELECT attempt_count

                            FROM job_executions

                            WHERE id = ?
                            """,

                            Integer.class,

                            fixture.executionId()
                    )
            );
        }
    }


    private void configureAdmissionPriority(
            Fixture fixture,
            JobPriority priority,
            OffsetDateTime availableAt
    ) {

        assertEquals(

                1,

                jdbc.update(
                        """
                        UPDATE job_executions

                        SET priority = ?,

                            scheduled_at = ?,

                            available_at = ?

                        WHERE id = ?

                          AND status = 'SCHEDULED'
                        """,

                        priority.name(),

                        availableAt.minusSeconds(60),

                        availableAt,

                        fixture.executionId()
                )
        );
    }

}
