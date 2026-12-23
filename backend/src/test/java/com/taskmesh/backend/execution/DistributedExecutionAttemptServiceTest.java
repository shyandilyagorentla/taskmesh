package com.taskmesh.backend.execution;

import com.taskmesh.backend.entity.AppUser;
import com.taskmesh.backend.entity.Job;

import com.taskmesh.backend.repository.AppUserRepository;
import com.taskmesh.backend.repository.JobRepository;

import com.taskmesh.common.domain.*;

import com.taskmesh.backend.execution
        .DistributedClaimEligibilityService.ClaimRequest;

import com.taskmesh.backend.execution
        .DistributedClaimEligibilityService.EligibleExecution;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import org.springframework.jdbc.core.JdbcTemplate;

import org.springframework.test.context.ActiveProfiles;

import org.springframework.transaction.IllegalTransactionStateException;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.OffsetDateTime;

import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
@Transactional
class DistributedExecutionAttemptServiceTest {

    @Autowired
    private DistributedExecutionAttemptService attempts;

    @Autowired
    private DistributedClaimEligibilityService eligibility;

    @Autowired
    private DistributedWorkerCapacityRepository capacity;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private AppUserRepository users;

    @Autowired
    private JobRepository jobs;

    @BeforeEach
    void verifyDatabase() {

        assertEquals(
                "taskmesh_test",

                jdbc.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );
    }

    @Test
    void shouldPersistInitialExecutionAttempt() {

        EligibleExecution claim = createFixture(
                0,
                true
        );

        var attempt = attempts.create(claim);

        assertTrue(attempt.attemptRowId() > 0);

        assertNotNull(attempt.attemptId());

        assertNotEquals(
                new UUID(0L, 0L),
                attempt.attemptId()
        );

        assertEquals(1, attempt.attemptNumber());

        assertEquals(1L, attempt.fencingToken());

        assertNotNull(attempt.startedAt());

        var stored = jdbc.queryForMap(
                """
                SELECT *
                FROM execution_attempts
                WHERE id = ?
                """,

                attempt.attemptRowId()
        );

        assertEquals(
                claim.executionRowId(),

                ((Number) stored.get(
                        "execution_id"
                )).longValue()
        );

        assertEquals(
                claim.workerRegistryId(),

                ((Number) stored.get(
                        "worker_id"
                )).longValue()
        );

        assertEquals(
                claim.workerInstanceId(),

                stored.get("worker_instance_id")
        );

        assertEquals(
                attempt.attemptId(),

                stored.get("attempt_id")
        );

        assertEquals(
                "RUNNING",
                stored.get("status")
        );

        assertNull(
                stored.get("completed_at")
        );

        var storedStart = jdbc.queryForObject(
                """
                SELECT started_at
                FROM execution_attempts
                WHERE id = ?
                """,

                OffsetDateTime.class,

                attempt.attemptRowId()
        );

        assertNotNull(storedStart);

        assertEquals(
                attempt.startedAt(),
                storedStart.toInstant()
        );

        assertEquals(
                1L,
                countAttempts(claim)
        );

        assertExecutionNotTransitioned(claim);
    }

    @Test
    void shouldPersistNextAttemptWithHigherFencingToken() {

        EligibleExecution claim = createFixture(
                1,
                true
        );

        insertHistoricalAttempt(
                claim,
                1,
                7L,
                "FAILED"
        );

        var attempt = attempts.create(claim);

        assertEquals(
                2,
                attempt.attemptNumber()
        );

        assertEquals(
                8L,
                attempt.fencingToken()
        );

        assertEquals(
                2L,
                countAttempts(claim)
        );

        assertEquals(
                1L,
                countRunningAttempts(claim)
        );

        assertExecutionNotTransitioned(claim);
    }

    @Test
    void shouldRejectDuplicateAttemptCreation() {

        EligibleExecution claim = createFixture(
                0,
                true
        );

        attempts.create(claim);

        assertRejected(claim);

        assertEquals(
                1L,
                countAttempts(claim)
        );

        assertEquals(
                1L,
                countRunningAttempts(claim)
        );
    }

    @Test
    void shouldRejectExistingRunningAttempt() {

        EligibleExecution claim = createFixture(
                1,
                true
        );

        insertHistoricalAttempt(
                claim,
                1,
                4L,
                "RUNNING"
        );

        assertRejected(claim);

        assertEquals(
                1L,
                countAttempts(claim)
        );

        assertEquals(
                1L,
                countRunningAttempts(claim)
        );
    }

    @Test
    void shouldRejectAttemptHistoryAheadOfExecutionCounter() {

        EligibleExecution claim = createFixture(
                0,
                true
        );

        insertHistoricalAttempt(
                claim,
                1,
                9L,
                "FAILED"
        );

        assertRejected(claim);

        assertEquals(
                1L,
                countAttempts(claim)
        );

        assertEquals(
                0L,
                countRunningAttempts(claim)
        );
    }

    @Test
    void shouldRejectAdvancedExecutionVersion() {

        EligibleExecution claim = createFixture(
                0,
                true
        );

        jdbc.update(
                """
                UPDATE job_executions
                SET version = version + 1
                WHERE id = ?
                """,

                claim.executionRowId()
        );

        assertRejected(claim);

        assertEquals(
                0L,
                countAttempts(claim)
        );
    }

    @Test
    void shouldRejectWorkerWithoutReservedCapacity() {

        EligibleExecution claim = createFixture(
                0,
                false
        );

        assertRejected(claim);

        assertEquals(
                0L,
                countAttempts(claim)
        );

        assertEquals(
                0,

                jdbc.queryForObject(
                        """
                        SELECT active_jobs
                        FROM workers
                        WHERE id = ?
                        """,

                        Integer.class,

                        claim.workerRegistryId()
                )
        );
    }

    @Test
    void shouldRejectChangedWorkerInstance() {

        EligibleExecution claim = createFixture(
                0,
                true
        );

        jdbc.update(
                """
                UPDATE workers
                SET instance_id = ?
                WHERE id = ?
                """,

                UUID.randomUUID(),

                claim.workerRegistryId()
        );

        assertRejected(claim);

        assertEquals(
                0L,
                countAttempts(claim)
        );
    }

    @Test
    void shouldRejectInactiveParentJob() {

        EligibleExecution claim = createFixture(
                0,
                true
        );

        jdbc.update(
                """
                UPDATE jobs
                SET status = 'PAUSED'
                WHERE id = ?
                """,

                claim.jobId()
        );

        assertRejected(claim);

        assertEquals(
                0L,
                countAttempts(claim)
        );
    }

    @Test
    @Transactional(
            propagation = Propagation.NOT_SUPPORTED
    )
    void shouldRequireExistingTransaction() {

        var claim = new EligibleExecution(
                UUID.randomUUID(),
                1L,
                "valid-worker",
                UUID.randomUUID(),
                1L,
                1L,
                UUID.randomUUID(),
                JobType.SIMULATION,
                0L,
                1,
                300
        );

        assertThrows(
                IllegalTransactionStateException.class,

                () -> attempts.create(claim)
        );
    }

    private EligibleExecution createFixture(
            int previousAttempts,
            boolean reserveCapacity
    ) {

        AppUser actor = new AppUser();

        actor.setEmail(
                UUID.randomUUID()
                + "@taskmesh.test"
        );

        actor.setFullName(
                "Distributed Attempt Test User"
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
                "Distributed attempt test job"
        );

        job.setDescription(
                "Distributed attempt persistence fixture"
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

        String workerId =
                "attempt-test-"
                + UUID.randomUUID();

        UUID instanceId = UUID.randomUUID();

        Long workerRegistryId = jdbc.queryForObject(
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
                    'Distributed attempt worker',
                    'ONLINE',
                    'test-1.0',
                    2,
                    0,
                    CAST(? AS jsonb)
                )
                RETURNING id
                """,

                Long.class,

                workerId,

                instanceId,

                "[\"SIMULATION\"]"
        );

        assertNotNull(workerRegistryId);

        UUID executionId = jdbc.queryForObject(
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
                    queued_at
                )
                VALUES (
                    ?,
                    'DEPENDENCY',
                    'QUEUED',
                    'SIMULATION',
                    'NORMAL',
                    300,
                    3,
                    10,
                    ?,
                    clock_timestamp() - interval '120 seconds',
                    clock_timestamp() - interval '60 seconds',
                    clock_timestamp() - interval '30 seconds'
                )
                RETURNING execution_id
                """,

                UUID.class,

                job.getId(),

                previousAttempts
        );

        assertNotNull(executionId);

        UUID eventId = UUID.randomUUID();

        int inserted = jdbc.update(
                """
                INSERT INTO worker_assignment_inbox (
                    event_id,
                    event_version,
                    execution_id,
                    job_id,
                    worker_id,
                    worker_instance_id,
                    job_type,
                    expected_execution_version,
                    correlation_id,
                    occurred_at,
                    kafka_partition,
                    kafka_offset,
                    status
                )
                VALUES (
                    ?, 1, ?, ?, ?, ?,
                    'SIMULATION',
                    0, ?,
                    clock_timestamp(),
                    0, 0,
                    'PENDING'
                )
                """,

                eventId,

                executionId,

                job.getId(),

                workerId,

                instanceId,

                eventId
        );

        assertEquals(1, inserted);

        var request = new ClaimRequest(
                eventId,
                workerId,
                instanceId
        );

        EligibleExecution claim = eligibility.validate(
                request
        ).orElseThrow();

        assertEquals(
                workerRegistryId.longValue(),
                claim.workerRegistryId()
        );

        if (reserveCapacity) {

            assertTrue(
                    capacity.tryReserve(
                            workerId,
                            instanceId,
                            JobType.SIMULATION
                    )
            );
        }

        return claim;
    }

    private void insertHistoricalAttempt(
            EligibleExecution claim,
            int attemptNumber,
            long token,
            String attemptStatus
    ) {

        int inserted = jdbc.update(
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
                    ?, ?, ?, ?, ?, ?,
                    clock_timestamp() - interval '90 seconds',
                    CASE
                        WHEN ? = 'RUNNING'
                            THEN NULL
                        ELSE clock_timestamp()
                            - interval '80 seconds'
                    END
                )
                """,

                claim.executionRowId(),

                claim.workerRegistryId(),

                claim.workerInstanceId(),

                attemptNumber,

                token,

                attemptStatus,

                attemptStatus
        );

        assertEquals(1, inserted);
    }

    private long countAttempts(
            EligibleExecution claim
    ) {

        return jdbc.queryForObject(
                """
                SELECT count(*)
                FROM execution_attempts
                WHERE execution_id = ?
                """,

                Long.class,

                claim.executionRowId()
        );
    }

    private long countRunningAttempts(
            EligibleExecution claim
    ) {

        return jdbc.queryForObject(
                """
                SELECT count(*)
                FROM execution_attempts
                WHERE execution_id = ?
                  AND status = 'RUNNING'
                """,

                Long.class,

                claim.executionRowId()
        );
    }

    private void assertRejected(
            EligibleExecution claim
    ) {

        var failure = assertThrows(
                IllegalStateException.class,

                () -> attempts.create(claim)
        );

        assertEquals(
                "Execution attempt persistence rejected",

                failure.getMessage()
        );
    }

    private void assertExecutionNotTransitioned(
            EligibleExecution claim
    ) {

        var stored = jdbc.queryForMap(
                """
                SELECT status,
                       version,
                       attempt_count,
                       started_at
                FROM job_executions
                WHERE id = ?
                """,

                claim.executionRowId()
        );

        assertEquals(
                "QUEUED",
                stored.get("status")
        );

        assertEquals(
                claim.executionVersion(),

                ((Number) stored.get(
                        "version"
                )).longValue()
        );

        assertEquals(
                claim.nextAttemptNumber() - 1,

                ((Number) stored.get(
                        "attempt_count"
                )).intValue()
        );

        assertNull(stored.get("started_at"));

        assertEquals(
                0L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)
                        FROM execution_leases
                        WHERE execution_id = ?
                        """,

                        Long.class,

                        claim.executionRowId()
                )
        );
    }
}
