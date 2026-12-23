package com.taskmesh.backend.execution;

import com.taskmesh.backend.entity.AppUser;
import com.taskmesh.backend.entity.Job;

import com.taskmesh.backend.repository.AppUserRepository;
import com.taskmesh.backend.repository.JobRepository;

import com.taskmesh.common.domain.*;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import org.springframework.jdbc.core.JdbcTemplate;

import org.springframework.test.context.ActiveProfiles;

import org.springframework.transaction.IllegalTransactionStateException;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

import com.taskmesh.backend.execution
        .DistributedClaimEligibilityService.ClaimRequest;

@SpringBootTest
@ActiveProfiles("test")
@Transactional
class DistributedClaimEligibilityServiceTest {

    @Autowired
    private DistributedClaimEligibilityService eligibility;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private AppUserRepository users;

    @Autowired
    private JobRepository jobs;

    private record Fixture(
            long workerRegistryId,
            long jobId,
            UUID executionId,
            ClaimRequest request
    ) {}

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
    void shouldValidateEligibleDurableAssignment() {

        Fixture fixture = createFixture(0);

        var claim = eligibility.validate(
                fixture.request()
        ).orElseThrow();

        assertEquals(
                fixture.request().assignmentEventId(),
                claim.assignmentEventId()
        );

        assertEquals(
                fixture.workerRegistryId(),
                claim.workerRegistryId()
        );

        assertEquals(
                fixture.request().workerId(),
                claim.workerId()
        );

        assertEquals(
                fixture.request().workerInstanceId(),
                claim.workerInstanceId()
        );

        assertEquals(
                fixture.jobId(),
                claim.jobId()
        );

        assertEquals(
                fixture.executionId(),
                claim.executionId()
        );

        assertTrue(
                claim.executionRowId() > 0
        );

        assertEquals(
                JobType.SIMULATION,
                claim.jobType()
        );

        assertEquals(0L, claim.executionVersion());

        assertEquals(1, claim.nextAttemptNumber());

        assertEquals(300, claim.timeoutSeconds());

        assertNoOwnershipMutation(fixture);
    }

    @Test
    void shouldReturnCorrectNextRetryAttemptNumber() {

        Fixture fixture = createFixture(2);

        var claim = eligibility.validate(
                fixture.request()
        ).orElseThrow();

        assertEquals(
                3,
                claim.nextAttemptNumber()
        );

        assertNoOwnershipMutation(fixture);
    }

    @Test
    void shouldRejectUnknownWorker() {

        Fixture fixture = createFixture(0);

        var unknown = new ClaimRequest(
                fixture.request().assignmentEventId(),
                "missing-" + UUID.randomUUID(),
                fixture.request().workerInstanceId()
        );

        assertTrue(
                eligibility.validate(unknown).isEmpty()
        );

        assertNoOwnershipMutation(fixture);
    }

    @Test
    void shouldRejectStaleWorkerInstance() {

        Fixture fixture = createFixture(0);

        var stale = new ClaimRequest(
                fixture.request().assignmentEventId(),
                fixture.request().workerId(),
                UUID.randomUUID()
        );

        assertTrue(
                eligibility.validate(stale).isEmpty()
        );

        assertNoOwnershipMutation(fixture);
    }

    @Test
    void shouldRejectOfflineWorker() {

        Fixture fixture = createFixture(0);

        jdbc.update(
                """
                UPDATE workers
                SET status = 'OFFLINE'
                WHERE id = ?
                """,

                fixture.workerRegistryId()
        );

        assertRejected(fixture);
    }

    @Test
    void shouldRejectWorkerAtMaximumCapacity() {

        Fixture fixture = createFixture(0);

        jdbc.update(
                """
                UPDATE workers
                SET active_jobs = max_concurrent_jobs
                WHERE id = ?
                """,

                fixture.workerRegistryId()
        );

        assertTrue(
                eligibility.validate(
                        fixture.request()
                ).isEmpty()
        );

        assertEquals(
                2,

                jdbc.queryForObject(
                        """
                        SELECT active_jobs
                        FROM workers
                        WHERE id = ?
                        """,

                        Integer.class,

                        fixture.workerRegistryId()
                )
        );

        assertNoAttemptOrLease(fixture);
    }

    @Test
    void shouldRejectUnsupportedJobType() {

        Fixture fixture = createFixture(0);

        jdbc.update(
                """
                UPDATE workers
                SET supported_job_types =
                    CAST(? AS jsonb)
                WHERE id = ?
                """,

                "[\"CHECKSUM\"]",

                fixture.workerRegistryId()
        );

        assertRejected(fixture);
    }

    @Test
    void shouldRejectMissingAssignment() {

        Fixture fixture = createFixture(0);

        var missing = new ClaimRequest(
                UUID.randomUUID(),
                fixture.request().workerId(),
                fixture.request().workerInstanceId()
        );

        assertTrue(
                eligibility.validate(missing).isEmpty()
        );

        assertNoOwnershipMutation(fixture);
    }

    @Test
    void shouldRejectObsoleteAssignment() {

        Fixture fixture = createFixture(0);

        jdbc.update(
                """
                UPDATE worker_assignment_inbox
                SET status = 'OBSOLETE',
                    obsolete_reason =
                        'EXECUTION_VERSION_ADVANCED'
                WHERE event_id = ?
                """,

                fixture.request().assignmentEventId()
        );

        assertRejected(fixture);
    }

    @Test
    void shouldRejectAdvancedExecutionVersion() {

        Fixture fixture = createFixture(0);

        jdbc.update(
                """
                UPDATE job_executions
                SET version = version + 1
                WHERE execution_id = ?
                """,

                fixture.executionId()
        );

        assertRejected(fixture);
    }

    @Test
    void shouldRejectInactiveParentJob() {

        Fixture fixture = createFixture(0);

        jdbc.update(
                """
                UPDATE jobs
                SET status = 'PAUSED'
                WHERE id = ?
                """,

                fixture.jobId()
        );

        assertRejected(fixture);
    }

    @Test
    void shouldRejectExecutionThatIsNotQueued() {

        Fixture fixture = createFixture(0);

        jdbc.update(
                """
                UPDATE job_executions
                SET status = 'RUNNING',
                    started_at = clock_timestamp(),
                    attempt_count = 1
                WHERE execution_id = ?
                """,

                fixture.executionId()
        );

        assertRejected(fixture);
    }

    @Test
    void shouldRejectExhaustedAttemptAllowance() {

        Fixture fixture = createFixture(0);

        jdbc.update(
                """
                UPDATE job_executions
                SET attempt_count = max_retries + 1
                WHERE execution_id = ?
                """,

                fixture.executionId()
        );

        assertRejected(fixture);
    }

    @Test
    void shouldRejectInvalidClaimRequestIdentity() {

        assertThrows(
                IllegalArgumentException.class,

                () -> new ClaimRequest(
                        new UUID(0L, 0L),
                        "valid-worker",
                        UUID.randomUUID()
                )
        );

        assertThrows(
                IllegalArgumentException.class,

                () -> new ClaimRequest(
                        UUID.randomUUID(),
                        "",
                        UUID.randomUUID()
                )
        );

        assertThrows(
                IllegalArgumentException.class,

                () -> new ClaimRequest(
                        UUID.randomUUID(),
                        "valid-worker",
                        new UUID(0L, 0L)
                )
        );
    }

    @Test
    @Transactional(
            propagation = Propagation.NOT_SUPPORTED
    )
    void shouldRequireExistingTransaction() {

        var request = new ClaimRequest(
                UUID.randomUUID(),
                "missing-" + UUID.randomUUID(),
                UUID.randomUUID()
        );

        assertThrows(
                IllegalTransactionStateException.class,

                () -> eligibility.validate(request)
        );
    }

    private Fixture createFixture(
            int previousAttempts
    ) {

        AppUser actor = new AppUser();

        actor.setEmail(
                UUID.randomUUID()
                + "@taskmesh.test"
        );

        actor.setFullName(
                "Distributed Claim Eligibility User"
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
                "Distributed claim eligibility job"
        );

        job.setDescription(
                "Distributed execution claim fixture"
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
                "claim-eligibility-"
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
                    'Claim eligibility worker',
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
                    clock_timestamp() - interval '60 seconds',
                    clock_timestamp() - interval '30 seconds',
                    clock_timestamp() - interval '10 seconds'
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

        return new Fixture(
                workerRegistryId,
                job.getId(),
                executionId,

                new ClaimRequest(
                        eventId,
                        workerId,
                        instanceId
                )
        );
    }

    private void assertRejected(
            Fixture fixture
    ) {

        assertTrue(
                eligibility.validate(
                        fixture.request()
                ).isEmpty()
        );

        assertNoOwnershipMutation(fixture);
    }

    private void assertNoOwnershipMutation(
            Fixture fixture
    ) {

        assertEquals(
                0,

                jdbc.queryForObject(
                        """
                        SELECT active_jobs
                        FROM workers
                        WHERE id = ?
                        """,

                        Integer.class,

                        fixture.workerRegistryId()
                )
        );

        assertEquals(
                0L,

                jdbc.queryForObject(
                        """
                        SELECT version
                        FROM workers
                        WHERE id = ?
                        """,

                        Long.class,

                        fixture.workerRegistryId()
                )
        );

        assertNoAttemptOrLease(fixture);
    }

    private void assertNoAttemptOrLease(
            Fixture fixture
    ) {

        assertEquals(
                0L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)
                        FROM execution_attempts a
                        JOIN job_executions e
                            ON e.id = a.execution_id
                        WHERE e.execution_id = ?
                        """,

                        Long.class,

                        fixture.executionId()
                )
        );

        assertEquals(
                0L,

                jdbc.queryForObject(
                        """
                        SELECT count(*)
                        FROM execution_leases l
                        JOIN job_executions e
                            ON e.id = l.execution_id
                        WHERE e.execution_id = ?
                        """,

                        Long.class,

                        fixture.executionId()
                )
        );
    }
}
