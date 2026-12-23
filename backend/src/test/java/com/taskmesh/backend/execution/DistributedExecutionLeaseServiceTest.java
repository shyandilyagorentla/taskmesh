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

import com.taskmesh.backend.execution
        .DistributedExecutionAttemptService.PersistedAttempt;

import com.taskmesh.backend.execution
        .DistributedExecutionLeaseService.PersistedLease;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;

import org.springframework.transaction.IllegalTransactionStateException;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.OffsetDateTime;

import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
@Transactional
class DistributedExecutionLeaseServiceTest {

    @Autowired
    private DistributedExecutionLeaseService leases;

    @Autowired
    private DistributedClaimEligibilityService eligibility;

    @Autowired
    private DistributedExecutionAttemptService attempts;

    @Autowired
    private DistributedWorkerCapacityRepository capacity;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private AppUserRepository users;

    @Autowired
    private JobRepository jobs;

    private record WorkerFixture(
            long id,
            String workerId,
            UUID instanceId
    ) {}

    private record Fixture(
            EligibleExecution execution,
            PersistedAttempt attempt
    ) {}

    private record PreviousLease(
            long id,
            UUID leaseId,
            long attemptId,
            long workerId,
            long fencingToken,
            String status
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
    void shouldEstablishInitialExecutionLease() {

        Fixture fixture = createFixture(null);

        PersistedLease lease = establish(fixture);

        assertTrue(lease.leaseRowId() > 0);

        assertNotNull(lease.leaseId());

        assertNotEquals(
                new UUID(0L, 0L),
                lease.leaseId()
        );

        assertEquals(0L, lease.version());

        assertActiveLease(fixture, lease);
    }

    @Test
    void shouldRejectDuplicateLeaseEstablishment() {

        Fixture fixture = createFixture(null);

        PersistedLease initial = establish(fixture);

        assertEstablishmentRejected(fixture);

        assertActiveLease(fixture, initial);

        assertEquals(1L, countLeases(fixture));

        assertEquals(
                0L,
                readLeaseVersion(fixture)
        );
    }

    @Test
    void shouldReplaceReleasedLeaseForNewOwnership() {

        Fixture fixture = createFixture("RELEASED");

        PreviousLease previous = readPreviousLease(fixture);

        PersistedLease replacement = establish(fixture);

        assertReplacement(
                fixture,
                previous,
                replacement
        );
    }

    @Test
    void shouldReplaceExpiredLeaseForNewOwnership() {

        Fixture fixture = createFixture("EXPIRED");

        PreviousLease previous = readPreviousLease(fixture);

        PersistedLease replacement = establish(fixture);

        assertReplacement(
                fixture,
                previous,
                replacement
        );
    }

    @Test
    void shouldRejectExpiredButStillActivePreviousLease() {

        Fixture fixture = createFixture("ACTIVE");

        PreviousLease previous = readPreviousLease(fixture);

        assertTrue(
                Boolean.TRUE.equals(
                        jdbc.queryForObject(
                                """
                                SELECT expires_at
                                    <= clock_timestamp()
                                FROM execution_leases
                                WHERE id = ?
                                """,
                                Boolean.class,
                                previous.id()
                        )
                )
        );

        assertEstablishmentRejected(fixture);

        assertEquals(
                previous,
                readPreviousLease(fixture)
        );

        assertEquals(
                3L,
                readLeaseVersion(fixture)
        );
    }

    @Test
    void shouldRejectRevokedLeaseUntilRecoveryIsSupported() {

        Fixture fixture = createFixture("REVOKED");

        PreviousLease previous = readPreviousLease(fixture);

        assertEstablishmentRejected(fixture);

        assertEquals(
                previous,
                readPreviousLease(fixture)
        );
    }

    @Test
    void shouldRejectIncorrectAttemptFencingToken() {

        Fixture fixture = createFixture(null);

        PersistedAttempt original = fixture.attempt();

        var invalid = new PersistedAttempt(
                original.attemptRowId(),
                original.attemptId(),
                original.attemptNumber(),
                original.fencingToken() + 1,
                original.startedAt()
        );

        assertOwnershipRejected(
                fixture.execution(),
                invalid
        );

        assertEquals(0L, countLeases(fixture));
    }

    @Test
    void shouldRejectTerminalAttempt() {

        Fixture fixture = createFixture(null);

        jdbc.update(
                """
                UPDATE execution_attempts
                SET status = 'FAILED',
                    completed_at = GREATEST(
                        started_at,
                        clock_timestamp()
                    )
                WHERE id = ?
                """,
                fixture.attempt().attemptRowId()
        );

        assertOwnershipRejected(
                fixture.execution(),
                fixture.attempt()
        );

        assertEquals(0L, countLeases(fixture));
    }

    @Test
    void shouldRejectAdvancedExecutionVersion() {

        Fixture fixture = createFixture(null);

        jdbc.update(
                """
                UPDATE job_executions
                SET version = version + 1
                WHERE id = ?
                """,
                fixture.execution().executionRowId()
        );

        assertOwnershipRejected(
                fixture.execution(),
                fixture.attempt()
        );

        assertEquals(0L, countLeases(fixture));
    }

    @Test
    @Transactional(
            propagation = Propagation.NOT_SUPPORTED
    )
    void shouldRequireExistingTransaction() {

        var execution = new EligibleExecution(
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

        var attempt = new PersistedAttempt(
                1L,
                UUID.randomUUID(),
                1,
                1L,
                Instant.now()
        );

        assertThrows(
                IllegalTransactionStateException.class,
                () -> leases.establish(execution, attempt)
        );
    }

    private Fixture createFixture(
            String previousLeaseStatus
    ) {

        AppUser actor = new AppUser();

        actor.setEmail(
                UUID.randomUUID() + "@taskmesh.test"
        );

        actor.setFullName(
                "Distributed Lease Test User"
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
                "Distributed lease test job"
        );

        job.setDescription(
                "Distributed execution lease fixture"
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

        WorkerFixture worker = createWorker(0);

        boolean retry = previousLeaseStatus != null;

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
                retry ? 1 : 0
        );

        assertNotNull(executionId);

        Long executionRowId = jdbc.queryForObject(
                """
                SELECT id
                FROM job_executions
                WHERE execution_id = ?
                """,

                Long.class,
                executionId
        );

        assertNotNull(executionRowId);

        if (retry) {

            createPreviousLease(
                    executionRowId,
                    previousLeaseStatus
            );
        }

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
                worker.workerId(),
                worker.instanceId(),
                eventId
        );

        assertEquals(1, inserted);

        var request = new ClaimRequest(
                eventId,
                worker.workerId(),
                worker.instanceId()
        );

        EligibleExecution eligible =
                eligibility.validate(request)
                        .orElseThrow();

        assertTrue(
                capacity.tryReserve(
                        worker.workerId(),
                        worker.instanceId(),
                        JobType.SIMULATION
                )
        );

        PersistedAttempt attempt =
                attempts.create(eligible);

        return new Fixture(
                eligible,
                attempt
        );
    }

    private WorkerFixture createWorker(
            int activeJobs
    ) {

        String workerId =
                "lease-test-" + UUID.randomUUID();

        UUID instanceId = UUID.randomUUID();

        Long id = jdbc.queryForObject(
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
                    'Distributed lease worker',
                    'ONLINE',
                    'test-1.0',
                    2,
                    ?,
                    CAST(? AS jsonb)
                )
                RETURNING id
                """,

                Long.class,
                workerId,
                instanceId,
                activeJobs,
                "[\"SIMULATION\"]"
        );

        assertNotNull(id);

        return new WorkerFixture(
                id,
                workerId,
                instanceId
        );
    }

    private void createPreviousLease(
            long executionRowId,
            String status
    ) {

        boolean active = status.equals("ACTIVE");

        WorkerFixture previousWorker =
                createWorker(active ? 1 : 0);

        String attemptStatus =
                status.equals("EXPIRED")
                        ? "ABANDONED"
                        : "FAILED";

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
                    7,
                    ?,
                    clock_timestamp() - interval '100 seconds',
                    clock_timestamp() - interval '80 seconds'
                )
                RETURNING id
                """,

                Long.class,

                executionRowId,
                previousWorker.id(),
                previousWorker.instanceId(),
                attemptStatus
        );

        assertNotNull(attemptId);

        String reason = switch (status) {

            case "RELEASED" -> "ATTEMPT_COMPLETED";

            case "EXPIRED" -> "LEASE_EXPIRED";

            case "REVOKED" -> "TEST_REVOKED";

            default -> null;
        };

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
                    expires_at,
                    released_at,
                    release_reason,
                    renewal_count,
                    version
                )
                VALUES (
                    ?, ?, ?, ?,
                    7,
                    ?,
                    clock_timestamp() - interval '100 seconds',
                    clock_timestamp() - interval '90 seconds',
                    clock_timestamp() - interval '60 seconds',
                    CASE
                        WHEN ? = 'ACTIVE'
                            THEN NULL
                        ELSE clock_timestamp()
                            - interval '50 seconds'
                    END,
                    ?,
                    2,
                    3
                )
                """,

                executionRowId,
                attemptId,
                previousWorker.id(),
                previousWorker.instanceId(),
                status,
                status,
                reason
        );

        assertEquals(1, inserted);
    }

    private PersistedLease establish(
            Fixture fixture
    ) {

        return leases.establish(
                fixture.execution(),
                fixture.attempt()
        );
    }

    private void assertActiveLease(
            Fixture fixture,
            PersistedLease lease
    ) {

        EligibleExecution execution = fixture.execution();

        PersistedAttempt attempt = fixture.attempt();

        assertEquals(
                attempt.attemptRowId(),
                lease.attemptRowId()
        );

        assertEquals(
                attempt.fencingToken(),
                lease.fencingToken()
        );

        assertEquals(
                attempt.startedAt(),
                lease.acquiredAt()
        );

        assertEquals(
                attempt.startedAt().plusSeconds(
                        execution.timeoutSeconds() + 30L
                ),
                lease.expiresAt()
        );

        var row = jdbc.queryForMap(
                """
                SELECT *
                FROM execution_leases
                WHERE id = ?
                """,
                lease.leaseRowId()
        );

        assertEquals("ACTIVE", row.get("status"));

        assertEquals(
                lease.leaseId(),
                row.get("lease_id")
        );

        assertEquals(
                execution.workerRegistryId(),
                ((Number) row.get("worker_id")).longValue()
        );

        assertEquals(
                execution.workerInstanceId(),
                row.get("worker_instance_id")
        );

        assertEquals(
                attempt.attemptRowId(),
                ((Number) row.get("attempt_id")).longValue()
        );

        assertEquals(
                attempt.fencingToken(),
                ((Number) row.get("fencing_token")).longValue()
        );

        assertEquals(
                0L,
                ((Number) row.get("renewal_count")).longValue()
        );

        assertNull(row.get("released_at"));

        assertNull(row.get("release_reason"));

        var renewedAt = jdbc.queryForObject(
                """
                SELECT renewed_at
                FROM execution_leases
                WHERE id = ?
                """,
                OffsetDateTime.class,
                lease.leaseRowId()
        );

        assertNotNull(renewedAt);

        assertEquals(
                lease.acquiredAt(),
                renewedAt.toInstant()
        );

        assertEquals(1L, countLeases(fixture));

        // Establishment must not increment capacity
        // a second time or transition the execution.
        assertEquals(
                1,
                jdbc.queryForObject(
                        """
                        SELECT active_jobs
                        FROM workers
                        WHERE id = ?
                        """,
                        Integer.class,
                        execution.workerRegistryId()
                )
        );

        assertEquals(
                "QUEUED",
                jdbc.queryForObject(
                        """
                        SELECT status
                        FROM job_executions
                        WHERE id = ?
                        """,
                        String.class,
                        execution.executionRowId()
                )
        );

        assertEquals(
                execution.executionVersion(),
                jdbc.queryForObject(
                        """
                        SELECT version
                        FROM job_executions
                        WHERE id = ?
                        """,
                        Long.class,
                        execution.executionRowId()
                )
        );
    }

    private void assertReplacement(
            Fixture fixture,
            PreviousLease previous,
            PersistedLease replacement
    ) {

        assertEquals(
                previous.id(),
                replacement.leaseRowId()
        );

        assertNotEquals(
                previous.leaseId(),
                replacement.leaseId()
        );

        assertNotEquals(
                previous.attemptId(),
                replacement.attemptRowId()
        );

        assertNotEquals(
                previous.workerId(),
                fixture.execution().workerRegistryId()
        );

        assertEquals(
                previous.fencingToken() + 1,
                replacement.fencingToken()
        );

        assertEquals(4L, replacement.version());

        assertActiveLease(fixture, replacement);

        assertEquals(
                2L,
                jdbc.queryForObject(
                        """
                        SELECT count(*)
                        FROM execution_attempts
                        WHERE execution_id = ?
                        """,
                        Long.class,
                        fixture.execution().executionRowId()
                )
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
                        previous.workerId()
                )
        );
    }

    private PreviousLease readPreviousLease(
            Fixture fixture
    ) {

        return jdbc.queryForObject(
                """
                SELECT id,
                       lease_id,
                       attempt_id,
                       worker_id,
                       fencing_token,
                       status
                FROM execution_leases
                WHERE execution_id = ?
                """,

                (rs, rowNumber) -> new PreviousLease(
                        rs.getLong("id"),
                        rs.getObject(
                                "lease_id",
                                UUID.class
                        ),
                        rs.getLong("attempt_id"),
                        rs.getLong("worker_id"),
                        rs.getLong("fencing_token"),
                        rs.getString("status")
                ),

                fixture.execution().executionRowId()
        );
    }

    private long readLeaseVersion(
            Fixture fixture
    ) {

        return jdbc.queryForObject(
                """
                SELECT version
                FROM execution_leases
                WHERE execution_id = ?
                """,
                Long.class,
                fixture.execution().executionRowId()
        );
    }

    private long countLeases(
            Fixture fixture
    ) {

        return jdbc.queryForObject(
                """
                SELECT count(*)
                FROM execution_leases
                WHERE execution_id = ?
                """,
                Long.class,
                fixture.execution().executionRowId()
        );
    }

    private void assertEstablishmentRejected(
            Fixture fixture
    ) {

        var failure = assertThrows(
                IllegalStateException.class,
                () -> establish(fixture)
        );

        assertEquals(
                "Execution lease establishment rejected",
                failure.getMessage()
        );
    }

    private void assertOwnershipRejected(
            EligibleExecution execution,
            PersistedAttempt attempt
    ) {

        var failure = assertThrows(
                IllegalStateException.class,
                () -> leases.establish(
                        execution,
                        attempt
                )
        );

        assertEquals(
                "Execution lease ownership validation failed",
                failure.getMessage()
        );
    }
}
