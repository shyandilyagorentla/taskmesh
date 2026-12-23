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

import java.time.OffsetDateTime;
import java.time.ZoneOffset;

import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

import static com.taskmesh.backend.execution
        .DistributedWorkerCapacityReleaseService.ReleaseMode.*;

@SpringBootTest
@ActiveProfiles("test")
@Transactional
class DistributedWorkerCapacityReleaseServiceTest {

    @Autowired
    private DistributedWorkerCapacityReleaseService release;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private AppUserRepository users;

    @Autowired
    private JobRepository jobs;

    private record WorkerFixture(
            long id,
            UUID instanceId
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

    @Test
    void shouldReleaseCapacityForCompletedAttempt() {

        var worker = createWorker(1);

        var ownership = createOwnership(
                worker,
                "SUCCEEDED",
                false
        );

        assertTrue(
                release.tryRelease(
                        ownership,
                        RELEASED
                )
        );

        assertEquals(0, activeJobs(worker));

        assertEquals(1L, workerVersion(worker));

        assertEquals(
                "RELEASED",
                leaseStatus(ownership)
        );

        assertEquals(
                "ATTEMPT_COMPLETED",
                releaseReason(ownership)
        );

        assertEquals(1L, leaseVersion(ownership));
    }

    @Test
    void shouldNotReleaseAnotherSlotForDuplicateRequest() {

        var worker = createWorker(2);

        var first = createOwnership(
                worker,
                "SUCCEEDED",
                false
        );

        var second = createOwnership(
                worker,
                "RUNNING",
                false
        );

        assertTrue(
                release.tryRelease(
                        first,
                        RELEASED
                )
        );

        assertFalse(
                release.tryRelease(
                        first,
                        RELEASED
                )
        );

        assertEquals(1, activeJobs(worker));

        assertEquals(1L, workerVersion(worker));

        assertEquals(
                "ACTIVE",
                leaseStatus(second)
        );

        assertEquals(1L, leaseVersion(first));

        assertEquals(0L, leaseVersion(second));
    }

    @Test
    void shouldRejectRunningAttempt() {

        var worker = createWorker(1);

        var ownership = createOwnership(
                worker,
                "RUNNING",
                false
        );

        assertFalse(
                release.tryRelease(
                        ownership,
                        RELEASED
                )
        );

        assertUnchanged(worker, ownership);
    }

    @Test
    void shouldRejectStaleFencingToken() {

        var worker = createWorker(1);

        var ownership = createOwnership(
                worker,
                "SUCCEEDED",
                false
        );

        var stale =
                new DistributedWorkerCapacityReleaseService
                        .Ownership(
                        ownership.workerRegistryId(),
                        ownership.workerInstanceId(),
                        ownership.executionRowId(),
                        ownership.attemptId(),
                        ownership.fencingToken() + 1
                );

        assertFalse(
                release.tryRelease(
                        stale,
                        RELEASED
                )
        );

        assertUnchanged(worker, ownership);
    }

    @Test
    void shouldRejectStaleWorkerInstance() {

        var worker = createWorker(1);

        var ownership = createOwnership(
                worker,
                "SUCCEEDED",
                false
        );

        var stale =
                new DistributedWorkerCapacityReleaseService
                        .Ownership(
                        ownership.workerRegistryId(),
                        UUID.randomUUID(),
                        ownership.executionRowId(),
                        ownership.attemptId(),
                        ownership.fencingToken()
                );

        assertFalse(
                release.tryRelease(
                        stale,
                        RELEASED
                )
        );

        assertUnchanged(worker, ownership);
    }

    @Test
    void shouldRejectAttemptFromDifferentExecution() {

        var worker = createWorker(2);

        var first = createOwnership(
                worker,
                "SUCCEEDED",
                false
        );

        var second = createOwnership(
                worker,
                "SUCCEEDED",
                false
        );

        var mismatched =
                new DistributedWorkerCapacityReleaseService
                        .Ownership(
                        first.workerRegistryId(),
                        first.workerInstanceId(),
                        first.executionRowId(),
                        second.attemptId(),
                        first.fencingToken()
                );

        assertFalse(
                release.tryRelease(
                        mismatched,
                        RELEASED
                )
        );

        assertEquals(2, activeJobs(worker));

        assertEquals(0L, workerVersion(worker));

        assertEquals("ACTIVE", leaseStatus(first));

        assertEquals("ACTIVE", leaseStatus(second));
    }

    @Test
    void shouldReleaseExpiredAbandonedOwnership() {

        var worker = createWorker(1);

        var ownership = createOwnership(
                worker,
                "ABANDONED",
                true
        );

        assertTrue(
                release.tryRelease(
                        ownership,
                        EXPIRED
                )
        );

        assertEquals(0, activeJobs(worker));

        assertEquals(1L, workerVersion(worker));

        assertEquals(
                "EXPIRED",
                leaseStatus(ownership)
        );

        assertEquals(
                "LEASE_EXPIRED",
                releaseReason(ownership)
        );

        assertFalse(
                release.tryRelease(
                        ownership,
                        EXPIRED
                )
        );

        assertEquals(1L, workerVersion(worker));
    }

    @Test
    void shouldRejectPrematureLeaseExpiration() {

        var worker = createWorker(1);

        var ownership = createOwnership(
                worker,
                "ABANDONED",
                false
        );

        assertFalse(
                release.tryRelease(
                        ownership,
                        EXPIRED
                )
        );

        assertUnchanged(worker, ownership);
    }

    @Test
    void shouldRejectNormalReleaseOfAbandonedAttempt() {

        var worker = createWorker(1);

        var ownership = createOwnership(
                worker,
                "ABANDONED",
                true
        );

        assertFalse(
                release.tryRelease(
                        ownership,
                        RELEASED
                )
        );

        assertUnchanged(worker, ownership);
    }

    @Test
    void shouldAllowFinalizationOfAlreadyCompletedAttempt() {

        var worker = createWorker(1);

        var ownership = createOwnership(
                worker,
                "SUCCEEDED",
                true
        );

        // The lifecycle coordinator must already have
        // established the legitimate terminal outcome.
        // Delayed finalization must not leak capacity.
        assertTrue(
                release.tryRelease(
                        ownership,
                        RELEASED
                )
        );

        assertEquals(0, activeJobs(worker));

        assertEquals(
                "RELEASED",
                leaseStatus(ownership)
        );
    }

    @Test
    void shouldRejectInconsistentZeroCapacityCounter() {

        var worker = createWorker(0);

        var ownership = createOwnership(
                worker,
                "SUCCEEDED",
                false
        );

        assertThrows(
                IllegalStateException.class,

                () -> release.tryRelease(
                        ownership,
                        RELEASED
                )
        );

        assertEquals(0, activeJobs(worker));

        assertEquals(0L, workerVersion(worker));

        assertEquals(
                "ACTIVE",
                leaseStatus(ownership)
        );

        assertEquals(0L, leaseVersion(ownership));
    }

    @Test
    @Transactional(
            propagation = Propagation.NOT_SUPPORTED
    )
    void shouldRequireExistingTransaction() {

        var ownership =
                new DistributedWorkerCapacityReleaseService
                        .Ownership(
                        1,
                        UUID.randomUUID(),
                        1,
                        1,
                        1
                );

        assertThrows(
                IllegalTransactionStateException.class,

                () -> release.tryRelease(
                        ownership,
                        RELEASED
                )
        );
    }

    private WorkerFixture createWorker(
            int activeJobs
    ) {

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
                    'Capacity release worker',
                    'ONLINE',
                    'test-1.0',
                    3,
                    ?,
                    CAST(? AS jsonb)
                )
                RETURNING id
                """,

                Long.class,

                "capacity-release-" + UUID.randomUUID(),
                instanceId,
                activeJobs,
                "[\"SIMULATION\"]"
        );

        assertNotNull(workerId);

        return new WorkerFixture(
                workerId,
                instanceId
        );
    }

    private long createJob() {

        AppUser actor = new AppUser();

        actor.setEmail(
                UUID.randomUUID()
                + "@taskmesh.test"
        );

        actor.setFullName(
                "Capacity Release Test User"
        );

        actor.setPasswordHash(
                "test-only-password-hash"
        );

        actor.setRole(UserRole.OPERATOR);

        actor.setEnabled(true);

        actor = users.saveAndFlush(actor);

        Job job = new Job();

        job.setCreatedBy(actor.getId());

        job.setName("Capacity release test job");

        job.setDescription(
                "Execution ownership fixture"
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

        return jobs.saveAndFlush(job).getId();
    }

    private DistributedWorkerCapacityReleaseService
            .Ownership createOwnership(
                    WorkerFixture worker,
                    String attemptStatus,
                    boolean expired
            ) {

        long jobId = createJob();

        OffsetDateTime started =
                OffsetDateTime.now(ZoneOffset.UTC)
                        .minusMinutes(2);

        OffsetDateTime completed =
                attemptStatus.equals("RUNNING")
                        ? null
                        : started.plusSeconds(10);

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

                jobId,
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
                    CAST(? AS timestamptz)
                )
                RETURNING id
                """,

                Long.class,

                executionId,
                worker.id(),
                worker.instanceId(),
                attemptStatus,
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
                worker.id(),
                worker.instanceId(),
                started,
                started,
                expires
        );

        assertEquals(1, inserted);

        return new DistributedWorkerCapacityReleaseService
                .Ownership(
                worker.id(),
                worker.instanceId(),
                executionId,
                attemptId,
                1L
        );
    }

    private int activeJobs(
            WorkerFixture worker
    ) {

        return jdbc.queryForObject(
                """
                SELECT active_jobs
                FROM workers
                WHERE id = ?
                """,

                Integer.class,
                worker.id()
        );
    }

    private long workerVersion(
            WorkerFixture worker
    ) {

        return jdbc.queryForObject(
                """
                SELECT version
                FROM workers
                WHERE id = ?
                """,

                Long.class,
                worker.id()
        );
    }

    private String leaseStatus(
            DistributedWorkerCapacityReleaseService
                    .Ownership ownership
    ) {

        return jdbc.queryForObject(
                """
                SELECT status
                FROM execution_leases
                WHERE attempt_id = ?
                """,

                String.class,
                ownership.attemptId()
        );
    }

    private String releaseReason(
            DistributedWorkerCapacityReleaseService
                    .Ownership ownership
    ) {

        return jdbc.queryForObject(
                """
                SELECT release_reason
                FROM execution_leases
                WHERE attempt_id = ?
                """,

                String.class,
                ownership.attemptId()
        );
    }

    private long leaseVersion(
            DistributedWorkerCapacityReleaseService
                    .Ownership ownership
    ) {

        return jdbc.queryForObject(
                """
                SELECT version
                FROM execution_leases
                WHERE attempt_id = ?
                """,

                Long.class,
                ownership.attemptId()
        );
    }

    private void assertUnchanged(
            WorkerFixture worker,

            DistributedWorkerCapacityReleaseService
                    .Ownership ownership
    ) {

        assertEquals(1, activeJobs(worker));

        assertEquals(0L, workerVersion(worker));

        assertEquals(
                "ACTIVE",
                leaseStatus(ownership)
        );

        assertEquals(0L, leaseVersion(ownership));
    }
}
