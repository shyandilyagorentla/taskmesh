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
import org.springframework.transaction.annotation.Transactional;

import java.time.OffsetDateTime;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
@Transactional
class DistributedExecutionDiscoveryServiceTest {

    @Autowired
    private DistributedExecutionDiscoveryService discovery;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private AppUserRepository users;

    @Autowired
    private JobRepository jobs;

    private Long actorId;

    private Long jobId;

    private OffsetDateTime now;

    @BeforeEach
    void prepare() {

        assertEquals(
                "taskmesh_test",
                jdbc.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );

        now = jdbc.queryForObject(
                "SELECT clock_timestamp()",
                OffsetDateTime.class
        );

        assertNotNull(now);

        AppUser actor = new AppUser();

        actor.setEmail(
                UUID.randomUUID() + "@taskmesh.test"
        );

        actor.setFullName(
                "Distributed Discovery Test User"
        );

        actor.setPasswordHash(
                "test-only-password-hash"
        );

        actor.setRole(UserRole.OPERATOR);

        actor.setEnabled(true);

        actorId = users.saveAndFlush(actor).getId();

        jobId = createJob(JobStatus.ACTIVE);
    }

    @Test
    void shouldDiscoverExecutionsInPriorityOrder() {

        long low = queued(
                JobPriority.LOW,
                -300
        );

        long normal = queued(
                JobPriority.NORMAL,
                -200
        );

        long high = queued(
                JobPriority.HIGH,
                -100
        );

        long critical = queued(
                JobPriority.CRITICAL,
                -10
        );

        assertEquals(
                List.of(
                        critical,
                        high,
                        normal,
                        low
                ),
                ids(discovery.discover(100, null))
        );
    }

    @Test
    void shouldOrderEqualPrioritiesByAvailabilityAndId() {

        long newer = queued(
                JobPriority.HIGH,
                -30
        );

        long olderFirst = queued(
                JobPriority.HIGH,
                -60
        );

        long olderSecond = queued(
                JobPriority.HIGH,
                -60
        );

        assertEquals(
                List.of(
                        olderFirst,
                        olderSecond,
                        newer
                ),
                ids(discovery.discover(100, null))
        );
    }

    @Test
    void shouldPaginateWithoutDuplicatingCandidates() {

        long first = queued(
                JobPriority.CRITICAL,
                -10
        );

        long second = queued(
                JobPriority.HIGH,
                -60
        );

        long third = queued(
                JobPriority.HIGH,
                -60
        );

        long fourth = queued(
                JobPriority.NORMAL,
                -30
        );

        long fifth = queued(
                JobPriority.LOW,
                -30
        );

        var pageOne =
                discovery.discover(2, null);

        assertEquals(
                List.of(first, second),
                ids(pageOne)
        );

        assertTrue(pageOne.hasMore());

        var pageTwo = discovery.discover(
                2,
                pageOne.nextCursor().orElseThrow()
        );

        assertEquals(
                List.of(third, fourth),
                ids(pageTwo)
        );

        assertTrue(pageTwo.hasMore());

        var pageThree = discovery.discover(
                2,
                pageTwo.nextCursor().orElseThrow()
        );

        assertEquals(
                List.of(fifth),
                ids(pageThree)
        );

        assertFalse(pageThree.hasMore());

        assertTrue(
                pageThree.nextCursor().isEmpty()
        );
    }

    @Test
    void shouldRejectExecutionsThatAreNotYetDue() {

        long eligible = queued(
                JobPriority.NORMAL,
                -60
        );

        queued(
                JobPriority.CRITICAL,
                3600
        );

        long futureQueue = queued(
                JobPriority.HIGH,
                -60
        );

        jdbc.update(
                """
                UPDATE job_executions
                SET queued_at = ?
                WHERE id = ?
                """,
                now.plusHours(1),
                futureQueue
        );

        long missingQueue = queued(
                JobPriority.HIGH,
                -60
        );

        jdbc.update(
                """
                UPDATE job_executions
                SET queued_at = NULL
                WHERE id = ?
                """,
                missingQueue
        );

        assertEquals(
                List.of(eligible),
                ids(discovery.discover(100, null))
        );
    }

    @Test
    void shouldRejectExecutionsForInactiveJobs() {

        long eligible = queued(
                JobPriority.NORMAL,
                -60
        );

        long pausedJob = createJob(
                JobStatus.PAUSED
        );

        long archivedJob = createJob(
                JobStatus.ARCHIVED
        );

        insertExecution(
                pausedJob,
                JobPriority.CRITICAL,
                "QUEUED",
                -60,
                0
        );

        insertExecution(
                archivedJob,
                JobPriority.CRITICAL,
                "QUEUED",
                -60,
                0
        );

        assertEquals(
                List.of(eligible),
                ids(discovery.discover(100, null))
        );
    }

    @Test
    void shouldDiscoverOnlyQueuedExecutions() {

        long eligible = queued(
                JobPriority.NORMAL,
                -60
        );

        for (String status : List.of(
                "SCHEDULED",
                "RUNNING",
                "FAILED",
                "TIMED_OUT"
        )) {

            insertExecution(
                    jobId,
                    JobPriority.CRITICAL,
                    status,
                    -60,
                    1
            );
        }

        assertEquals(
                List.of(eligible),
                ids(discovery.discover(100, null))
        );
    }

    @Test
    void shouldRejectExhaustedAttemptAllowance() {

        long exhausted = insertExecution(
                jobId,
                JobPriority.CRITICAL,
                "QUEUED",
                -60,
                4
        );

        long retry = insertExecution(
                jobId,
                JobPriority.HIGH,
                "QUEUED",
                -60,
                3
        );

        var page = discovery.discover(
                100,
                null
        );

        assertEquals(
                List.of(retry),
                ids(page)
        );

        assertFalse(
                ids(page).contains(exhausted)
        );

        assertEquals(
                4,
                page.candidates()
                        .getFirst()
                        .nextAttemptNumber()
        );
    }

    @Test
    void shouldRejectExistingRunningAttemptsAndActiveLeases() {

        long eligible = queued(
                JobPriority.NORMAL,
                -60
        );

        long runningAttemptExecution =
                insertExecution(
                        jobId,
                        JobPriority.CRITICAL,
                        "QUEUED",
                        -60,
                        1
                );

        long activeLeaseExecution =
                insertExecution(
                        jobId,
                        JobPriority.HIGH,
                        "QUEUED",
                        -60,
                        1
                );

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
                    'Discovery ownership worker',
                    'ONLINE',
                    'test-1.0',
                    2,
                    2,
                    CAST(? AS jsonb)
                )
                RETURNING id
                """,

                Long.class,

                "discovery-test-" + UUID.randomUUID(),

                instanceId,

                "[\"SIMULATION\"]"
        );

        assertNotNull(workerId);

        jdbc.update(
                """
                INSERT INTO execution_attempts (
                    execution_id,
                    worker_id,
                    worker_instance_id,
                    attempt_number,
                    fencing_token,
                    status,
                    started_at
                )
                VALUES (
                    ?, ?, ?,
                    1,
                    1,
                    'RUNNING',
                    ?
                )
                """,

                runningAttemptExecution,
                workerId,
                instanceId,
                now.minusSeconds(120)
        );

        Long previousAttempt = jdbc.queryForObject(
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
                    'FAILED',
                    ?, ?
                )
                RETURNING id
                """,

                Long.class,

                activeLeaseExecution,

                workerId,

                instanceId,

                now.minusSeconds(120),

                now.minusSeconds(110)
        );

        assertNotNull(previousAttempt);

        // Even an expired ACTIVE lease must block
        // discovery until ownership recovery completes.
        jdbc.update(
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

                activeLeaseExecution,

                previousAttempt,

                workerId,

                instanceId,

                now.minusSeconds(120),

                now.minusSeconds(120),

                now.minusSeconds(90)
        );

        assertEquals(
                List.of(eligible),
                ids(discovery.discover(100, null))
        );
    }

    @Test
    void shouldReturnAccurateMetadataWithoutMutation() {

        long execution = queued(
                JobPriority.HIGH,
                -60
        );

        jdbc.update(
                """
                UPDATE job_executions
                SET version = 7,
                    attempt_count = 2,
                    execution_engine = 'DISTRIBUTED'
                WHERE id = ?
                """,
                execution
        );

        var before = jdbc.queryForMap(
                """
                SELECT *
                FROM job_executions
                WHERE id = ?
                """,
                execution
        );

        var candidate = discovery.discover(
                100,
                null
        ).candidates().getFirst();

        assertEquals(
                execution,
                candidate.executionRowId()
        );

        assertEquals(
                before.get("execution_id"),
                candidate.executionId()
        );

        assertEquals(
                jobId.longValue(),
                candidate.jobId()
        );

        assertEquals(
                JobType.SIMULATION,
                candidate.jobType()
        );

        assertEquals(
                JobPriority.HIGH,
                candidate.priority()
        );

        assertEquals(
                30,
                candidate.priorityWeight()
        );

        assertEquals(
                7L,
                candidate.executionVersion()
        );

        assertEquals(
                3,
                candidate.nextAttemptNumber()
        );

        assertEquals(
                300,
                candidate.timeoutSeconds()
        );

        assertEquals(
                now.minusSeconds(60).toInstant(),
                candidate.availableAt()
        );

        var after = jdbc.queryForMap(
                """
                SELECT *
                FROM job_executions
                WHERE id = ?
                """,
                execution
        );

        assertEquals(before, after);

        assertEquals(
                0L,
                jdbc.queryForObject(
                        """
                        SELECT count(*)
                        FROM execution_attempts
                        WHERE execution_id = ?
                        """,
                        Long.class,
                        execution
                )
        );
    }

    @Test
    void shouldEnforceBatchAndCursorBoundaries() {

        assertThrows(
                IllegalArgumentException.class,
                () -> discovery.discover(0, null)
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> discovery.discover(101, null)
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> new DistributedExecutionDiscoveryService.Cursor(
                        99,
                        now.toInstant(),
                        1L
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> new DistributedExecutionDiscoveryService.Cursor(
                        20,
                        now.toInstant(),
                        0L
                )
        );

        var empty = discovery.discover(
                100,
                null
        );

        assertTrue(
                empty.candidates().isEmpty()
        );

        assertFalse(empty.hasMore());

        long only = queued(
                JobPriority.NORMAL,
                -60
        );

        var single = discovery.discover(
                1,
                null
        );

        assertEquals(
                List.of(only),
                ids(single)
        );

        assertFalse(single.hasMore());

        assertThrows(
                UnsupportedOperationException.class,
                () -> single.candidates().clear()
        );
    }

    private Long createJob(
            JobStatus status
    ) {

        Job job = new Job();

        job.setCreatedBy(actorId);

        job.setName(
                "Distributed discovery test job"
        );

        job.setDescription(
                "Priority-aware discovery fixture"
        );

        job.setJobType(JobType.SIMULATION);

        job.setPriority(JobPriority.NORMAL);

        job.setStatus(status);

        job.setPayload(
                Map.of("durationMs", 500)
        );

        job.setTimeoutSeconds(300);

        job.setMaxRetries(3);

        job.setRetryDelaySeconds(10);

        return jobs.saveAndFlush(job).getId();
    }

    private long queued(
            JobPriority priority,
            int availableOffsetSeconds
    ) {

        return insertExecution(
                jobId,
                priority,
                "QUEUED",
                availableOffsetSeconds,
                0
        );
    }

    private long insertExecution(
            long parentJobId,
            JobPriority priority,
            String status,
            int availableOffsetSeconds,
            int attemptCount
    ) {

        OffsetDateTime availableAt =
                now.plusSeconds(
                        availableOffsetSeconds
                );

        Long executionRowId = jdbc.queryForObject(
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
                    execution_engine,
                    scheduled_at,
                    available_at,
                    queued_at
                )
                VALUES (
                    ?,
                    'DEPENDENCY',
                    ?,
                    'SIMULATION',
                    ?,
                    300,
                    3,
                    10,
                    ?,
                    ?,
                    ?, ?, ?
                )
                RETURNING id
                """,

                Long.class,

                parentJobId,

                status,

                priority.name(),

                attemptCount,

                attemptCount > 0
                        ? ExecutionEngine.DISTRIBUTED.name()
                        : null,

                availableAt.minusSeconds(60),

                availableAt,

                availableAt.minusSeconds(10)
        );

        assertNotNull(executionRowId);

        return executionRowId;
    }

    private List<Long> ids(
            DistributedExecutionDiscoveryService.Page page
    ) {

        return page.candidates()
                .stream()
                .map(
                        DistributedExecutionDiscoveryService
                                .Candidate::executionRowId
                )
                .toList();
    }
}
