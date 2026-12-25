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

    @Test
    void shouldRespectMaximumDiscoveryPageSize() {

        var expected = new java.util.ArrayList<Long>();

        // All executions have identical priority
        // and eligibility timestamps.

        for (int index = 0; index < 103; index++) {

            expected.add(
                    queued(JobPriority.HIGH, -60)
            );
        }

        var first = discovery.discover(100, null);

        assertEquals(
                100,
                first.candidates().size()
        );

        assertEquals(
                expected.subList(0, 100),
                ids(first)
        );

        assertTrue(first.hasMore());

        assertEquals(
                first.candidates().getLast().cursor(),
                first.nextCursor().orElseThrow()
        );

        var second = discovery.discover(
                100,
                first.nextCursor().orElseThrow()
        );

        assertEquals(
                expected.subList(100, 103),
                ids(second)
        );

        assertEquals(
                3,
                second.candidates().size()
        );

        assertFalse(second.hasMore());

        assertTrue(second.nextCursor().isEmpty());

        var actual = new java.util.ArrayList<Long>();

        actual.addAll(ids(first));
        actual.addAll(ids(second));

        assertEquals(expected, actual);

        assertEquals(
                103,
                new java.util.HashSet<>(actual).size()
        );
    }


    @Test
    void shouldNotReturnContinuationForExactPageSize() {

        var expected = new java.util.ArrayList<Long>();

        for (int index = 0; index < 5; index++) {

            expected.add(
                    queued(JobPriority.NORMAL, -60)
            );
        }

        var page = discovery.discover(5, null);

        assertEquals(expected, ids(page));

        assertEquals(5, page.candidates().size());

        assertFalse(page.hasMore());

        assertTrue(page.nextCursor().isEmpty());
    }


    @Test
    void shouldContinueWhenCursorExecutionBecomesIneligible() {

        long first = queued(
                JobPriority.CRITICAL,
                -60
        );

        long second = queued(
                JobPriority.HIGH,
                -60
        );

        long third = queued(
                JobPriority.NORMAL,
                -60
        );

        var page = discovery.discover(1, null);

        assertEquals(
                List.of(first),
                ids(page)
        );

        var cursor = page.nextCursor().orElseThrow();

        assertEquals(

                1,

                jdbc.update(
                        """
                        UPDATE job_executions

                        SET available_at =
                            statement_timestamp()
                            + interval '1 hour'

                        WHERE id = ?
                        """,

                        first
                )
        );

        var continuation = discovery.discover(
                100,
                cursor
        );

        assertEquals(
                List.of(second, third),
                ids(continuation)
        );

        assertFalse(continuation.hasMore());
    }


    @Test
    void shouldTraverseAllPriorityLevelsWithSingleItemPages() {

        long low = queued(
                JobPriority.LOW,
                -300
        );

        long normal = queued(
                JobPriority.NORMAL,
                -200
        );

        long highFirst = queued(
                JobPriority.HIGH,
                -100
        );

        long highSecond = queued(
                JobPriority.HIGH,
                -100
        );

        long critical = queued(
                JobPriority.CRITICAL,
                -10
        );

        var expected = List.of(
                critical,
                highFirst,
                highSecond,
                normal,
                low
        );

        var actual = new java.util.ArrayList<Long>();

        DistributedExecutionDiscoveryService.Cursor cursor =
                null;

        for (int index = 0;
                index < expected.size();
                index++) {

            var page = discovery.discover(
                    1,
                    cursor
            );

            assertEquals(
                    1,
                    page.candidates().size()
            );

            actual.addAll(ids(page));

            boolean more =
                    index < expected.size() - 1;

            assertEquals(more, page.hasMore());

            cursor = page.nextCursor().orElse(null);

            if (more) {

                assertNotNull(cursor);

            } else {

                assertNull(cursor);
            }
        }

        assertEquals(expected, actual);

        assertEquals(
                expected.size(),
                new java.util.HashSet<>(actual).size()
        );
    }


    @Test
    void shouldPromoteLowPriorityAtExactAgingBoundaries() {

        OffsetDateTime reference =
                OffsetDateTime.parse(
                        "2026-12-25T12:00:00Z"
                );

        assertEquals(
                10,
                agedWeight(
                        10,
                        reference,
                        reference,
                        reference
                )
        );

        assertEquals(
                10,
                agedWeight(
                        10,
                        reference.minusSeconds(60)
                                .plusNanos(1000),
                        reference.minusSeconds(60)
                                .plusNanos(1000),
                        reference
                )
        );

        assertEquals(
                20,
                agedWeight(
                        10,
                        reference.minusSeconds(60),
                        reference.minusSeconds(60),
                        reference
                )
        );

        assertEquals(
                20,
                agedWeight(
                        10,
                        reference.minusSeconds(119),
                        reference.minusSeconds(119),
                        reference
                )
        );

        assertEquals(
                30,
                agedWeight(
                        10,
                        reference.minusSeconds(120),
                        reference.minusSeconds(120),
                        reference
                )
        );

        assertEquals(
                30,
                agedWeight(
                        10,
                        reference.minusSeconds(179),
                        reference.minusSeconds(179),
                        reference
                )
        );

        assertEquals(
                40,
                agedWeight(
                        10,
                        reference.minusSeconds(180),
                        reference.minusSeconds(180),
                        reference
                )
        );
    }


    @Test
    void shouldAgeAllConfiguredPriorityLevels() {

        OffsetDateTime reference =
                OffsetDateTime.parse(
                        "2026-12-25T12:00:00Z"
                );

        for (JobPriority priority : JobPriority.values()) {

            int original = priority.getWeight();

            for (int promotions = 0;
                    promotions <= 6;
                    promotions++) {

                OffsetDateTime eligibleSince =
                        reference.minusSeconds(
                                promotions * 60L
                        );

                int expected = Math.min(
                        40,
                        original + promotions * 10
                );

                assertEquals(
                        expected,

                        agedWeight(
                                original,
                                eligibleSince,
                                eligibleSince,
                                reference
                        ),

                        priority.name()
                                + " promotions="
                                + promotions
                );
            }
        }
    }


    @Test
    void shouldAgeFromLaterAvailabilityOrQueueTimestamp() {

        OffsetDateTime reference =
                OffsetDateTime.parse(
                        "2026-12-25T12:00:00Z"
                );

        // Scheduled long ago but queued recently.
        assertEquals(
                10,

                agedWeight(
                        10,
                        reference.minusHours(2),
                        reference.minusSeconds(30),
                        reference
                )
        );

        // Queued earlier but not available until later.
        assertEquals(
                20,

                agedWeight(
                        10,
                        reference.minusSeconds(60),
                        reference.minusHours(2),
                        reference
                )
        );

        // Both timestamps must permit aging.
        assertEquals(
                30,

                agedWeight(
                        10,
                        reference.minusSeconds(180),
                        reference.minusSeconds(120),
                        reference
                )
        );
    }


    @Test
    void shouldNotPromoteFutureOrUnqueuedExecutions() {

        OffsetDateTime reference =
                OffsetDateTime.parse(
                        "2026-12-25T12:00:00Z"
                );

        assertEquals(
                10,

                agedWeight(
                        10,
                        reference.plusMinutes(5),
                        reference.minusMinutes(10),
                        reference
                )
        );

        assertEquals(
                20,

                agedWeight(
                        20,
                        reference.minusMinutes(10),
                        reference.plusMinutes(5),
                        reference
                )
        );

        assertEquals(
                30,

                agedWeight(
                        30,
                        reference.minusHours(2),
                        null,
                        reference
                )
        );
    }


    @Test
    void shouldCapEffectivePriorityForVeryOldExecutions() {

        OffsetDateTime reference =
                OffsetDateTime.parse(
                        "2026-12-25T12:00:00Z"
                );

        for (JobPriority priority : JobPriority.values()) {

            assertEquals(
                    40,

                    agedWeight(
                            priority.getWeight(),
                            reference.minusYears(100),
                            reference.minusYears(100),
                            reference
                    )
            );
        }
    }


    @Test
    void shouldRankAgedExecutionsAheadOfNewCriticalExecutions() {

        String sql = """
                WITH aging AS (

                    SELECT
                        TIMESTAMPTZ '2026-12-25 12:00:00+00'
                            AS reference_time
                )

                SELECT e.id

                FROM aging

                CROSS JOIN LATERAL (

                    VALUES

                    (
                        1,
                        10,

                        aging.reference_time
                            - interval '240 seconds',

                        aging.reference_time
                            - interval '240 seconds'
                    ),

                    (
                        2,
                        20,

                        aging.reference_time
                            - interval '120 seconds',

                        aging.reference_time
                            - interval '120 seconds'
                    ),

                    (
                        3,
                        40,

                        aging.reference_time
                            - interval '5 seconds',

                        aging.reference_time
                            - interval '5 seconds'
                    ),

                    (
                        4,
                        30,

                        aging.reference_time
                            - interval '20 seconds',

                        aging.reference_time
                            - interval '20 seconds'
                    ),

                    (
                        5,
                        10,

                        aging.reference_time
                            - interval '2 seconds',

                        aging.reference_time
                            - interval '2 seconds'
                    ),

                    (
                        6,
                        10,

                        aging.reference_time
                            - interval '240 seconds',

                        aging.reference_time
                            - interval '240 seconds'
                    )

                ) e (
                    id,
                    priority_weight,
                    available_at,
                    queued_at
                )

                ORDER BY

                    %s DESC,

                    %s ASC,

                    e.id ASC

                """.formatted(

                        ExecutionPriorityAgingPolicy
                                .EFFECTIVE_WEIGHT_SQL,

                        ExecutionPriorityAgingPolicy
                                .ELIGIBLE_SINCE_SQL
                );

        assertEquals(
                List.of(1, 6, 2, 3, 4, 5),

                jdbc.queryForList(
                        sql,
                        Integer.class
                )
        );
    }


    private int agedWeight(
            int originalWeight,
            OffsetDateTime availableAt,
            OffsetDateTime queuedAt,
            OffsetDateTime referenceTime
    ) {

        String sql = """
                WITH e AS (

                    SELECT

                        CAST(? AS integer)
                            AS priority_weight,

                        CAST(? AS timestamptz)
                            AS available_at,

                        CAST(? AS timestamptz)
                            AS queued_at
                ),

                aging AS (

                    SELECT

                        CAST(? AS timestamptz)
                            AS reference_time
                )

                SELECT %s

                FROM e

                CROSS JOIN aging

                """.formatted(

                        ExecutionPriorityAgingPolicy
                                .EFFECTIVE_WEIGHT_SQL
                );

        return java.util.Objects.requireNonNull(

                jdbc.queryForObject(
                        sql,
                        Integer.class,
                        originalWeight,
                        availableAt,
                        queuedAt,
                        referenceTime
                )
        );
    }


    @Autowired
    private ExecutionLifecycleService agingLifecycle;


    @Test
    void shouldDiscoverAgedLowBeforeNewCritical() {

        long low = queued(
                JobPriority.LOW,
                -240
        );

        long normal = queued(
                JobPriority.NORMAL,
                -130
        );

        long critical = queued(
                JobPriority.CRITICAL,
                -5
        );

        long future = queued(
                JobPriority.CRITICAL,
                300
        );

        var agedDiscovery =
                new DistributedExecutionDiscoveryService(
                        jdbc,
                        true
                );

        var page = agedDiscovery.discover(
                100,
                null
        );

        assertEquals(
                List.of(low, normal, critical),
                ids(page)
        );

        var first = page.candidates().getFirst();

        assertEquals(
                JobPriority.LOW,
                first.priority()
        );

        assertEquals(10, first.priorityWeight());

        assertEquals(
                40,
                first.effectivePriorityWeight()
        );

        assertNotNull(first.agingReferenceTime());

        assertFalse(ids(page).contains(future));

        assertEquals(
                "LOW",

                jdbc.queryForObject(
                        "SELECT priority FROM job_executions WHERE id = ?",
                        String.class,
                        low
                )
        );

        assertEquals(
                0L,

                jdbc.queryForObject(
                        "SELECT version FROM job_executions WHERE id = ?",
                        Long.class,
                        low
                )
        );
    }


    @Test
    void shouldFreezeEffectivePriorityAcrossDiscoveryPages() {

        long low = queued(
                JobPriority.LOW,
                -170
        );

        long normal = queued(
                JobPriority.NORMAL,
                -70
        );

        long high = queued(
                JobPriority.HIGH,
                -65
        );

        var agedDiscovery =
                new DistributedExecutionDiscoveryService(
                        jdbc,
                        true
                );

        // Simulate a discovery sweep that began
        // 60 seconds earlier without sleeping.

        var reference =
                now.minusSeconds(60).toInstant();

        var initial =
                new DistributedExecutionDiscoveryService.Cursor(

                        40,

                        now.minusDays(1).toInstant(),

                        1L,

                        reference
                );

        var first = agedDiscovery.discover(
                1,
                initial
        );

        assertEquals(
                List.of(high),
                ids(first)
        );

        var continuation =
                first.nextCursor().orElseThrow();

        assertEquals(
                reference,
                continuation.agingReferenceTime()
        );

        // At the current time LOW has a higher
        // effective priority than it had when
        // this sweep began. Its cursor position
        // must nevertheless remain stable.

        long newlyQueued = queued(
                JobPriority.CRITICAL,
                -1
        );

        var second = agedDiscovery.discover(
                1,
                continuation
        );

        assertEquals(
                List.of(low),
                ids(second)
        );

        assertEquals(
                20,

                second.candidates()
                        .getFirst()
                        .effectivePriorityWeight()
        );

        assertEquals(
                reference,

                second.nextCursor()
                        .orElseThrow()
                        .agingReferenceTime()
        );

        var third = agedDiscovery.discover(
                1,
                second.nextCursor().orElseThrow()
        );

        assertEquals(
                List.of(normal),
                ids(third)
        );

        assertFalse(third.hasMore());

        // Executions queued after the frozen
        // reference time join the next sweep.

        var refreshed = agedDiscovery.discover(
                100,
                null
        );

        assertEquals(4, refreshed.candidates().size());

        assertTrue(
                ids(refreshed).contains(newlyQueued)
        );

        assertTrue(
                refreshed.candidates()
                        .getFirst()
                        .agingReferenceTime()
                        .isAfter(reference)
        );
    }


    @Test
    void shouldClaimAgedLowPriorityThroughLocalQueue() {

        long low = queued(
                JobPriority.LOW,
                -240
        );

        long critical = queued(
                JobPriority.CRITICAL,
                -5
        );

        var agedQueue = new ExecutionQueueService(
                jdbc,
                agingLifecycle,
                true
        );

        var claimed = agedQueue.claimNext(
                now.toInstant(),
                100
        ).orElseThrow();

        assertEquals(
                low,
                claimed.id().longValue()
        );

        assertEquals(
                JobPriority.LOW,
                claimed.priority()
        );

        assertEquals(
                "RUNNING",

                jdbc.queryForObject(
                        "SELECT status FROM job_executions WHERE id = ?",
                        String.class,
                        low
                )
        );

        assertEquals(
                "QUEUED",

                jdbc.queryForObject(
                        "SELECT status FROM job_executions WHERE id = ?",
                        String.class,
                        critical
                )
        );
    }

}
