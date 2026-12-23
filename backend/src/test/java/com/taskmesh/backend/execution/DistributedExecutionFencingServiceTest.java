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

@SpringBootTest
@ActiveProfiles("test")
@Transactional
class DistributedExecutionFencingServiceTest {

    @Autowired
    private DistributedExecutionFencingService fencing;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private AppUserRepository users;

    @Autowired
    private JobRepository jobs;

    private record Fixture(
            long executionRowId,
            long workerRegistryId,
            UUID workerInstanceId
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
    void shouldStartFencingTokensAtOne() {

        Fixture fixture = createFixture(0);

        assertEquals(
                1L,

                fencing.nextToken(
                        fixture.executionRowId()
                )
        );

        assertEquals(0L, countAttempts(fixture));
    }

    @Test
    void shouldIncrementPreviousFencingToken() {

        Fixture fixture = createFixture(1);

        insertHistoricalAttempt(
                fixture,
                1,
                1L
        );

        assertEquals(
                2L,

                fencing.nextToken(
                        fixture.executionRowId()
                )
        );
    }

    @Test
    void shouldUseMaximumHistoricalFencingToken() {

        Fixture fixture = createFixture(3);

        insertHistoricalAttempt(
                fixture,
                1,
                1L
        );

        insertHistoricalAttempt(
                fixture,
                2,
                3L
        );

        insertHistoricalAttempt(
                fixture,
                3,
                7L
        );

        assertEquals(
                8L,

                fencing.nextToken(
                        fixture.executionRowId()
                )
        );

        assertEquals(3L, countAttempts(fixture));
    }

    @Test
    void shouldIsolateFencingTokensBetweenExecutions() {

        Fixture first = createFixture(1);

        Fixture second = createFixture(0);

        insertHistoricalAttempt(
                first,
                1,
                25L
        );

        assertEquals(
                26L,

                fencing.nextToken(
                        first.executionRowId()
                )
        );

        assertEquals(
                1L,

                fencing.nextToken(
                        second.executionRowId()
                )
        );
    }

    @Test
    void shouldNotConsumeTokenWithoutAttemptPersistence() {

        Fixture fixture = createFixture(0);

        long first = fencing.nextToken(
                fixture.executionRowId()
        );

        long second = fencing.nextToken(
                fixture.executionRowId()
        );

        assertEquals(1L, first);

        assertEquals(first, second);

        assertEquals(0L, countAttempts(fixture));
    }

    @Test
    void shouldAdvanceAfterAttemptPersistence() {

        Fixture fixture = createFixture(0);

        long first = fencing.nextToken(
                fixture.executionRowId()
        );

        insertHistoricalAttempt(
                fixture,
                1,
                first
        );

        jdbc.update(
                """
                UPDATE job_executions
                SET attempt_count = 1
                WHERE id = ?
                """,

                fixture.executionRowId()
        );

        assertEquals(
                first + 1,

                fencing.nextToken(
                        fixture.executionRowId()
                )
        );
    }

    @Test
    void shouldAllowMaximumRepresentableToken() {

        Fixture fixture = createFixture(1);

        insertHistoricalAttempt(
                fixture,
                1,
                Long.MAX_VALUE - 1
        );

        assertEquals(
                Long.MAX_VALUE,

                fencing.nextToken(
                        fixture.executionRowId()
                )
        );
    }

    @Test
    void shouldRejectFencingTokenOverflow() {

        Fixture fixture = createFixture(1);

        insertHistoricalAttempt(
                fixture,
                1,
                Long.MAX_VALUE
        );

        var failure = assertThrows(
                IllegalStateException.class,

                () -> fencing.nextToken(
                        fixture.executionRowId()
                )
        );

        assertEquals(
                "Execution fencing token exhausted",
                failure.getMessage()
        );

        assertEquals(1L, countAttempts(fixture));
    }

    @Test
    void shouldRejectInvalidAndMissingExecutionIds() {

        assertThrows(
                IllegalArgumentException.class,

                () -> fencing.nextToken(0L)
        );

        assertThrows(
                IllegalArgumentException.class,

                () -> fencing.nextToken(-1L)
        );

        assertThrows(
                IllegalArgumentException.class,

                () -> fencing.nextToken(
                        Long.MAX_VALUE
                )
        );
    }

    @Test
    @Transactional(
            propagation = Propagation.NOT_SUPPORTED
    )
    void shouldRequireExistingTransaction() {

        assertThrows(
                IllegalTransactionStateException.class,

                () -> fencing.nextToken(1L)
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
                "Distributed Fencing Test User"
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
                "Distributed fencing test job"
        );

        job.setDescription(
                "Fencing token integration fixture"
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
                    'Fencing test worker',
                    'ONLINE',
                    'test-1.0',
                    2,
                    0,
                    CAST(? AS jsonb)
                )
                RETURNING id
                """,

                Long.class,

                "fencing-test-" + UUID.randomUUID(),

                instanceId,

                "[\"SIMULATION\"]"
        );

        assertNotNull(workerId);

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
                RETURNING id
                """,

                Long.class,

                job.getId(),

                previousAttempts
        );

        assertNotNull(executionRowId);

        return new Fixture(
                executionRowId,
                workerId,
                instanceId
        );
    }

    private void insertHistoricalAttempt(
            Fixture fixture,
            int attemptNumber,
            long token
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
                    ?, ?, ?, ?, ?,
                    'FAILED',
                    clock_timestamp() - interval '90 seconds',
                    clock_timestamp() - interval '80 seconds'
                )
                """,

                fixture.executionRowId(),

                fixture.workerRegistryId(),

                fixture.workerInstanceId(),

                attemptNumber,

                token
        );

        assertEquals(1, inserted);
    }

    private long countAttempts(
            Fixture fixture
    ) {

        return jdbc.queryForObject(
                """
                SELECT count(*)
                FROM execution_attempts
                WHERE execution_id = ?
                """,

                Long.class,

                fixture.executionRowId()
        );
    }
}
