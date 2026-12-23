package com.taskmesh.backend.integration;

import com.taskmesh.backend.entity.AppUser;
import com.taskmesh.backend.repository.AppUserRepository;

import jakarta.persistence.EntityManager;
import jakarta.persistence.OptimisticLockException;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.transaction.annotation.Transactional;

import java.sql.SQLException;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
@Transactional
class ConstraintAndLockingIntegrationTest {

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private EntityManager entityManager;

    @Autowired
    private AppUserRepository userRepository;

    @BeforeEach
    void verifyTestDatabase() {

        assertEquals(
                "taskmesh_test",
                jdbcTemplate.queryForObject(
                        "SELECT current_database()",
                        String.class
                ),
                "Refusing to write outside test database"
        );
    }

    private String randomEmail() {
        return UUID.randomUUID() + "@taskmesh.test";
    }

    private Long insertUser() {

        return jdbcTemplate.queryForObject(
                """
                INSERT INTO app_users (
                    email,
                    full_name,
                    password_hash,
                    role
                )
                VALUES (?, 'Test User', 'test-hash', 'OPERATOR')
                RETURNING id
                """,
                Long.class,
                randomEmail()
        );
    }

    private Long insertJob(Long userId) {

        return jdbcTemplate.queryForObject(
                """
                INSERT INTO jobs (
                    created_by,
                    name,
                    job_type
                )
                VALUES (?, 'Constraint Test Job', 'SIMULATION')
                RETURNING id
                """,
                Long.class,
                userId
        );
    }

    private Long insertExecution() {

        Long userId = insertUser();
        Long jobId = insertJob(userId);

        return jdbcTemplate.queryForObject(
                """
                INSERT INTO job_executions (
                    job_id,
                    triggered_by,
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
                    ?, ?,
                    'MANUAL',
                    'RUNNING',
                    'SIMULATION',
                    'NORMAL',
                    300, 3, 10, 1,
                    CURRENT_TIMESTAMP,
                    CURRENT_TIMESTAMP,
                    CURRENT_TIMESTAMP,
                    CURRENT_TIMESTAMP
                )
                RETURNING id
                """,
                Long.class,
                jobId,
                userId
        );
    }

    private Long insertWorker() {

        return jdbcTemplate.queryForObject(
                """
                INSERT INTO workers (
                    worker_id,
                    worker_name,
                    software_version,
                    status
                )
                VALUES (
                    ?,
                    'Constraint Test Worker',
                    '0.0.1',
                    'ONLINE'
                )
                RETURNING id
                """,
                Long.class,
                "test-worker-" + UUID.randomUUID()
        );
    }

    private Long insertAttempt(
            Long executionId,
            Long workerId
    ) {

        return jdbcTemplate.queryForObject(
                """
                INSERT INTO execution_attempts (
                    execution_id,
                    worker_id,
                    worker_instance_id,
                    attempt_number,
                    fencing_token,
                    status
                )
                SELECT
                    ?,
                    id,
                    instance_id,
                    1,
                    1,
                    'RUNNING'
                FROM workers
                WHERE id = ?
                RETURNING id
                """,
                Long.class,
                executionId,
                workerId
        );
    }

    private void assertSqlState(
            String expectedState,
            String sql,
            Object... arguments
    ) {

        DataIntegrityViolationException exception =
                assertThrows(
                        DataIntegrityViolationException.class,
                        () -> jdbcTemplate.update(
                                sql,
                                arguments
                        )
                );

        SQLException cause = assertInstanceOf(
                SQLException.class,
                exception.getMostSpecificCause()
        );

        assertEquals(
                expectedState,
                cause.getSQLState()
        );
    }

    // ========================================
    // USER CONSTRAINTS
    // ========================================

    @Test
    void shouldRejectDuplicateEmail() {

        Long userId = insertUser();

        assertSqlState(
                "23505",
                """
                INSERT INTO app_users (
                    email,
                    full_name,
                    password_hash
                )
                SELECT
                    email,
                    'Duplicate User',
                    'test-hash'
                FROM app_users
                WHERE id = ?
                """,
                userId
        );
    }

    @Test
    void shouldRejectNonNormalizedEmail() {

        assertSqlState(
                "23514",
                """
                INSERT INTO app_users (
                    email,
                    full_name,
                    password_hash
                )
                VALUES (?, 'Test User', 'test-hash')
                """,
                "UPPERCASE-" + randomEmail()
        );
    }

    @Test
    void shouldRejectBlankUserName() {

        assertSqlState(
                "23514",
                """
                INSERT INTO app_users (
                    email,
                    full_name,
                    password_hash
                )
                VALUES (?, '   ', 'test-hash')
                """,
                randomEmail()
        );
    }

    // ========================================
    // JOB CONSTRAINTS
    // ========================================

    @Test
    void shouldRejectNonexistentJobOwner() {

        assertSqlState(
                "23503",
                """
                INSERT INTO jobs (
                    created_by,
                    name,
                    job_type
                )
                VALUES (
                    9223372036854775807,
                    'Invalid Owner Job',
                    'SIMULATION'
                )
                """
        );
    }

    @Test
    void shouldRejectInvalidJobTimeout() {

        Long userId = insertUser();

        assertSqlState(
                "23514",
                """
                INSERT INTO jobs (
                    created_by,
                    name,
                    job_type,
                    timeout_seconds
                )
                VALUES (
                    ?,
                    'Invalid Timeout Job',
                    'SIMULATION',
                    0
                )
                """,
                userId
        );
    }

    @Test
    void shouldRejectNonObjectJobPayload() {

        Long userId = insertUser();

        assertSqlState(
                "23514",
                """
                INSERT INTO jobs (
                    created_by,
                    name,
                    job_type,
                    payload
                )
                VALUES (
                    ?,
                    'Invalid Payload Job',
                    'SIMULATION',
                    '[]'::jsonb
                )
                """,
                userId
        );
    }

    // ========================================
    // SCHEDULE AND EXECUTION CONSTRAINTS
    // ========================================

    @Test
    void shouldRejectInvalidOneTimeSchedule() {

        Long jobId = insertJob(insertUser());

        assertSqlState(
                "23514",
                """
                INSERT INTO job_schedules (
                    job_id,
                    schedule_type,
                    start_at,
                    next_run_at,
                    max_runs
                )
                VALUES (
                    ?,
                    'ONE_TIME',
                    CURRENT_TIMESTAMP,
                    CURRENT_TIMESTAMP,
                    2
                )
                """,
                jobId
        );
    }

    @Test
    void shouldRejectManualExecutionWithoutActor() {

        Long jobId = insertJob(insertUser());

        assertSqlState(
                "23514",
                """
                INSERT INTO job_executions (
                    job_id,
                    trigger_type,
                    job_type,
                    priority,
                    timeout_seconds,
                    max_retries,
                    retry_delay_seconds,
                    scheduled_at,
                    available_at
                )
                VALUES (
                    ?,
                    'MANUAL',
                    'SIMULATION',
                    'NORMAL',
                    300, 3, 10,
                    CURRENT_TIMESTAMP,
                    CURRENT_TIMESTAMP
                )
                """,
                jobId
        );
    }

    // ========================================
    // DISTRIBUTED EXECUTION CONSTRAINTS
    // ========================================

    @Test
    void shouldRejectWorkerExceedingCapacity() {

        assertSqlState(
                "23514",
                """
                INSERT INTO workers (
                    worker_id,
                    worker_name,
                    software_version,
                    max_concurrent_jobs,
                    active_jobs
                )
                VALUES (
                    ?,
                    'Overloaded Worker',
                    '0.0.1',
                    4,
                    5
                )
                """,
                "test-worker-" + UUID.randomUUID()
        );
    }

    @Test
    void shouldRejectMultipleRunningAttempts() {

        Long executionId = insertExecution();
        Long workerId = insertWorker();

        insertAttempt(executionId, workerId);

        assertSqlState(
                "23505",
                """
                INSERT INTO execution_attempts (
                    execution_id,
                    worker_id,
                    worker_instance_id,
                    attempt_number,
                    fencing_token,
                    status
                )
                SELECT
                    ?,
                    id,
                    instance_id,
                    2,
                    2,
                    'RUNNING'
                FROM workers
                WHERE id = ?
                """,
                executionId,
                workerId
        );
    }

    @Test
    void shouldRejectLeaseWithMismatchedFencingToken() {

        Long executionId = insertExecution();
        Long workerId = insertWorker();

        Long attemptId = insertAttempt(
                executionId,
                workerId
        );

        assertSqlState(
                "23503",
                """
                INSERT INTO execution_leases (
                    execution_id,
                    attempt_id,
                    worker_id,
                    worker_instance_id,
                    fencing_token,
                    expires_at
                )
                SELECT
                    execution_id,
                    id,
                    worker_id,
                    worker_instance_id,
                    fencing_token + 1,
                    CURRENT_TIMESTAMP + INTERVAL '60 seconds'
                FROM execution_attempts
                WHERE id = ?
                """,
                attemptId
        );
    }

    // ========================================
    // DEPENDENCY AND LOGGING CONSTRAINTS
    // ========================================

    @Test
    void shouldRejectSelfDependency() {

        Long userId = insertUser();
        Long jobId = insertJob(userId);

        assertSqlState(
                "23514",
                """
                INSERT INTO job_dependencies (
                    job_id,
                    depends_on_job_id,
                    created_by
                )
                VALUES (?, ?, ?)
                """,
                jobId,
                jobId,
                userId
        );
    }

    @Test
    void shouldRejectDuplicateDependency() {

        Long userId = insertUser();

        Long dependent = insertJob(userId);
        Long prerequisite = insertJob(userId);

        String sql = """
                INSERT INTO job_dependencies (
                    job_id,
                    depends_on_job_id,
                    created_by
                )
                VALUES (?, ?, ?)
                """;

        jdbcTemplate.update(
                sql,
                dependent,
                prerequisite,
                userId
        );

        assertSqlState(
                "23505",
                sql,
                dependent,
                prerequisite,
                userId
        );
    }

    @Test
    void shouldRejectLogWithMismatchedExecutionAttempt() {

        Long firstExecution = insertExecution();
        Long secondExecution = insertExecution();
        Long workerId = insertWorker();

        Long attemptId = insertAttempt(
                firstExecution,
                workerId
        );

        assertSqlState(
                "23503",
                """
                INSERT INTO execution_logs (
                    execution_id,
                    attempt_id,
                    source,
                    message
                )
                VALUES (
                    ?, ?,
                    'integration-test',
                    'Mismatched execution'
                )
                """,
                secondExecution,
                attemptId
        );
    }

    // ========================================
    // EVENT PERSISTENCE CONSTRAINTS
    // ========================================

    @Test
    void shouldRejectProcessingEventWithoutClaim() {

        assertSqlState(
                "23514",
                """
                INSERT INTO outbox_events (
                    aggregate_type,
                    aggregate_id,
                    event_type,
                    topic,
                    partition_key,
                    payload,
                    status
                )
                VALUES (
                    'EXECUTION',
                    'execution-test',
                    'EXECUTION_QUEUED',
                    'taskmesh.execution.events',
                    'execution-test',
                    '{}'::jsonb,
                    'PROCESSING'
                )
                """
        );
    }

    @Test
    void shouldRejectDuplicateKafkaPosition() {

        String sql = """
                INSERT INTO processed_events (
                    event_id,
                    consumer_name,
                    event_type,
                    topic,
                    kafka_partition,
                    kafka_offset
                )
                VALUES (
                    gen_random_uuid(),
                    'constraint-test-consumer',
                    'EXECUTION_QUEUED',
                    'taskmesh.execution.events',
                    0,
                    100
                )
                """;

        jdbcTemplate.update(sql);

        assertSqlState("23505", sql);
    }

    // ========================================
    // OPTIMISTIC LOCKING TESTS
    // ========================================

    @Test
    void shouldIncrementVersionAfterEntityUpdate() {

        Long userId = insertUser();

        AppUser user = userRepository
                .findById(userId)
                .orElseThrow();

        long originalVersion = user.getVersion();

        user.setFullName("Updated Test User");

        entityManager.flush();
        entityManager.clear();

        AppUser updated = userRepository
                .findById(userId)
                .orElseThrow();

        assertEquals(
                originalVersion + 1,
                updated.getVersion()
        );

        assertEquals(
                "Updated Test User",
                updated.getFullName()
        );
    }

    @Test
    void shouldRejectStaleEntityUpdate() {

        Long userId = insertUser();

        AppUser staleUser = userRepository
                .findById(userId)
                .orElseThrow();

        long originalVersion = staleUser.getVersion();

        int affected = jdbcTemplate.update(
                """
                UPDATE app_users
                SET full_name = 'Newer Database Value',
                    version = version + 1,
                    updated_at = CURRENT_TIMESTAMP
                WHERE id = ?
                  AND version = ?
                """,
                userId,
                originalVersion
        );

        assertEquals(1, affected);

        assertEquals(
                originalVersion,
                staleUser.getVersion()
        );

        staleUser.setFullName("Stale Update");

        assertThrows(
                OptimisticLockException.class,
                () -> entityManager.flush()
        );
    }
}
