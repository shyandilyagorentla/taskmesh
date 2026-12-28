package com.taskmesh.backend.integration;

import com.taskmesh.backend.entity.ExecutionLog;
import com.taskmesh.backend.execution.ExecutionLogService;
import com.taskmesh.backend.execution.ExecutionLogService.AppendRequest;
import com.taskmesh.backend.execution.ExecutionLogService.FailureReason;
import com.taskmesh.backend.repository.ExecutionLogRepository;
import com.taskmesh.common.domain.LogLevel;

import jakarta.persistence.EntityManager;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.transaction.annotation.Transactional;

import java.sql.SQLException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
@Transactional
class ExecutionLogSchemaIntegrationTest {

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private ExecutionLogRepository logs;

    @Autowired
    private ExecutionLogService appendService;

    @Autowired
    private EntityManager entityManager;

    private long distributedExecution;

    private long localExecution;

    private long distributedAttempt;

    @BeforeEach
    void prepare() {

        assertEquals(
                "taskmesh_test",

                jdbc.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );

        long actorId = jdbc.queryForObject(
                """
                INSERT INTO app_users (
                    email,
                    password_hash,
                    full_name,
                    role,
                    enabled
                )
                VALUES (
                    ?,
                    'test-only-password-hash',
                    'Execution Log Schema Test',
                    'OPERATOR',
                    true
                )
                RETURNING id
                """,

                Long.class,

                UUID.randomUUID() + "@taskmesh.test"
        );

        long jobId = jdbc.queryForObject(
                """
                INSERT INTO jobs (
                    created_by,
                    name,
                    job_type,
                    status,
                    payload
                )
                VALUES (
                    ?,
                    'Execution Log Schema Job',
                    'SIMULATION',
                    'ACTIVE',
                    '{"durationMs":500}'::jsonb
                )
                RETURNING id
                """,

                Long.class,

                actorId
        );

        distributedExecution = createExecution(
                jobId,
                "DISTRIBUTED"
        );

        localExecution = createExecution(
                jobId,
                "LOCAL"
        );

        UUID instanceId = UUID.randomUUID();

        long workerId = jdbc.queryForObject(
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
                    ?,
                    ?,
                    'Execution Log Schema Worker',
                    'BUSY',
                    'test-1.0',
                    1,
                    1,
                    '["SIMULATION"]'::jsonb
                )
                RETURNING id
                """,

                Long.class,

                "log-schema-" + UUID.randomUUID(),

                instanceId
        );

        distributedAttempt = jdbc.queryForObject(
                """
                INSERT INTO execution_attempts (
                    execution_id,
                    worker_id,
                    worker_instance_id,
                    attempt_number,
                    status,
                    fencing_token
                )
                VALUES (
                    ?, ?, ?, 1, 'RUNNING', 1
                )
                RETURNING id
                """,

                Long.class,

                distributedExecution,

                workerId,

                instanceId
        );
    }

    private long createExecution(
            long jobId,
            String engine
    ) {

        return jdbc.queryForObject(
                """
                INSERT INTO job_executions (
                    job_id,
                    trigger_type,
                    status,
                    job_type,
                    priority,
                    payload,
                    timeout_seconds,
                    max_retries,
                    retry_delay_seconds,
                    attempt_count,
                    scheduled_at,
                    available_at,
                    queued_at,
                    started_at,
                    execution_engine
                )
                VALUES (
                    ?,
                    'DEPENDENCY',
                    'RUNNING',
                    'SIMULATION',
                    'NORMAL',
                    '{"durationMs":500}'::jsonb,
                    300,
                    3,
                    10,
                    1,
                    CURRENT_TIMESTAMP,
                    CURRENT_TIMESTAMP,
                    CURRENT_TIMESTAMP,
                    CURRENT_TIMESTAMP,
                    ?
                )
                RETURNING id
                """,

                Long.class,

                jobId,

                engine
        );
    }

    private void insertLog(
            UUID logId,
            long executionId,
            Long attemptId,
            String level,
            String source,
            String message,
            String context
    ) {

        jdbc.update(
                """
                INSERT INTO execution_logs (
                    log_id,
                    execution_id,
                    attempt_id,
                    log_level,
                    source,
                    message,
                    context
                )
                VALUES (
                    ?, ?, ?, ?, ?, ?,
                    CAST(? AS jsonb)
                )
                """,

                logId,

                executionId,

                attemptId,

                level,

                source,

                message,

                context
        );
    }

    private void assertConstraintViolation(
            String sqlState,
            String constraint,
            Runnable operation
    ) {

        var exception = assertThrows(
                DataIntegrityViolationException.class,
                operation::run
        );

        Throwable cause = exception;

        while (cause != null
                && !(cause instanceof SQLException)) {

            cause = cause.getCause();
        }

        assertNotNull(
                cause,
                "Expected PostgreSQL constraint violation"
        );

        SQLException sql = (SQLException) cause;

        assertEquals(
                sqlState,
                sql.getSQLState()
        );

        assertTrue(
                sql.getMessage().contains(constraint),

                "Unexpected constraint: "
                        + sql.getMessage()
        );

        /*
         * No further SQL is executed after the
         * failed statement. Spring rolls back
         * the entire test transaction.
         */
    }

    private void assertJpaPersistence(
            long executionId,
            Long attemptId,
            String source
    ) {

        UUID correlationId = UUID.randomUUID();

        Instant loggedAt = Instant.now()
                .truncatedTo(ChronoUnit.MICROS);

        ExecutionLog log = new ExecutionLog();

        log.setExecutionId(executionId);
        log.setAttemptId(attemptId);
        log.setLogLevel(LogLevel.INFO);
        log.setSource(source);
        log.setMessage("Execution started");

        log.setContext(
                Map.of(
                        "attemptNumber", 1,
                        "engine", source
                )
        );

        log.setCorrelationId(correlationId);
        log.setLoggedAt(loggedAt);

        UUID logId = logs.save(log).getLogId();

        entityManager.flush();

        entityManager.clear();

        var stored = logs.findByLogId(logId)
                .orElseThrow();

        assertEquals(
                executionId,
                stored.getExecutionId()
        );

        assertEquals(
                attemptId,
                stored.getAttemptId()
        );

        assertEquals(
                LogLevel.INFO,
                stored.getLogLevel()
        );

        assertEquals(
                source,
                stored.getSource()
        );

        assertEquals(
                "Execution started",
                stored.getMessage()
        );

        assertEquals(
                correlationId,
                stored.getCorrelationId()
        );

        assertEquals(
                loggedAt,
                stored.getLoggedAt()
        );

        assertEquals(
                1,

                ((Number) stored.getContext()
                        .get("attemptNumber"))
                        .intValue()
        );

        assertEquals(
                source,
                stored.getContext().get("engine")
        );

        assertEquals(
                1L,
                logs.countByExecutionId(executionId)
        );

        if (attemptId != null) {

            assertEquals(
                    1L,
                    logs.countByAttemptId(attemptId)
            );
        }
    }


    private UUID publicExecutionId(long rowId) {

        return jdbc.queryForObject(
                """
                SELECT execution_id
                FROM job_executions
                WHERE id = ?
                """,

                UUID.class,

                rowId
        );
    }

    private AppendRequest appendRequest(
            long executionRowId,
            Long attemptId
    ) {

        return new AppendRequest(

                UUID.randomUUID(),

                publicExecutionId(executionRowId),

                attemptId,

                LogLevel.INFO,

                "execution-handler",

                "Execution progress recorded",

                Map.of("attemptNumber", 1),

                UUID.randomUUID(),

                Instant.now()
                        .truncatedTo(ChronoUnit.MICROS)
        );
    }

    private long totalLogCount() {

        return jdbc.queryForObject(
                "SELECT COUNT(*) FROM execution_logs",
                Long.class
        );
    }

    private void assertAppendRejected(
            FailureReason expected,
            AppendRequest request
    ) {

        long before = totalLogCount();

        var failure = assertThrows(
                ExecutionLogService.AppendException.class,

                () -> appendService.append(request)
        );

        assertEquals(
                expected,
                failure.reason()
        );

        assertEquals(
                before,
                totalLogCount()
        );
    }

    @Test
    void shouldAppendLocalExecutionLogUsingPublicIdentity() {

        var request = appendRequest(
                localExecution,
                null
        );

        var result = appendService.append(request);

        assertTrue(result.id() > 0);
        assertFalse(result.duplicate());

        assertEquals(
                request.logId(),
                result.logId()
        );

        var stored = logs.findByLogId(
                result.logId()
        ).orElseThrow();

        assertEquals(
                localExecution,
                stored.getExecutionId()
        );

        assertNull(stored.getAttemptId());

        assertEquals(
                request.level(),
                stored.getLogLevel()
        );

        assertEquals(
                request.source(),
                stored.getSource()
        );

        assertEquals(
                request.message(),
                stored.getMessage()
        );

        assertEquals(
                request.correlationId(),
                stored.getCorrelationId()
        );

        assertEquals(
                request.loggedAt(),
                stored.getLoggedAt()
        );

        assertEquals(
                request.context(),
                stored.getContext()
        );

        assertEquals(1L, totalLogCount());
    }

    @Test
    void shouldAppendDistributedLogWithMatchingAttempt() {

        var request = appendRequest(
                distributedExecution,
                distributedAttempt
        );

        var result = appendService.append(request);

        assertFalse(result.duplicate());

        var stored = logs.findByLogId(
                request.logId()
        ).orElseThrow();

        assertEquals(
                distributedExecution,
                stored.getExecutionId()
        );

        assertEquals(
                distributedAttempt,
                stored.getAttemptId()
        );

        assertEquals(1L, totalLogCount());
    }

    @Test
    void shouldReturnExistingLogForIdenticalAppend() {

        var request = appendRequest(
                localExecution,
                null
        );

        var first = appendService.append(request);

        var duplicate = appendService.append(request);

        assertFalse(first.duplicate());
        assertTrue(duplicate.duplicate());

        assertEquals(
                first.id(),
                duplicate.id()
        );

        assertEquals(
                first.logId(),
                duplicate.logId()
        );

        assertEquals(1L, totalLogCount());
    }

    @Test
    void shouldDeduplicateEquivalentJsonAndNormalizedTimestamp() {

        UUID logId = UUID.randomUUID();

        UUID executionId =
                publicExecutionId(localExecution);

        Instant firstTime = Instant.parse(
                "2026-12-27T12:00:00.123456100Z"
        );

        Instant secondTime = Instant.parse(
                "2026-12-27T12:00:00.123456900Z"
        );

        Map<String, Object> firstContext =
                new java.util.LinkedHashMap<>();

        firstContext.put("a", 1);
        firstContext.put("b", true);

        Map<String, Object> secondContext =
                new java.util.LinkedHashMap<>();

        secondContext.put("b", true);
        secondContext.put("a", 1);

        var first = appendService.append(
                new AppendRequest(

                        logId,
                        executionId,
                        null,
                        LogLevel.INFO,
                        "handler",
                        "Progress",
                        firstContext,
                        null,
                        firstTime
                )
        );

        var duplicate = appendService.append(
                new AppendRequest(

                        logId,
                        executionId,
                        null,
                        LogLevel.INFO,
                        "handler",
                        "Progress",
                        secondContext,
                        null,
                        secondTime
                )
        );

        assertTrue(duplicate.duplicate());

        assertEquals(
                first.id(),
                duplicate.id()
        );

        assertEquals(
                Instant.parse(
                        "2026-12-27T12:00:00.123456Z"
                ),

                logs.findByLogId(logId)
                        .orElseThrow()
                        .getLoggedAt()
        );

        assertEquals(1L, totalLogCount());
    }

    @Test
    void shouldRejectConflictingPayloadForExistingLogId() {

        var request = appendRequest(
                localExecution,
                null
        );

        appendService.append(request);

        var conflict = new AppendRequest(

                request.logId(),

                request.executionId(),

                request.attemptId(),

                request.level(),

                request.source(),

                "Changed message",

                request.context(),

                request.correlationId(),

                request.loggedAt()
        );

        assertAppendRejected(
                FailureReason.LOG_ID_CONFLICT,
                conflict
        );

        assertEquals(
                request.message(),

                logs.findByLogId(request.logId())
                        .orElseThrow()
                        .getMessage()
        );
    }

    @Test
    void shouldRejectLogIdReuseAcrossExecutions() {

        var request = appendRequest(
                localExecution,
                null
        );

        appendService.append(request);

        var conflict = new AppendRequest(

                request.logId(),

                publicExecutionId(
                        distributedExecution
                ),

                null,

                request.level(),

                request.source(),

                request.message(),

                request.context(),

                request.correlationId(),

                request.loggedAt()
        );

        assertAppendRejected(
                FailureReason.LOG_ID_CONFLICT,
                conflict
        );

        assertEquals(
                localExecution,

                logs.findByLogId(request.logId())
                        .orElseThrow()
                        .getExecutionId()
        );
    }

    @Test
    void shouldRejectAppendForUnknownPublicExecution() {

        var request = new AppendRequest(

                UUID.randomUUID(),
                UUID.randomUUID(),
                null,
                LogLevel.INFO,
                "handler",
                "Unknown execution",
                Map.of(),
                null,
                Instant.now()
        );

        assertAppendRejected(
                FailureReason.EXECUTION_NOT_FOUND,
                request
        );
    }

    @Test
    void shouldRejectAppendForMismatchedAttempt() {

        var request = appendRequest(
                localExecution,
                distributedAttempt
        );

        assertAppendRejected(
                FailureReason.ATTEMPT_MISMATCH,
                request
        );
    }

    @Test
    void shouldRejectInvalidAppendRequestsWithoutInsertingLogs() {

        UUID executionId =
                publicExecutionId(localExecution);

        assertAppendRejected(
                FailureReason.INVALID_REQUEST,

                new AppendRequest(

                        new UUID(0L, 0L),

                        executionId,

                        null,

                        LogLevel.INFO,

                        "handler",

                        "Invalid ID",

                        Map.of(),

                        null,

                        Instant.now()
                )
        );

        assertAppendRejected(
                FailureReason.INVALID_REQUEST,

                new AppendRequest(

                        UUID.randomUUID(),

                        executionId,

                        null,

                        LogLevel.INFO,

                        "handler",

                        " ".repeat(10),

                        Map.of(),

                        null,

                        Instant.now()
                )
        );

        assertAppendRejected(
                FailureReason.INVALID_REQUEST,

                new AppendRequest(

                        UUID.randomUUID(),

                        executionId,

                        null,

                        LogLevel.INFO,

                        "handler",

                        "x".repeat(8001),

                        Map.of(),

                        null,

                        Instant.now()
                )
        );
    }

    @Test
    void shouldRejectOversizedAppendContext() {

        var request = new AppendRequest(

                UUID.randomUUID(),

                publicExecutionId(localExecution),

                null,

                LogLevel.INFO,

                "handler",

                "Oversized context",

                Map.of(
                        "value",
                        "x".repeat(16385)
                ),

                null,

                Instant.now()
        );

        assertAppendRejected(
                FailureReason.INVALID_REQUEST,
                request
        );
    }

    @Test
    void shouldHaveValidatedExecutionLogConstraintsAndIndexes() {

        var constraints = jdbc.queryForList(
                """
                SELECT conname
                FROM pg_constraint
                WHERE conrelid =
                      'execution_logs'::regclass
                  AND convalidated
                """,

                String.class
        );

        assertTrue(
                constraints.containsAll(
                        List.of(
                                "execution_logs_pkey",
                                "uq_execution_logs_log_id",
                                "fk_execution_logs_execution",
                                "fk_execution_logs_attempt",
                                "fk_execution_logs_attempt_execution",
                                "chk_execution_logs_level",
                                "chk_execution_logs_source",
                                "chk_execution_logs_message",
                                "chk_execution_logs_context"
                        )
                )
        );

        assertEquals(
                0L,

                jdbc.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM pg_constraint
                        WHERE conrelid =
                              'execution_logs'::regclass
                          AND NOT convalidated
                        """,

                        Long.class
                )
        );

        var indexes = jdbc.queryForList(
                """
                SELECT c.relname
                FROM pg_index i
                JOIN pg_class c
                  ON c.oid = i.indexrelid
                WHERE i.indrelid =
                      'execution_logs'::regclass
                  AND i.indisvalid
                  AND i.indisready
                """,

                String.class
        );

        assertTrue(
                indexes.containsAll(
                        List.of(
                                "idx_execution_logs_execution_time",
                                "idx_execution_logs_attempt_time",
                                "idx_execution_logs_level_time",
                                "idx_execution_logs_logged_at",
                                "idx_execution_logs_correlation"
                        )
                )
        );
    }

    @Test
    void shouldPersistLocalExecutionLogWithoutWorkerAttempt() {

        assertJpaPersistence(
                localExecution,
                null,
                "LOCAL"
        );
    }

    @Test
    void shouldPersistDistributedExecutionLogWithMatchingAttempt() {

        assertJpaPersistence(
                distributedExecution,
                distributedAttempt,
                "DISTRIBUTED"
        );
    }

    @Test
    void shouldRejectLogWithAttemptFromDifferentExecution() {

        assertConstraintViolation(
                "23503",
                "fk_execution_logs_attempt_execution",

                () -> insertLog(
                        UUID.randomUUID(),
                        localExecution,
                        distributedAttempt,
                        "INFO",
                        "LOCAL",
                        "Invalid attempt ownership",
                        "{}"
                )
        );
    }

    @Test
    void shouldRejectLogForUnknownExecution() {

        assertConstraintViolation(
                "23503",
                "fk_execution_logs_execution",

                () -> insertLog(
                        UUID.randomUUID(),
                        Long.MAX_VALUE,
                        null,
                        "INFO",
                        "LOCAL",
                        "Unknown execution",
                        "{}"
                )
        );
    }

    @Test
    void shouldRejectLogForUnknownAttempt() {

        var failure = assertThrows(
                DataIntegrityViolationException.class,

                () -> insertLog(
                        UUID.randomUUID(),
                        distributedExecution,
                        Long.MAX_VALUE,
                        "INFO",
                        "DISTRIBUTED",
                        "Unknown attempt",
                        "{}"
                )
        );

        Throwable cause = failure;

        while (cause != null
                && !(cause instanceof SQLException)) {

            cause = cause.getCause();
        }

        assertNotNull(cause);

        assertEquals(
                "23503",
                ((SQLException) cause).getSQLState()
        );

        assertTrue(
                cause.getMessage().contains(
                        "fk_execution_logs_attempt"
                )
        );
    }

    @Test
    void shouldRejectDuplicateExecutionLogIdentifier() {

        UUID logId = UUID.randomUUID();

        insertLog(
                logId,
                localExecution,
                null,
                "INFO",
                "LOCAL",
                "Original log",
                "{}"
        );

        assertConstraintViolation(
                "23505",
                "uq_execution_logs_log_id",

                () -> insertLog(
                        logId,
                        localExecution,
                        null,
                        "INFO",
                        "LOCAL",
                        "Duplicate log",
                        "{}"
                )
        );
    }

    @Test
    void shouldRejectUnsupportedExecutionLogLevel() {

        assertConstraintViolation(
                "23514",
                "chk_execution_logs_level",

                () -> insertLog(
                        UUID.randomUUID(),
                        localExecution,
                        null,
                        "FATAL",
                        "LOCAL",
                        "Invalid severity",
                        "{}"
                )
        );
    }

    @Test
    void shouldRejectBlankExecutionLogSource() {

        assertConstraintViolation(
                "23514",
                "chk_execution_logs_source",

                () -> insertLog(
                        UUID.randomUUID(),
                        localExecution,
                        null,
                        "INFO",
                        "   ",
                        "Valid message",
                        "{}"
                )
        );
    }

    @Test
    void shouldRejectBlankExecutionLogMessage() {

        assertConstraintViolation(
                "23514",
                "chk_execution_logs_message",

                () -> insertLog(
                        UUID.randomUUID(),
                        localExecution,
                        null,
                        "INFO",
                        "LOCAL",
                        "   ",
                        "{}"
                )
        );
    }

    @Test
    void shouldRejectNonObjectExecutionLogContext() {

        assertConstraintViolation(
                "23514",
                "chk_execution_logs_context",

                () -> insertLog(
                        UUID.randomUUID(),
                        localExecution,
                        null,
                        "INFO",
                        "LOCAL",
                        "Invalid context",
                        "[]"
                )
        );
    }

    @Test
    void shouldRejectOversizedExecutionLogContext() {

        String context =
                "{\"value\":\""
                + "x".repeat(16385)
                + "\"}";

        assertConstraintViolation(
                "23514",
                "chk_execution_logs_context",

                () -> insertLog(
                        UUID.randomUUID(),
                        localExecution,
                        null,
                        "INFO",
                        "LOCAL",
                        "Oversized context",
                        context
                )
        );
    }

    @Autowired
    private com.taskmesh.backend.execution
            .ExecutionLogQueryService logQueries;

    private static final Instant QUERY_TIME =
            Instant.parse("2026-12-27T12:00:00Z");

    private com.taskmesh.backend.execution
            .ExecutionLogQueryService.Filter filter(

            int page,

            int size,

            LogLevel level,

            Long attemptId,

            Instant from,

            Instant to

    ) {

        return new com.taskmesh.backend.execution
                .ExecutionLogQueryService.Filter(
                        page,
                        size,
                        level,
                        attemptId,
                        from,
                        to
                );
    }

    private UUID queryLog(

            long executionRowId,

            Long attemptId,

            LogLevel level,

            Instant timestamp,

            String message

    ) {

        UUID logId = UUID.randomUUID();

        appendService.append(

                new AppendRequest(

                        logId,

                        publicExecutionId(executionRowId),

                        attemptId,

                        level,

                        "query.fixture",

                        message,

                        Map.of("attemptNumber", 1),

                        publicExecutionId(executionRowId),

                        timestamp
                )
        );

        return logId;
    }

    @Test
    void shouldPaginateLogsDeterministicallyAcrossEqualTimestamps() {

        List<UUID> expected = new java.util.ArrayList<>();

        expected.add(queryLog(
                localExecution, null,
                LogLevel.INFO, QUERY_TIME,
                "First"
        ));

        expected.add(queryLog(
                localExecution, null,
                LogLevel.INFO, QUERY_TIME,
                "Second"
        ));

        expected.add(queryLog(
                localExecution, null,
                LogLevel.WARN, QUERY_TIME,
                "Third"
        ));

        expected.add(queryLog(
                localExecution, null,
                LogLevel.ERROR, QUERY_TIME.plusSeconds(1),
                "Fourth"
        ));

        expected.add(queryLog(
                localExecution, null,
                LogLevel.DEBUG, QUERY_TIME.plusSeconds(2),
                "Fifth"
        ));

        queryLog(
                distributedExecution,
                distributedAttempt,
                LogLevel.INFO,
                QUERY_TIME,
                "Unrelated"
        );

        var first = logQueries.query(
                localExecution,
                filter(0, 2, null, null, null, null)
        );

        var second = logQueries.query(
                localExecution,
                filter(1, 2, null, null, null, null)
        );

        var third = logQueries.query(
                localExecution,
                filter(2, 2, null, null, null, null)
        );

        assertEquals(
                expected.subList(0, 2),
                first.content().stream()
                        .map(entry -> entry.logId())
                        .toList()
        );

        assertEquals(
                expected.subList(2, 4),
                second.content().stream()
                        .map(entry -> entry.logId())
                        .toList()
        );

        assertEquals(
                expected.subList(4, 5),
                third.content().stream()
                        .map(entry -> entry.logId())
                        .toList()
        );

        assertTrue(first.hasNext());
        assertFalse(first.hasPrevious());

        assertTrue(second.hasNext());
        assertTrue(second.hasPrevious());

        assertFalse(third.hasNext());
        assertTrue(third.hasPrevious());

        assertEquals(2, third.page());
        assertEquals(2, third.size());

        assertThrows(
                UnsupportedOperationException.class,
                () -> first.content().clear()
        );
    }

    @Test
    void shouldFilterExactSeverityWithinRequestedExecution() {

        for (var level : LogLevel.values()) {

            queryLog(
                    localExecution,
                    null,
                    level,
                    QUERY_TIME,
                    "Local diagnostic"
            );
        }

        queryLog(
                distributedExecution,
                distributedAttempt,
                LogLevel.WARN,
                QUERY_TIME,
                "Distributed diagnostic"
        );

        for (var level : LogLevel.values()) {

            var result = logQueries.query(
                    localExecution,
                    filter(0, 10, level, null, null, null)
            );

            assertEquals(1, result.content().size());

            assertEquals(
                    level,
                    result.content().getFirst().level()
            );

            assertFalse(result.hasNext());
        }
    }

    @Test
    void shouldRestrictAttemptFilteringToRequestedExecution() {

        UUID distributedLog = queryLog(
                distributedExecution,
                distributedAttempt,
                LogLevel.INFO,
                QUERY_TIME,
                "Distributed attempt"
        );

        queryLog(
                localExecution,
                null,
                LogLevel.INFO,
                QUERY_TIME,
                "Local attempt"
        );

        var matching = logQueries.query(
                distributedExecution,

                filter(
                        0, 10, null,
                        distributedAttempt, null, null
                )
        );

        assertEquals(1, matching.content().size());

        var entry = matching.content().getFirst();

        assertEquals(distributedLog, entry.logId());

        assertEquals(
                Long.valueOf(distributedAttempt),
                entry.attemptId()
        );

        assertEquals(
                publicExecutionId(distributedExecution),
                entry.correlationId()
        );

        var unrelated = logQueries.query(
                localExecution,

                filter(
                        0, 10, null,
                        distributedAttempt, null, null
                )
        );

        assertTrue(unrelated.content().isEmpty());

        var local = logQueries.query(
                localExecution,
                filter(0, 10, null, null, null, null)
        );

        assertEquals(1, local.content().size());

        assertNull(local.content().getFirst().attemptId());
    }

    @Test
    void shouldApplyInclusiveStartAndExclusiveEndTimestamps() {

        queryLog(
                localExecution, null, LogLevel.INFO,
                QUERY_TIME.minusNanos(1000),
                "Before interval"
        );

        UUID start = queryLog(
                localExecution, null, LogLevel.INFO,
                QUERY_TIME,
                "Start"
        );

        UUID inside = queryLog(
                localExecution, null, LogLevel.INFO,
                QUERY_TIME.plusSeconds(1),
                "Inside"
        );

        queryLog(
                localExecution, null, LogLevel.INFO,
                QUERY_TIME.plusSeconds(2),
                "End boundary"
        );

        var result = logQueries.query(
                localExecution,

                filter(
                        0, 10, null, null,
                        QUERY_TIME,
                        QUERY_TIME.plusSeconds(2)
                )
        );

        assertEquals(

                List.of(start, inside),

                result.content().stream()
                        .map(entry -> entry.logId())
                        .toList()
        );

        assertEquals(
                QUERY_TIME,
                result.content().getFirst().loggedAt()
        );
    }

    @Test
    void shouldCombineAttemptSeverityAndTimestampFilters() {

        UUID matching = queryLog(
                distributedExecution,
                distributedAttempt,
                LogLevel.WARN,
                QUERY_TIME,
                "Matching diagnostic"
        );

        queryLog(
                distributedExecution,
                distributedAttempt,
                LogLevel.INFO,
                QUERY_TIME,
                "Different severity"
        );

        queryLog(
                distributedExecution,
                distributedAttempt,
                LogLevel.WARN,
                QUERY_TIME.plusSeconds(3),
                "Outside time interval"
        );

        queryLog(
                localExecution,
                null,
                LogLevel.WARN,
                QUERY_TIME,
                "Different execution"
        );

        var result = logQueries.query(
                distributedExecution,

                filter(
                        0, 10,
                        LogLevel.WARN,
                        distributedAttempt,
                        QUERY_TIME,
                        QUERY_TIME.plusSeconds(2)
                )
        );

        assertEquals(1, result.content().size());

        assertEquals(
                matching,
                result.content().getFirst().logId()
        );
    }

    @Test
    void shouldReturnEmptySlicesWithoutInventingMoreResults() {

        var empty = logQueries.query(
                localExecution,
                filter(0, 10, null, null, null, null)
        );

        assertTrue(empty.content().isEmpty());
        assertFalse(empty.hasNext());
        assertFalse(empty.hasPrevious());

        queryLog(
                localExecution, null, LogLevel.INFO,
                QUERY_TIME, "Only diagnostic"
        );

        var beyond = logQueries.query(
                localExecution,
                filter(1, 10, null, null, null, null)
        );

        assertTrue(beyond.content().isEmpty());
        assertFalse(beyond.hasNext());
        assertTrue(beyond.hasPrevious());

        assertEquals(1, beyond.page());
        assertEquals(10, beyond.size());
    }

    @Test
    void shouldRejectInvalidLogQueryParameters() {

        var error = com.taskmesh.backend.execution
                .ExecutionApiException.class;

        for (int page : new int[]{-1, 1001}) {

            assertThrows(
                    error,
                    () -> filter(page, 10, null, null, null, null)
            );
        }

        for (int size : new int[]{0, -1, 101}) {

            assertThrows(
                    error,
                    () -> filter(0, size, null, null, null, null)
            );
        }

        assertThrows(
                error,
                () -> filter(0, 10, null, 0L, null, null)
        );

        assertThrows(
                error,
                () -> filter(
                        0, 10, null, null,
                        QUERY_TIME, QUERY_TIME
                )
        );

        assertThrows(
                error,
                () -> filter(
                        0, 10, null, null,
                        QUERY_TIME.plusSeconds(1),
                        QUERY_TIME
                )
        );

        assertThrows(
                error,
                () -> filter(
                        0, 10, null, null,
                        QUERY_TIME.plusNanos(1),
                        null
                )
        );

        assertThrows(
                error,
                () -> filter(
                        0, 10, null, null,
                        Instant.MIN, null
                )
        );

        assertThrows(
                error,
                () -> filter(
                        0, 10, null, null,
                        null, Instant.MAX
                )
        );

        assertThrows(
                error,
                () -> logQueries.query(0L, null)
        );

        assertThrows(
                error,
                () -> logQueries.query(localExecution, null)
        );

        assertDoesNotThrow(
                () -> filter(1000, 100, null, null, null, null)
        );
    }

    @Test
    void shouldSanitizeHistoricalDiagnosticsWithoutMutatingStoredRows() {

        UUID logId = UUID.randomUUID();

        appendService.append(

                new AppendRequest(

                        logId,

                        publicExecutionId(localExecution),

                        null,

                        LogLevel.WARN,

                        "legacy source",

                        "password=private-query-fixture",

                        Map.of(
                                "password",
                                "private-query-fixture",
                                "attemptNumber",
                                1
                        ),

                        publicExecutionId(localExecution),

                        QUERY_TIME
                )
        );

        var before = jdbc.queryForMap(
                """
                SELECT message,
                       source,
                       context::text AS context_json
                FROM execution_logs
                WHERE log_id = ?
                """,
                logId
        );

        var result = logQueries.query(
                localExecution,
                filter(0, 10, null, null, null, null)
        );

        assertEquals(1, result.content().size());

        var entry = result.content().getFirst();

        assertEquals(logId, entry.logId());

        assertEquals("execution", entry.source());

        assertEquals("[REDACTED]", entry.message());

        assertEquals(
                "[REDACTED]",
                entry.context().get("password")
        );

        assertEquals(
                1,
                ((Number) entry.context()
                        .get("attemptNumber"))
                        .intValue()
        );

        assertFalse(
                entry.toString().contains("private-query-fixture")
        );

        assertEquals(

                before,

                jdbc.queryForMap(
                        """
                        SELECT message,
                               source,
                               context::text AS context_json
                        FROM execution_logs
                        WHERE log_id = ?
                        """,
                        logId
                )
        );

        assertEquals(1L, totalLogCount());
    }
}
