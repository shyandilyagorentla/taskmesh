package com.taskmesh.backend.integration;

import com.taskmesh.backend.execution.ExecutionLogService;
import com.taskmesh.backend.execution.ExecutionLogService.AppendRequest;
import com.taskmesh.backend.execution.ExecutionLogService.AppendResult;
import com.taskmesh.backend.execution.ExecutionLogService.AppendException;
import com.taskmesh.backend.execution.ExecutionLogService.FailureReason;

import com.taskmesh.common.domain.LogLevel;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;

import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.time.temporal.ChronoUnit;

import java.util.Map;
import java.util.UUID;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
class ExecutionLogConcurrencyIntegrationTest {

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private ExecutionLogService appendService;

    @Autowired
    private PlatformTransactionManager transactionManager;

    private TransactionTemplate transactions;

    private Long actorId;

    private Long jobId;

    private Fixture firstExecution;

    private Fixture secondExecution;

    private record Fixture(

            long rowId,

            UUID executionId

    ) {}

    private record RaceResult(

            AppendResult first,

            AppendResult second,

            FailureReason rejection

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

        transactions = new TransactionTemplate(
                transactionManager
        );

        transactions.setPropagationBehavior(
                TransactionDefinition
                        .PROPAGATION_REQUIRES_NEW
        );

        transactions.setIsolationLevel(
                TransactionDefinition
                        .ISOLATION_READ_COMMITTED
        );

        transactions.setTimeout(30);

        /*
         * Fixtures must be committed before starting
         * independent worker transactions.
         */
        transactions.executeWithoutResult(
                status -> {

                    actorId = jdbc.queryForObject(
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
                                'Execution Log Concurrency Test',
                                'OPERATOR',
                                true
                            )
                            RETURNING id
                            """,

                            Long.class,

                            UUID.randomUUID()
                                    + "@taskmesh.test"
                    );

                    jobId = jdbc.queryForObject(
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
                                'Execution Log Concurrency Job',
                                'SIMULATION',
                                'ACTIVE',
                                '{"durationMs":500}'::jsonb
                            )
                            RETURNING id
                            """,

                            Long.class,

                            actorId
                    );

                    firstExecution = createExecution();

                    secondExecution = createExecution();
                }
        );
    }

    private Fixture createExecution() {

        UUID executionId = UUID.randomUUID();

        long rowId = jdbc.queryForObject(
                """
                INSERT INTO job_executions (
                    execution_id,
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
                    ?, ?,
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
                    'LOCAL'
                )
                RETURNING id
                """,

                Long.class,

                executionId,

                jobId
        );

        return new Fixture(
                rowId,
                executionId
        );
    }

    @AfterEach
    void cleanup() {

        if (transactions == null) {

            return;
        }

        transactions.executeWithoutResult(
                status -> {

                    deleteFixture(firstExecution);

                    deleteFixture(secondExecution);

                    if (jobId != null) {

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
                }
        );
    }

    private void deleteFixture(Fixture fixture) {

        if (fixture == null) {

            return;
        }

        jdbc.update(
                """
                DELETE FROM execution_logs
                WHERE execution_id = ?
                """,

                fixture.rowId()
        );

        jdbc.update(
                """
                DELETE FROM job_executions
                WHERE id = ?
                """,

                fixture.rowId()
        );
    }

    private AppendRequest request(Fixture fixture) {

        return new AppendRequest(

                UUID.randomUUID(),

                fixture.executionId(),

                null,

                LogLevel.INFO,

                "concurrency-test-handler",

                "Execution progress recorded",

                Map.of("progress", 25),

                UUID.randomUUID(),

                Instant.now()
                        .truncatedTo(ChronoUnit.MICROS)
        );
    }

    private AppendRequest conflict(
            AppendRequest request,
            UUID executionId,
            String message
    ) {

        return new AppendRequest(

                request.logId(),

                executionId,

                request.attemptId(),

                request.level(),

                request.source(),

                message,

                request.context(),

                request.correlationId(),

                request.loggedAt()
        );
    }

    private long count(UUID logId) {

        return jdbc.queryForObject(
                """
                SELECT COUNT(*)
                FROM execution_logs
                WHERE log_id = ?
                """,

                Long.class,

                logId
        );
    }

    private Map<String, Object> executionState(
            Fixture fixture
    ) {

        return jdbc.queryForMap(
                """
                SELECT status,
                       attempt_count,
                       execution_engine,
                       version
                FROM job_executions
                WHERE id = ?
                """,

                fixture.rowId()
        );
    }

    private void assertStored(
            AppendRequest request,
            Fixture fixture
    ) {

        assertEquals(
                1L,
                count(request.logId())
        );

        var stored = jdbc.queryForMap(
                """
                SELECT execution_id,
                       message,
                       log_level,
                       source
                FROM execution_logs
                WHERE log_id = ?
                """,

                request.logId()
        );

        assertEquals(
                fixture.rowId(),

                ((Number) stored.get("execution_id"))
                        .longValue()
        );

        assertEquals(
                request.message(),
                stored.get("message")
        );

        assertEquals(
                request.level().name(),
                stored.get("log_level")
        );

        assertEquals(
                request.source(),
                stored.get("source")
        );
    }

    private void configureTimeouts() {

        jdbc.execute(
                "SET LOCAL lock_timeout = '15s'"
        );

        jdbc.execute(
                "SET LOCAL statement_timeout = '20s'"
        );
    }

    private int backendPid() {

        return jdbc.queryForObject(
                "SELECT pg_backend_pid()",
                Integer.class
        );
    }

    private static void await(
            CountDownLatch latch
    ) {

        try {

            assertTrue(
                    latch.await(
                            20,
                            TimeUnit.SECONDS
                    ),

                    "Transaction release timed out"
            );

        } catch (InterruptedException exception) {

            Thread.currentThread().interrupt();

            throw new IllegalStateException(
                    "Transaction interrupted",
                    exception
            );
        }
    }

    private void awaitBlocked(
            int blocker,
            int blocked
    ) throws InterruptedException {

        long deadline = System.nanoTime()
                + TimeUnit.SECONDS.toNanos(8);

        while (System.nanoTime() < deadline) {

            Boolean waiting = jdbc.queryForObject(
                    """
                    SELECT ? = ANY(
                        pg_blocking_pids(?)
                    )
                    """,

                    Boolean.class,

                    blocker,

                    blocked
            );

            if (Boolean.TRUE.equals(waiting)) {

                return;
            }

            Thread.sleep(25);
        }

        fail(
                "Expected PostgreSQL lock contention "
                        + "was not observed"
        );
    }

    private RaceResult race(
            AppendRequest firstRequest,
            AppendRequest secondRequest,
            boolean rollbackFirst
    ) throws Exception {

        var executor =
                Executors.newFixedThreadPool(2);

        var firstReady =
                new CompletableFuture<Integer>();

        var secondReady =
                new CompletableFuture<Integer>();

        var release = new CountDownLatch(1);

        try {

            var first = executor.submit(
                    () -> transactions.execute(
                            status -> {

                                configureTimeouts();

                                int pid = backendPid();

                                var result =
                                        appendService.append(
                                                firstRequest
                                        );

                                assertFalse(
                                        result.duplicate()
                                );

                                firstReady.complete(pid);

                                await(release);

                                if (rollbackFirst) {

                                    status.setRollbackOnly();
                                }

                                return result;
                            }
                    )
            );

            int firstPid = firstReady.get(
                    10,
                    TimeUnit.SECONDS
            );

            /*
             * An independent connection must not see
             * the uncommitted log.
             */
            assertEquals(
                    0L,
                    count(firstRequest.logId())
            );

            var second = executor.submit(
                    () -> transactions.execute(
                            status -> {

                                configureTimeouts();

                                secondReady.complete(
                                        backendPid()
                                );

                                return appendService.append(
                                        secondRequest
                                );
                            }
                    )
            );

            int secondPid = secondReady.get(
                    10,
                    TimeUnit.SECONDS
            );

            assertNotEquals(
                    firstPid,
                    secondPid
            );

            awaitBlocked(
                    firstPid,
                    secondPid
            );

            release.countDown();

            AppendResult firstResult = first.get(
                    20,
                    TimeUnit.SECONDS
            );

            try {

                AppendResult secondResult =
                        second.get(
                                20,
                                TimeUnit.SECONDS
                        );

                return new RaceResult(

                        firstResult,

                        secondResult,

                        null
                );

            } catch (ExecutionException exception) {

                if (exception.getCause()
                        instanceof AppendException rejected) {

                    return new RaceResult(

                            firstResult,

                            null,

                            rejected.reason()
                    );
                }

                throw exception;
            }

        } finally {

            release.countDown();

            executor.shutdownNow();

            assertTrue(
                    executor.awaitTermination(
                            30,
                            TimeUnit.SECONDS
                    ),

                    "Concurrency test threads did not terminate"
            );
        }
    }

    @Test
    void shouldReadCommittedLogFromIndependentTransaction() {

        var request = request(firstExecution);

        var before = executionState(
                firstExecution
        );

        var appended = appendService.append(
                request
        );

        assertFalse(appended.duplicate());

        transactions.executeWithoutResult(
                status -> assertStored(
                        request,
                        firstExecution
                )
        );

        assertEquals(
                before,
                executionState(firstExecution)
        );
    }

    @Test
    void shouldRollbackLogWithEnclosingTransaction() {

        var request = request(firstExecution);

        var before = executionState(
                firstExecution
        );

        transactions.executeWithoutResult(
                status -> {

                    appendService.append(request);

                    assertEquals(
                            1L,
                            count(request.logId())
                    );

                    status.setRollbackOnly();
                }
        );

        assertEquals(
                0L,
                count(request.logId())
        );

        assertEquals(
                before,
                executionState(firstExecution)
        );

        assertFalse(
                appendService.append(request)
                        .duplicate()
        );

        assertStored(
                request,
                firstExecution
        );
    }

    @Test
    void shouldDeduplicateConcurrentAppendAfterFirstCommit()
            throws Exception {

        var request = request(firstExecution);

        var result = race(
                request,
                request,
                false
        );

        assertNull(result.rejection());

        assertNotNull(result.second());

        assertTrue(
                result.second().duplicate()
        );

        assertEquals(
                result.first().id(),
                result.second().id()
        );

        assertStored(
                request,
                firstExecution
        );
    }

    @Test
    void shouldInsertConcurrentDuplicateAfterFirstRollback()
            throws Exception {

        var request = request(firstExecution);

        var result = race(
                request,
                request,
                true
        );

        assertNull(result.rejection());

        assertNotNull(result.second());

        assertFalse(
                result.second().duplicate()
        );

        assertNotEquals(
                result.first().id(),
                result.second().id()
        );

        assertStored(
                request,
                firstExecution
        );
    }

    @Test
    void shouldRejectConcurrentConflictingAppendAfterFirstCommit()
            throws Exception {

        var original = request(firstExecution);

        var conflicting = conflict(

                original,

                original.executionId(),

                "Different concurrent message"
        );

        var result = race(

                original,

                conflicting,

                false
        );

        assertNull(result.second());

        assertEquals(
                FailureReason.LOG_ID_CONFLICT,
                result.rejection()
        );

        assertStored(
                original,
                firstExecution
        );
    }

    @Test
    void shouldInsertConcurrentConflictingAppendAfterFirstRollback()
            throws Exception {

        var original = request(firstExecution);

        var conflicting = conflict(

                original,

                original.executionId(),

                "Message accepted after rollback"
        );

        var result = race(

                original,

                conflicting,

                true
        );

        assertNull(result.rejection());

        assertNotNull(result.second());

        assertFalse(
                result.second().duplicate()
        );

        assertStored(
                conflicting,
                firstExecution
        );
    }

    @Test
    void shouldRejectConcurrentLogIdentityReuseAcrossExecutions()
            throws Exception {

        var original = request(firstExecution);

        var conflicting = conflict(

                original,

                secondExecution.executionId(),

                original.message()
        );

        var beforeFirst = executionState(
                firstExecution
        );

        var beforeSecond = executionState(
                secondExecution
        );

        var result = race(

                original,

                conflicting,

                false
        );

        assertNull(result.second());

        assertEquals(
                FailureReason.LOG_ID_CONFLICT,
                result.rejection()
        );

        assertStored(
                original,
                firstExecution
        );

        assertEquals(
                0L,

                jdbc.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM execution_logs
                        WHERE execution_id = ?
                        """,

                        Long.class,

                        secondExecution.rowId()
                )
        );

        assertEquals(
                beforeFirst,
                executionState(firstExecution)
        );

        assertEquals(
                beforeSecond,
                executionState(secondExecution)
        );
    }

    @Test
    void shouldRollbackEarlierAppendWhenLaterAppendConflicts() {

        var existing = request(firstExecution);

        appendService.append(existing);

        var newLog = request(firstExecution);

        var conflicting = conflict(

                existing,

                existing.executionId(),

                "Conflicting transactional append"
        );

        var failure = assertThrows(
                AppendException.class,

                () -> transactions.executeWithoutResult(
                        status -> {

                            appendService.append(
                                    newLog
                            );

                            assertEquals(
                                    1L,
                                    count(newLog.logId())
                            );

                            appendService.append(
                                    conflicting
                            );
                        }
                )
        );

        assertEquals(
                FailureReason.LOG_ID_CONFLICT,
                failure.reason()
        );

        assertEquals(
                0L,
                count(newLog.logId())
        );

        assertStored(
                existing,
                firstExecution
        );

        assertFalse(
                appendService.append(newLog)
                        .duplicate()
        );

        assertStored(
                newLog,
                firstExecution
        );
    }

    @Autowired
    private com.taskmesh.backend.execution
            .ExecutionLogQueryService durabilityQueries;

    @Autowired
    private com.taskmesh.backend.execution
            .LocalExecutionLogRecorder localRecorder;

    private com.taskmesh.backend.execution
            .ExecutionLogQueryService.LogSlice readDiagnostics(
                    Fixture fixture
            ) {

        return durabilityQueries.query(

                fixture.rowId(),

                new com.taskmesh.backend.execution
                        .ExecutionLogQueryService.Filter(
                        0, 100, null, null, null, null
                )
        );
    }

    private java.util.Set<UUID> diagnosticIds(Fixture fixture) {

        return readDiagnostics(fixture)
                .content()
                .stream()
                .map(entry -> entry.logId())
                .collect(
                        java.util.stream.Collectors.toSet()
                );
    }

    private com.taskmesh.backend.execution
            .ExecutionLifecycleService.ClaimedExecution localClaim(

                    Fixture fixture,

                    UUID executionId

            ) {

        return new com.taskmesh.backend.execution
                .ExecutionLifecycleService.ClaimedExecution(

                fixture.rowId(),

                executionId,

                jobId,

                com.taskmesh.common.domain.JobType.SIMULATION,

                com.taskmesh.common.domain.JobPriority.NORMAL,

                Map.of(),

                300,

                1,

                3,

                10,

                Instant.now().truncatedTo(
                        ChronoUnit.MICROS
                ),

                0L
        );
    }

    @Test
    void shouldExposeBothDiagnosticsOnlyAfterOuterTransactionCommits() {

        var first = request(firstExecution);

        var second = request(firstExecution);

        var before = executionState(firstExecution);

        var expected = java.util.Set.of(
                first.logId(),
                second.logId()
        );

        transactions.executeWithoutResult(writer -> {

            configureTimeouts();

            int writerPid = backendPid();

            appendService.append(first);

            appendService.append(second);

            assertEquals(
                    expected,
                    diagnosticIds(firstExecution)
            );

            /*
             * REQUIRES_NEW suspends the write
             * transaction and acquires a separate
             * physical database connection.
             */
            transactions.executeWithoutResult(reader -> {

                configureTimeouts();

                assertNotEquals(
                        writerPid,
                        backendPid()
                );

                assertEquals(
                        0L,
                        count(first.logId())
                );

                assertEquals(
                        0L,
                        count(second.logId())
                );

                assertTrue(
                        readDiagnostics(firstExecution)
                                .content().isEmpty()
                );

                assertTrue(
                        readDiagnostics(secondExecution)
                                .content().isEmpty()
                );
            });

            assertEquals(
                    writerPid,
                    backendPid()
            );

            assertEquals(
                    expected,
                    diagnosticIds(firstExecution)
            );
        });

        assertEquals(
                expected,
                diagnosticIds(firstExecution)
        );

        assertTrue(
                diagnosticIds(secondExecution).isEmpty()
        );

        assertEquals(
                before,
                executionState(firstExecution)
        );

        assertStored(first, firstExecution);
        assertStored(second, firstExecution);
    }

    @Test
    void shouldKeepRolledBackDiagnosticPairInvisibleAndAllowRetry() {

        var first = request(firstExecution);

        var second = request(firstExecution);

        var expected = java.util.Set.of(
                first.logId(),
                second.logId()
        );

        var before = executionState(firstExecution);

        transactions.executeWithoutResult(writer -> {

            configureTimeouts();

            int writerPid = backendPid();

            appendService.append(first);
            appendService.append(second);

            assertEquals(
                    expected,
                    diagnosticIds(firstExecution)
            );

            transactions.executeWithoutResult(reader -> {

                assertNotEquals(
                        writerPid,
                        backendPid()
                );

                assertTrue(
                        diagnosticIds(firstExecution)
                                .isEmpty()
                );
            });

            writer.setRollbackOnly();
        });

        assertEquals(0L, count(first.logId()));
        assertEquals(0L, count(second.logId()));

        assertTrue(
                diagnosticIds(firstExecution).isEmpty()
        );

        transactions.executeWithoutResult(status -> {

            assertFalse(
                    appendService.append(first).duplicate()
            );

            assertFalse(
                    appendService.append(second).duplicate()
            );
        });

        assertEquals(
                expected,
                diagnosticIds(firstExecution)
        );

        assertEquals(
                before,
                executionState(firstExecution)
        );
    }

    @Test
    void shouldPreserveIndependentLocalDiagnosticCommitAfterOuterRollback() {

        /*
         * The local claim fixture is already committed.
         * The outer transaction writes to a separate
         * execution, not the recorder's execution.
         */
        var claim = localClaim(
                firstExecution,
                firstExecution.executionId()
        );

        var unrelated = request(secondExecution);

        var firstBefore = executionState(firstExecution);

        var secondBefore = executionState(secondExecution);

        var committedId = transactions.execute(outer -> {

            configureTimeouts();

            appendService.append(unrelated);

            var recorded = localRecorder.recordStarted(
                    claim
            );

            assertFalse(recorded.duplicate());

            transactions.executeWithoutResult(reader -> {

                assertEquals(
                        1L,
                        count(recorded.logId())
                );

                assertEquals(
                        0L,
                        count(unrelated.logId())
                );

                assertEquals(
                        java.util.Set.of(recorded.logId()),
                        diagnosticIds(firstExecution)
                );

                assertTrue(
                        diagnosticIds(secondExecution)
                                .isEmpty()
                );
            });

            outer.setRollbackOnly();

            return recorded.logId();
        });

        assertNotNull(committedId);

        assertEquals(
                1L,
                count(committedId)
        );

        assertEquals(
                0L,
                count(unrelated.logId())
        );

        var logs = readDiagnostics(firstExecution)
                .content();

        assertEquals(1, logs.size());

        var entry = logs.getFirst();

        assertEquals(committedId, entry.logId());

        assertEquals(
                firstExecution.executionId(),
                entry.correlationId()
        );

        assertEquals(
                "ATTEMPT_STARTED",
                entry.context().get("event")
        );

        assertEquals(
                firstBefore,
                executionState(firstExecution)
        );

        assertEquals(
                secondBefore,
                executionState(secondExecution)
        );
    }

    @Test
    void shouldIsolateLocalRecorderFailureFromEnclosingTransaction() {

        /*
         * Use a nonexistent public execution identity
         * to trigger a real persistence rejection.
         */
        UUID nonexistent = UUID.randomUUID();

        var invalidClaim = localClaim(
                firstExecution,
                nonexistent
        );

        var unrelated = request(secondExecution);

        var beforeFirst = executionState(firstExecution);

        var beforeSecond = executionState(secondExecution);

        transactions.executeWithoutResult(outer -> {

            configureTimeouts();

            appendService.append(unrelated);

            var failure = assertThrows(
                    AppendException.class,

                    () -> localRecorder.recordStarted(
                            invalidClaim
                    )
            );

            assertEquals(
                    FailureReason.EXECUTION_NOT_FOUND,
                    failure.reason()
            );

            /*
             * A failure inside the recorder's
             * REQUIRES_NEW transaction must not mark
             * the outer transaction rollback-only.
             */
            assertFalse(outer.isRollbackOnly());

            assertEquals(
                    1L,
                    count(unrelated.logId())
            );
        });

        assertStored(
                unrelated,
                secondExecution
        );

        assertTrue(
                diagnosticIds(firstExecution).isEmpty()
        );

        assertEquals(
                beforeFirst,
                executionState(firstExecution)
        );

        assertEquals(
                beforeSecond,
                executionState(secondExecution)
        );
    }

    @Autowired
    private com.taskmesh.backend.execution
            .ExecutionLogReadService authorizedDiagnostics;

    private TransactionTemplate diagnosticSnapshotTransaction() {

        var snapshot = new TransactionTemplate(
                transactionManager
        );

        snapshot.setPropagationBehavior(
                TransactionDefinition.PROPAGATION_REQUIRES_NEW
        );

        snapshot.setIsolationLevel(
                TransactionDefinition.ISOLATION_REPEATABLE_READ
        );

        snapshot.setReadOnly(true);

        snapshot.setTimeout(30);

        return snapshot;
    }

    private void assertDiagnosticSnapshotTransaction() {

        assertEquals(
                "repeatable read",
                jdbc.queryForObject(
                        "SHOW transaction_isolation",
                        String.class
                )
        );

        assertTrue(
                org.springframework.transaction.support
                        .TransactionSynchronizationManager
                        .isCurrentTransactionReadOnly()
        );
    }

    /*
     * Establish a controlled authenticated principal.
     *
     * This intentionally tests service-level access
     * revalidation without issuing a replacement JWT
     * after a role or account status change.
     */
    private void asDiagnosticActor(

            long userId,

            String role,

            Runnable operation

    ) {

        var previous = org.springframework.security.core
                .context.SecurityContextHolder.getContext();

        var jwt = org.springframework.security.oauth2.jwt.Jwt
                .withTokenValue("diagnostic-test-principal")

                .header("alg", "RS256")

                .subject(Long.toString(userId))

                .build();

        var authentication =
                new org.springframework.security.oauth2.server
                        .resource.authentication
                        .JwtAuthenticationToken(

                        jwt,

                        java.util.List.of(
                                new org.springframework.security.core
                                        .authority.SimpleGrantedAuthority(
                                        "ROLE_" + role
                                )
                        )
                );

        var context = org.springframework.security.core
                .context.SecurityContextHolder
                .createEmptyContext();

        context.setAuthentication(authentication);

        org.springframework.security.core.context
                .SecurityContextHolder.setContext(context);

        try {

            operation.run();

        } finally {

            org.springframework.security.core.context
                    .SecurityContextHolder.setContext(previous);
        }
    }

    private java.util.Set<UUID> authorizedDiagnosticIds(
            Fixture fixture
    ) {

        return authorizedDiagnostics.read(

                        fixture.executionId(),

                        new com.taskmesh.backend.execution
                                .ExecutionLogQueryService.Filter(
                                0, 100,
                                null, null,
                                null, null
                        )
                )

                .content()

                .stream()

                .map(entry -> entry.logId())

                .collect(
                        java.util.stream.Collectors.toSet()
                );
    }

    @Test
    void shouldPreserveAuthorizedReadSnapshotAcrossIndependentLogCommit() {

        var existing = request(firstExecution);

        var later = request(firstExecution);

        var foreign = request(secondExecution);

        appendService.append(existing);

        var beforeFirst = executionState(firstExecution);

        var beforeSecond = executionState(secondExecution);

        asDiagnosticActor(actorId, "OPERATOR", () -> {

            diagnosticSnapshotTransaction()
                    .executeWithoutResult(reader -> {

                assertDiagnosticSnapshotTransaction();

                int readerPid = backendPid();

                assertEquals(

                        java.util.Set.of(existing.logId()),

                        authorizedDiagnosticIds(firstExecution)
                );

                assertTrue(
                        authorizedDiagnosticIds(secondExecution)
                                .isEmpty()
                );

                transactions.executeWithoutResult(writer -> {

                    configureTimeouts();

                    assertNotEquals(
                            readerPid,
                            backendPid()
                    );

                    appendService.append(later);

                    appendService.append(foreign);

                    assertEquals(
                            1L,
                            count(later.logId())
                    );

                    assertEquals(
                            1L,
                            count(foreign.logId())
                    );
                });

                assertEquals(
                        readerPid,
                        backendPid()
                );

                /*
                 * Both new records have committed, but
                 * this reader retains its original snapshot.
                 */
                assertEquals(0L, count(later.logId()));

                assertEquals(0L, count(foreign.logId()));

                assertEquals(

                        java.util.Set.of(existing.logId()),

                        authorizedDiagnosticIds(firstExecution)
                );

                assertTrue(
                        authorizedDiagnosticIds(secondExecution)
                                .isEmpty()
                );
            });

            /*
             * A new authorized read transaction sees
             * the newly committed records.
             */
            assertEquals(

                    java.util.Set.of(
                            existing.logId(),
                            later.logId()
                    ),

                    authorizedDiagnosticIds(firstExecution)
            );

            assertEquals(

                    java.util.Set.of(foreign.logId()),

                    authorizedDiagnosticIds(secondExecution)
            );
        });

        assertEquals(
                beforeFirst,
                executionState(firstExecution)
        );

        assertEquals(
                beforeSecond,
                executionState(secondExecution)
        );
    }

    @Test
    void shouldIsolateConcurrentDiagnosticWritersAndAuthorizedReaders()
            throws Exception {

        var first = request(firstExecution);

        var second = request(secondExecution);

        var beforeFirst = executionState(firstExecution);

        var beforeSecond = executionState(secondExecution);

        var firstReady = new CompletableFuture<Integer>();

        var secondReady = new CompletableFuture<Integer>();

        var releaseFirst = new CountDownLatch(1);

        var releaseSecond = new CountDownLatch(1);

        var executor = Executors.newFixedThreadPool(2);

        try {

            var firstWriter = executor.submit(
                    () -> transactions.execute(status -> {

                        configureTimeouts();

                        assertFalse(
                                appendService.append(first)
                                        .duplicate()
                        );

                        firstReady.complete(backendPid());

                        await(releaseFirst);

                        return true;
                    })
            );

            var secondWriter = executor.submit(
                    () -> transactions.execute(status -> {

                        configureTimeouts();

                        assertFalse(
                                appendService.append(second)
                                        .duplicate()
                        );

                        secondReady.complete(backendPid());

                        await(releaseSecond);

                        return true;
                    })
            );

            int firstPid = firstReady.get(
                    10, TimeUnit.SECONDS
            );

            int secondPid = secondReady.get(
                    10, TimeUnit.SECONDS
            );

            assertNotEquals(firstPid, secondPid);

            /*
             * Two independent write transactions are
             * open, with neither diagnostic committed.
             */
            asDiagnosticActor(actorId, "OPERATOR", () -> {

                assertTrue(
                        authorizedDiagnosticIds(firstExecution)
                                .isEmpty()
                );

                assertTrue(
                        authorizedDiagnosticIds(secondExecution)
                                .isEmpty()
                );
            });

            releaseFirst.countDown();

            assertTrue(
                    firstWriter.get(
                            10, TimeUnit.SECONDS
                    )
            );

            /*
             * First execution is committed while the
             * second execution remains uncommitted.
             */
            asDiagnosticActor(actorId, "OPERATOR", () -> {

                assertEquals(

                        java.util.Set.of(first.logId()),

                        authorizedDiagnosticIds(firstExecution)
                );

                assertTrue(
                        authorizedDiagnosticIds(secondExecution)
                                .isEmpty()
                );
            });

            releaseSecond.countDown();

            assertTrue(
                    secondWriter.get(
                            10, TimeUnit.SECONDS
                    )
            );

            asDiagnosticActor(actorId, "OPERATOR", () -> {

                assertEquals(

                        java.util.Set.of(first.logId()),

                        authorizedDiagnosticIds(firstExecution)
                );

                assertEquals(

                        java.util.Set.of(second.logId()),

                        authorizedDiagnosticIds(secondExecution)
                );
            });

        } finally {

            releaseFirst.countDown();

            releaseSecond.countDown();

            executor.shutdownNow();

            assertTrue(
                    executor.awaitTermination(
                            30, TimeUnit.SECONDS
                    )
            );
        }

        assertStored(first, firstExecution);

        assertStored(second, secondExecution);

        assertEquals(
                beforeFirst,
                executionState(firstExecution)
        );

        assertEquals(
                beforeSecond,
                executionState(secondExecution)
        );
    }

    @Test
    void shouldRevokeForeignLogAccessInNewSnapshotAfterAdministratorDowngrade() {

        var existing = request(firstExecution);

        appendService.append(existing);

        long administratorId = transactions.execute(status ->

                jdbc.queryForObject(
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
                            'Execution Log Concurrency Test',
                            'ADMIN',
                            true
                        )
                        RETURNING id
                        """,

                        Long.class,

                        UUID.randomUUID()
                                + "@taskmesh.test"
                )
        );

        try {

            asDiagnosticActor(
                    administratorId,
                    "ADMIN",
                    () -> {

                diagnosticSnapshotTransaction()
                        .executeWithoutResult(reader -> {

                    assertDiagnosticSnapshotTransaction();

                    int readerPid = backendPid();

                    assertEquals(

                            java.util.Set.of(existing.logId()),

                            authorizedDiagnosticIds(firstExecution)
                    );

                    transactions.executeWithoutResult(writer -> {

                        configureTimeouts();

                        assertNotEquals(
                                readerPid,
                                backendPid()
                        );

                        assertEquals(

                                1,

                                jdbc.update(
                                        """
                                        UPDATE app_users
                                        SET role = 'VIEWER',
                                            version = version + 1
                                        WHERE id = ?
                                        """,
                                        administratorId
                                )
                        );
                    });

                    /*
                     * The in-flight reader retains its
                     * original account and data snapshot.
                     */
                    assertEquals(

                            "ADMIN",

                            jdbc.queryForObject(
                                    """
                                    SELECT role
                                    FROM app_users
                                    WHERE id = ?
                                    """,
                                    String.class,
                                    administratorId
                            )
                    );

                    assertEquals(

                            java.util.Set.of(existing.logId()),

                            authorizedDiagnosticIds(firstExecution)
                    );
                });

                assertEquals(

                        "VIEWER",

                        jdbc.queryForObject(
                                """
                                SELECT role
                                FROM app_users
                                WHERE id = ?
                                """,
                                String.class,
                                administratorId
                        )
                );

                /*
                 * The security principal still carries
                 * ROLE_ADMIN. The new service transaction
                 * must use the current database role.
                 */
                var rejection = assertThrows(

                        com.taskmesh.backend.execution
                                .ExecutionApiException.class,

                        () -> authorizedDiagnosticIds(
                                firstExecution
                        )
                );

                assertEquals(

                        "EXECUTION_NOT_FOUND",

                        rejection.getErrorCode()
                );
            });

            assertStored(existing, firstExecution);

        } finally {

            transactions.executeWithoutResult(status -> {

                assertEquals(

                        1,

                        jdbc.update(
                                "DELETE FROM app_users WHERE id = ?",
                                administratorId
                        )
                );
            });
        }
    }

    @Test
    void shouldRejectNewAuthorizedReadAfterAccountDisabledDuringSnapshot() {

        var existing = request(firstExecution);

        appendService.append(existing);

        var before = executionState(firstExecution);

        asDiagnosticActor(actorId, "OPERATOR", () -> {

            diagnosticSnapshotTransaction()
                    .executeWithoutResult(reader -> {

                assertDiagnosticSnapshotTransaction();

                int readerPid = backendPid();

                assertEquals(

                        java.util.Set.of(existing.logId()),

                        authorizedDiagnosticIds(firstExecution)
                );

                transactions.executeWithoutResult(writer -> {

                    configureTimeouts();

                    assertNotEquals(
                            readerPid,
                            backendPid()
                    );

                    assertEquals(

                            1,

                            jdbc.update(
                                    """
                                    UPDATE app_users
                                    SET enabled = false,
                                        version = version + 1
                                    WHERE id = ?
                                    """,
                                    actorId
                            )
                    );
                });

                assertEquals(

                        Boolean.TRUE,

                        jdbc.queryForObject(
                                """
                                SELECT enabled
                                FROM app_users
                                WHERE id = ?
                                """,

                                Boolean.class,

                                actorId
                        )
                );

                assertEquals(

                        java.util.Set.of(existing.logId()),

                        authorizedDiagnosticIds(firstExecution)
                );
            });

            assertEquals(

                    Boolean.FALSE,

                    jdbc.queryForObject(
                            """
                            SELECT enabled
                            FROM app_users
                            WHERE id = ?
                            """,

                            Boolean.class,

                            actorId
                    )
            );

            var rejection = assertThrows(

                    com.taskmesh.backend.execution
                            .ExecutionApiException.class,

                    () -> authorizedDiagnosticIds(
                            firstExecution
                    )
            );

            assertEquals(

                    "EXECUTION_ACCESS_DENIED",

                    rejection.getErrorCode()
            );
        });

        assertStored(existing, firstExecution);

        assertEquals(
                before,
                executionState(firstExecution)
        );
    }
}
