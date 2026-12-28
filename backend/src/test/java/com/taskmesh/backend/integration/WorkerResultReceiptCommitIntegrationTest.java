package com.taskmesh.backend.integration;

import org.junit.jupiter.api.AfterEach;

import com.taskmesh.common.execution.WorkerExecutionLogReceipt;
import com.taskmesh.common.execution.WorkerExecutionLogReceipt.Disposition;
import com.taskmesh.common.execution.WorkerExecutionLogReceipt.Event;

import com.taskmesh.backend.execution.WorkerExecutionLogReceiptService;
import com.taskmesh.backend.execution.WorkerExecutionLogReceiptService.ReceiptException;
import com.taskmesh.backend.execution.WorkerExecutionLogReceiptService.FailureReason;

import org.springframework.dao.DataIntegrityViolationException;

import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.ArrayList;
import java.util.List;

import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import com.taskmesh.backend.execution.WorkerResultReceiptService;
import com.taskmesh.common.execution.HandlerExecutionOutcome;
import com.taskmesh.common.execution.JobHandlerResult;
import com.taskmesh.common.execution.JobHandlerException;
import com.taskmesh.common.execution.WorkerExecutionResult;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.OffsetDateTime;

import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

import static com.taskmesh.backend.execution.WorkerResultReceiptService.Disposition.*;

import com.taskmesh.backend.execution.WorkerResultReceiptService.ReceiptConflictException;
import com.taskmesh.backend.execution.WorkerResultReceiptService.OwnershipRejectedException;

@SpringBootTest
@ActiveProfiles("test")
class WorkerResultReceiptCommitIntegrationTest {

    @Autowired
    private WorkerResultReceiptService service;

    @Autowired
    private JdbcTemplate jdbc;

    private record Fixture(
            UUID assignmentId,
            long attemptId,
            long executionRowId,
            long workerRegistryId,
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

    private Fixture fixture() {

        UUID suffix = UUID.randomUUID();

        UUID instanceId = UUID.randomUUID();

        UUID assignmentId = UUID.randomUUID();

        String workerId = "result-schema-" + suffix;

        Long userId = jdbc.queryForObject(
                """
                INSERT INTO app_users (
                    email,
                    full_name,
                    password_hash,
                    role,
                    enabled
                )
                VALUES (?, ?, ?, 'OPERATOR', false)
                RETURNING id
                """,
                Long.class,
                suffix + "@taskmesh-test.invalid",
                "Result Schema Test",
                "$2a$12$" + "a".repeat(53)
        );

        Long jobId = jdbc.queryForObject(
                """
                INSERT INTO jobs (
                    created_by,
                    name,
                    job_type,
                    status,
                    priority,
                    payload
                )
                VALUES (
                    ?, ?,
                    'SIMULATION',
                    'ACTIVE',
                    'NORMAL',
                    '{"durationMs":500}'::jsonb
                )
                RETURNING id
                """,
                Long.class,
                userId,
                "Result Schema " + suffix
        );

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
                    heartbeat_interval_seconds,
                    supported_job_types,
                    metadata
                )
                VALUES (
                    ?, ?, ?,
                    'REGISTERING',
                    'test',
                    2,
                    0,
                    10,
                    '["SIMULATION"]'::jsonb,
                    '{}'::jsonb
                )
                RETURNING id
                """,
                Long.class,
                workerId,
                instanceId,
                "Result Schema Worker"
        );

        Long executionRowId = jdbc.queryForObject(
                """
                INSERT INTO job_executions (
                    job_id,
                    triggered_by,
                    trigger_type,
                    status,
                    job_type,
                    priority,
                    payload,
                    timeout_seconds,
                    max_retries,
                    retry_delay_seconds,
                    scheduled_at,
                    available_at,
                    queued_at,
                    started_at,
                    attempt_count,
                    version
                )
                VALUES (
                    ?, ?,
                    'MANUAL',
                    'RUNNING',
                    'SIMULATION',
                    'NORMAL',
                    '{"durationMs":500}'::jsonb,
                    300,
                    3,
                    10,
                    CURRENT_TIMESTAMP,
                    CURRENT_TIMESTAMP,
                    CURRENT_TIMESTAMP,
                    CURRENT_TIMESTAMP,
                    1,
                    4
                )
                RETURNING id
                """,
                Long.class,
                jobId,
                userId
        );

        UUID executionId = jdbc.queryForObject(
                """
                SELECT execution_id
                FROM job_executions
                WHERE id = ?
                """,
                UUID.class,
                executionRowId
        );

        jdbc.update(
                """
                INSERT INTO worker_assignment_inbox (
                    event_id,
                    execution_id,
                    job_id,
                    worker_id,
                    worker_instance_id,
                    job_type,
                    expected_execution_version,
                    correlation_id,
                    occurred_at,
                    kafka_partition,
                    kafka_offset
                )
                VALUES (
                    ?, ?, ?, ?, ?,
                    'SIMULATION',
                    3,
                    ?,
                    CURRENT_TIMESTAMP,
                    0,
                    0
                )
                """,
                assignmentId,
                executionId,
                jobId,
                workerId,
                instanceId,
                assignmentId
        );

        Long attemptId = jdbc.queryForObject(
                """
                INSERT INTO execution_attempts (
                    execution_id,
                    worker_id,
                    worker_instance_id,
                    attempt_number,
                    status,
                    fencing_token,
                    started_at
                )
                VALUES (
                    ?, ?, ?,
                    1,
                    'RUNNING',
                    100,
                    CURRENT_TIMESTAMP
                )
                RETURNING id
                """,
                Long.class,
                executionRowId,
                workerRegistryId,
                instanceId
        );

        return new Fixture(
                assignmentId,
                attemptId,
                executionRowId,
                workerRegistryId,
                instanceId
        );
    }

    private Fixture ownedFixture() {

        var fixture = fixture();

        jdbc.update(
                """
                UPDATE workers
                SET status = 'BUSY',
                    active_jobs = 1,
                    last_heartbeat_at = CURRENT_TIMESTAMP
                WHERE id = ?
                """,
                fixture.workerRegistryId()
        );

        jdbc.update(
                """
                INSERT INTO execution_leases (
                    execution_id,
                    attempt_id,
                    worker_id,
                    worker_instance_id,
                    fencing_token,
                    acquired_at,
                    renewed_at,
                    expires_at
                )
                VALUES (
                    ?, ?, ?, ?, 100,
                    CURRENT_TIMESTAMP,
                    CURRENT_TIMESTAMP,
                    CURRENT_TIMESTAMP + interval '5 minutes'
                )
                """,
                fixture.executionRowId(),
                fixture.attemptId(),
                fixture.workerRegistryId(),
                fixture.instanceId()
        );

        return fixture;
    }

    private HandlerExecutionOutcome success() {

        return HandlerExecutionOutcome.success(
                JobHandlerResult.success(
                        Map.of("completed", true)
                )
        );
    }

    private WorkerExecutionResult report(
            Fixture fixture
    ) {

        return report(
                fixture,
                UUID.randomUUID(),
                4L,
                100L,
                fixture.instanceId(),
                fixture.assignmentId(),
                success()
        );
    }

    private WorkerExecutionResult report(
            Fixture fixture,
            UUID reportId,
            long version,
            long token,
            UUID instanceId,
            UUID assignmentId,
            HandlerExecutionOutcome outcome
    ) {

        UUID executionId = jdbc.queryForObject(
                """
                SELECT execution_id
                FROM job_executions
                WHERE id = ?
                """,
                UUID.class,
                fixture.executionRowId()
        );

        Long jobId = jdbc.queryForObject(
                """
                SELECT job_id
                FROM job_executions
                WHERE id = ?
                """,
                Long.class,
                fixture.executionRowId()
        );

        String workerId = jdbc.queryForObject(
                """
                SELECT worker_id
                FROM workers
                WHERE id = ?
                """,
                String.class,
                fixture.workerRegistryId()
        );

        OffsetDateTime startedAt = jdbc.query(
                """
                SELECT started_at
                FROM execution_attempts
                WHERE id = ?
                """,
                (rs, rowNum) -> rs.getObject(
                        "started_at",
                        OffsetDateTime.class
                ),
                fixture.attemptId()
        ).getFirst();

        Instant started = startedAt.toInstant();

        return new WorkerExecutionResult(
                reportId,
                assignmentId,
                executionId,
                jobId,
                fixture.attemptId(),
                1,
                workerId,
                instanceId,
                token,
                version,
                started,
                started,
                outcome
        );
    }

    private int receiptCount(Fixture fixture) {

        return jdbc.queryForObject(
                """
                SELECT count(*)::integer
                FROM worker_result_inbox
                WHERE attempt_id = ?
                """,
                Integer.class,
                fixture.attemptId()
        );
    }

    private void revokeLease(Fixture fixture) {

        jdbc.update(
                """
                UPDATE execution_leases
                SET status = 'REVOKED',
                    released_at = CURRENT_TIMESTAMP,
                    release_reason = 'Controlled test revocation'
                WHERE attempt_id = ?
                """,
                fixture.attemptId()
        );
    }

    @Autowired
    private PlatformTransactionManager transactionManager;

    @Autowired
    private WorkerResultReceiptService committedReceiptService;

    private Fixture committedFixture;

    private TransactionTemplate transaction() {

        var template = new TransactionTemplate(
                transactionManager
        );

        template.setTimeout(20);

        return template;
    }

    private Fixture createCommittedFixture() {

        // Never create committed test fixtures in
        // the development or production database.
        assertEquals(
                "taskmesh_test",
                jdbc.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );

        assertFalse(
                TransactionSynchronizationManager
                        .isActualTransactionActive()
        );

        committedFixture = transaction().execute(
                status -> ownedFixture()
        );

        assertNotNull(committedFixture);

        return committedFixture;
    }

    @AfterEach
    void removeCommittedFixture() {

        if (committedFixture == null) {

            return;
        }

        assertEquals(
                "taskmesh_test",
                jdbc.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );

        var fixture = committedFixture;

        transaction().executeWithoutResult(status -> {

            Long jobId = jdbc.queryForObject(
                    """
                    SELECT job_id
                    FROM job_executions
                    WHERE id = ?
                    """,
                    Long.class,
                    fixture.executionRowId()
            );

            Long userId = jdbc.queryForObject(
                    """
                    SELECT created_by
                    FROM jobs
                    WHERE id = ?
                    """,
                    Long.class,
                    jobId
            );

            jdbc.update(
                    """
                    DELETE FROM execution_logs
                    WHERE execution_id = ?
                      AND attempt_id = ?
                    """,
                    fixture.executionRowId(),
                    fixture.attemptId()
            );

            jdbc.update(
                    """
                    DELETE FROM worker_result_inbox
                    WHERE attempt_id = ?
                    """,
                    fixture.attemptId()
            );

            jdbc.update(
                    """
                    DELETE FROM execution_leases
                    WHERE attempt_id = ?
                    """,
                    fixture.attemptId()
            );

            jdbc.update(
                    """
                    DELETE FROM execution_attempts
                    WHERE id = ?
                    """,
                    fixture.attemptId()
            );

            jdbc.update(
                    """
                    DELETE FROM worker_assignment_inbox
                    WHERE event_id = ?
                    """,
                    fixture.assignmentId()
            );

            jdbc.update(
                    """
                    DELETE FROM job_executions
                    WHERE id = ?
                    """,
                    fixture.executionRowId()
            );

            jdbc.update(
                    """
                    DELETE FROM workers
                    WHERE id = ?
                    """,
                    fixture.workerRegistryId()
            );

            jdbc.update(
                    "DELETE FROM jobs WHERE id = ?",
                    jobId
            );

            jdbc.update(
                    "DELETE FROM app_users WHERE id = ?",
                    userId
            );
        });

        committedFixture = null;
    }

    private <T> List<T> concurrently(
            List<Callable<T>> operations
    ) throws Exception {

        var ready = new CountDownLatch(
                operations.size()
        );

        var start = new CountDownLatch(1);

        var executor =
                Executors.newVirtualThreadPerTaskExecutor();

        try {

            var futures = operations.stream()
                    .map(operation ->
                            executor.submit(() -> {

                                ready.countDown();

                                if (!start.await(
                                        5,
                                        TimeUnit.SECONDS
                                )) {

                                    throw new IllegalStateException(
                                            "Concurrent test start timed out"
                                    );
                                }

                                assertFalse(
                                        TransactionSynchronizationManager
                                                .isActualTransactionActive()
                                );

                                return operation.call();
                            })
                    )
                    .toList();

            assertTrue(
                    ready.await(
                            5,
                            TimeUnit.SECONDS
                    )
            );

            start.countDown();

            List<T> results = new ArrayList<>();

            for (var future : futures) {

                results.add(
                        future.get(
                                20,
                                TimeUnit.SECONDS
                        )
                );
            }

            return results;

        } finally {

            start.countDown();

            executor.shutdownNow();

            assertTrue(
                    executor.awaitTermination(
                            10,
                            TimeUnit.SECONDS
                    )
            );
        }
    }

    @Test
    void shouldCommitReceiptBeforeReturningFromService()
            throws Exception {

        var fixture = createCommittedFixture();

        var report = report(fixture);

        assertFalse(
                TransactionSynchronizationManager
                        .isActualTransactionActive()
        );

        var disposition = committedReceiptService.receive(
                report.workerId(),
                report
        );

        assertEquals(
                WorkerResultReceiptService
                        .Disposition.DURABLY_RECEIVED,
                disposition
        );

        // Read from a separate thread and connection
        // after the receipt service has returned.
        var observations = concurrently(
                List.<Callable<String>>of(() ->
                        jdbc.queryForObject(
                                """
                                SELECT status
                                FROM worker_result_inbox
                                WHERE report_id = ?
                                """,
                                String.class,
                                report.reportId()
                        )
                )
        );

        assertEquals(
                List.of("PENDING"),
                observations
        );

        assertEquals(
                1,
                receiptCount(fixture)
        );

        assertEquals(
                "RUNNING",
                jdbc.queryForObject(
                        """
                        SELECT status
                        FROM job_executions
                        WHERE id = ?
                        """,
                        String.class,
                        fixture.executionRowId()
                )
        );

        assertEquals(
                "RUNNING",
                jdbc.queryForObject(
                        """
                        SELECT status
                        FROM execution_attempts
                        WHERE id = ?
                        """,
                        String.class,
                        fixture.attemptId()
                )
        );

        assertEquals(
                "ACTIVE",
                jdbc.queryForObject(
                        """
                        SELECT status
                        FROM execution_leases
                        WHERE attempt_id = ?
                        """,
                        String.class,
                        fixture.attemptId()
                )
        );
    }

    @Test
    void shouldAllowRetryAfterReceiptTransactionRollsBack() {

        var fixture = createCommittedFixture();

        var report = report(fixture);

        transaction().executeWithoutResult(status -> {

            assertEquals(
                    WorkerResultReceiptService
                            .Disposition.DURABLY_RECEIVED,

                    committedReceiptService.receive(
                            report.workerId(),
                            report
                    )
            );

            assertEquals(
                    1,
                    receiptCount(fixture)
            );

            status.setRollbackOnly();
        });

        assertEquals(
                0,
                receiptCount(fixture)
        );

        // A rolled-back receipt must not be
        // mistaken for a previously committed report.
        assertEquals(
                WorkerResultReceiptService
                        .Disposition.DURABLY_RECEIVED,

                committedReceiptService.receive(
                        report.workerId(),
                        report
                )
        );

        assertEquals(
                1,
                receiptCount(fixture)
        );

        assertEquals(
                WorkerResultReceiptService
                        .Disposition.DURABLE_DUPLICATE,

                committedReceiptService.receive(
                        report.workerId(),
                        report
                )
        );
    }

    @Test
    void shouldStoreExactlyOneReceiptForEightConcurrentRetries()
            throws Exception {

        var fixture = createCommittedFixture();

        var report = report(fixture);

        List<Callable<
                WorkerResultReceiptService.Disposition
        >> operations = new ArrayList<>();

        for (int i = 0; i < 8; i++) {

            operations.add(() ->
                    committedReceiptService.receive(
                            report.workerId(),
                            report
                    )
            );
        }

        var dispositions = concurrently(operations);

        assertEquals(8, dispositions.size());

        long received = dispositions.stream()
                .filter(disposition ->
                        disposition ==
                                WorkerResultReceiptService
                                        .Disposition.DURABLY_RECEIVED
                )
                .count();

        long duplicates = dispositions.stream()
                .filter(disposition ->
                        disposition ==
                                WorkerResultReceiptService
                                        .Disposition.DURABLE_DUPLICATE
                )
                .count();

        assertEquals(1L, received);

        assertEquals(7L, duplicates);

        assertEquals(
                1,
                receiptCount(fixture)
        );

        assertEquals(
                report.reportId(),
                jdbc.queryForObject(
                        """
                        SELECT report_id
                        FROM worker_result_inbox
                        WHERE attempt_id = ?
                        """,
                        UUID.class,
                        fixture.attemptId()
                )
        );
    }

    @Test
    void shouldRejectConcurrentConflictingReportIdentities()
            throws Exception {

        var fixture = createCommittedFixture();

        var first = report(fixture);

        var second = report(fixture);

        assertNotEquals(
                first.reportId(),
                second.reportId()
        );

        List<Callable<String>> operations =
                List.of(
                        () -> submitOrConflict(first),
                        () -> submitOrConflict(second)
                );

        var outcomes = concurrently(operations);

        assertEquals(
                1L,
                outcomes.stream()
                        .filter(
                                "DURABLY_RECEIVED"::equals
                        )
                        .count()
        );

        assertEquals(
                1L,
                outcomes.stream()
                        .filter("CONFLICT"::equals)
                        .count()
        );

        assertEquals(
                1,
                receiptCount(fixture)
        );

        UUID storedId = jdbc.queryForObject(
                """
                SELECT report_id
                FROM worker_result_inbox
                WHERE attempt_id = ?
                """,
                UUID.class,
                fixture.attemptId()
        );

        var accepted = storedId.equals(
                first.reportId()
        ) ? first : second;

        var rejected = storedId.equals(
                first.reportId()
        ) ? second : first;

        assertEquals(
                "DURABLE_DUPLICATE",
                submitOrConflict(accepted)
        );

        assertEquals(
                "CONFLICT",
                submitOrConflict(rejected)
        );
    }

    private String submitOrConflict(
            WorkerExecutionResult report
    ) {

        try {

            return committedReceiptService.receive(
                    report.workerId(),
                    report
            ).name();

        } catch (
                WorkerResultReceiptService
                        .ReceiptConflictException exception
        ) {

            return "CONFLICT";
        }
    }

    @Test
    void shouldAcknowledgeCommittedDuplicateAfterLeaseRevocation()
            throws Exception {

        var fixture = createCommittedFixture();

        var report = report(fixture);

        assertEquals(
                WorkerResultReceiptService
                        .Disposition.DURABLY_RECEIVED,

                committedReceiptService.receive(
                        report.workerId(),
                        report
                )
        );

        transaction().executeWithoutResult(
                status -> revokeLease(fixture)
        );

        assertEquals(
                "REVOKED",
                jdbc.queryForObject(
                        """
                        SELECT status
                        FROM execution_leases
                        WHERE attempt_id = ?
                        """,
                        String.class,
                        fixture.attemptId()
                )
        );

        var outcomes = concurrently(
                List.<Callable<String>>of(
                        () -> submitOrConflict(report),
                        () -> submitOrConflict(report),
                        () -> submitOrConflict(report)
                )
        );

        assertEquals(
                List.of(
                        "DURABLE_DUPLICATE",
                        "DURABLE_DUPLICATE",
                        "DURABLE_DUPLICATE"
                ),
                outcomes
        );

        assertEquals(
                1,
                receiptCount(fixture)
        );
    }

    @Autowired
    private WorkerExecutionLogReceiptService logReceipts;

    /*
     * Adapt the existing legacy receipt fixture to the
     * distributed ownership metadata expected by logs.
     *
     * These tests verify ingestion against committed
     * receipts. Actual claim-to-log HTTP verification
     * remains a separate integration stage.
     */
    private void bindLogOwnership(Fixture fixture) {

        transaction().executeWithoutResult(status -> {

            jdbc.update(
                    """
                    UPDATE job_executions
                    SET execution_engine = 'DISTRIBUTED'
                    WHERE id = ?
                    """,
                    fixture.executionRowId()
            );

            jdbc.update(
                    """
                    UPDATE execution_attempts
                    SET assignment_event_id = ?
                    WHERE id = ?
                    """,
                    fixture.assignmentId(),
                    fixture.attemptId()
            );
        });
    }

    private WorkerExecutionLogReceipt logRequest(
            WorkerExecutionResult report
    ) {

        return new WorkerExecutionLogReceipt(

                UUID.randomUUID(),

                report.assignmentEventId(),

                report.executionId(),

                report.jobId(),

                report.attemptId(),

                report.attemptNumber(),

                report.workerId(),

                report.workerInstanceId(),

                report.fencingToken(),

                report.executionVersion()
        );
    }

    private WorkerExecutionLogReceipt committedLogRequest(
            Fixture fixture
    ) {

        var report = report(fixture);

        assertEquals(

                WorkerResultReceiptService
                        .Disposition.DURABLY_RECEIVED,

                committedReceiptService.receive(
                        report.workerId(),
                        report
                )
        );

        bindLogOwnership(fixture);

        return logRequest(report);
    }

    private long diagnosticCount(Fixture fixture) {

        return jdbc.queryForObject(
                """
                SELECT COUNT(*)
                FROM execution_logs
                WHERE execution_id = ?
                  AND attempt_id = ?
                """,
                Long.class,
                fixture.executionRowId(),
                fixture.attemptId()
        );
    }

    private Map<String, Object> diagnostic(
            UUID logId
    ) {

        return jdbc.queryForMap(
                """
                SELECT execution_id,
                       attempt_id,
                       correlation_id,
                       log_level,
                       source,
                       message,
                       context::text AS context_json,
                       context->>'event' AS event,
                       context->>'reportedOutcome' AS outcome
                FROM execution_logs
                WHERE log_id = ?
                """,
                logId
        );
    }

    private void assertLogRejection(

            String workerId,

            WorkerExecutionLogReceipt request,

            FailureReason reason

    ) {

        var failure = assertThrows(

                ReceiptException.class,

                () -> logReceipts.receive(
                        workerId,
                        request
                )
        );

        assertEquals(reason, failure.reason());
    }

    @Test
    void shouldPersistCanonicalDiagnosticsForCommittedResultReceipt() {

        var fixture = createCommittedFixture();

        var request = committedLogRequest(fixture);

        var executionBefore = jdbc.queryForMap(
                """
                SELECT status, version, attempt_count
                FROM job_executions
                WHERE id = ?
                """,
                fixture.executionRowId()
        );

        var workerBefore = jdbc.queryForMap(
                """
                SELECT status, version, active_jobs
                FROM workers
                WHERE id = ?
                """,
                fixture.workerRegistryId()
        );

        var ack = logReceipts.receive(
                request.workerId(),
                request
        );

        assertEquals(
                Disposition.DURABLY_RECEIVED,
                ack.disposition()
        );

        assertEquals(request.batchId(), ack.batchId());

        assertEquals(2L, diagnosticCount(fixture));

        var started = diagnostic(
                request.logId(Event.ATTEMPT_STARTED)
        );

        var outcome = diagnostic(
                request.logId(Event.ATTEMPT_OUTCOME_READY)
        );

        assertEquals("ATTEMPT_STARTED", started.get("event"));

        assertEquals(
                "ATTEMPT_OUTCOME_READY",
                outcome.get("event")
        );

        assertEquals("SUCCEEDED", outcome.get("outcome"));

        for (var log : List.of(started, outcome)) {

            assertEquals(
                    fixture.attemptId(),
                    ((Number) log.get("attempt_id")).longValue()
            );

            assertEquals(
                    fixture.executionRowId(),
                    ((Number) log.get("execution_id")).longValue()
            );

            assertEquals(
                    request.executionId(),
                    log.get("correlation_id")
            );

            assertEquals("INFO", log.get("log_level"));

            assertEquals("worker.execution", log.get("source"));

            assertFalse(
                    log.get("context_json").toString()
                            .contains("completed")
            );
        }

        assertEquals(

                executionBefore,

                jdbc.queryForMap(
                        """
                        SELECT status, version, attempt_count
                        FROM job_executions
                        WHERE id = ?
                        """,
                        fixture.executionRowId()
                )
        );

        assertEquals(

                workerBefore,

                jdbc.queryForMap(
                        """
                        SELECT status, version, active_jobs
                        FROM workers
                        WHERE id = ?
                        """,
                        fixture.workerRegistryId()
                )
        );
    }

    @Test
    void shouldDeduplicateDiagnosticsEvenWhenTransportBatchIdChanges() {

        var fixture = createCommittedFixture();

        var first = committedLogRequest(fixture);

        assertEquals(

                Disposition.DURABLY_RECEIVED,

                logReceipts.receive(
                        first.workerId(), first
                ).disposition()
        );

        var retry = new WorkerExecutionLogReceipt(

                UUID.randomUUID(),

                first.assignmentEventId(),

                first.executionId(),

                first.jobId(),

                first.attemptId(),

                first.attemptNumber(),

                first.workerId(),

                first.workerInstanceId(),

                first.fencingToken(),

                first.executionVersion()
        );

        var ack = logReceipts.receive(
                retry.workerId(),
                retry
        );

        assertEquals(
                Disposition.DURABLE_DUPLICATE,
                ack.disposition()
        );

        assertEquals(retry.batchId(), ack.batchId());

        assertEquals(
                first.logId(Event.ATTEMPT_STARTED),
                retry.logId(Event.ATTEMPT_STARTED)
        );

        assertEquals(2L, diagnosticCount(fixture));
    }

    @Test
    void shouldRequireDurableResultBeforeAcceptingDiagnostics() {

        var fixture = createCommittedFixture();

        var report = report(fixture);

        bindLogOwnership(fixture);

        var request = logRequest(report);

        assertLogRejection(

                request.workerId(),

                request,

                FailureReason.RECEIPT_PENDING
        );

        assertEquals(0L, diagnosticCount(fixture));

        assertEquals(0, receiptCount(fixture));
    }

    @Test
    void shouldRejectForeignWorkerInstanceAndFencingIdentity() {

        var fixture = createCommittedFixture();

        var request = committedLogRequest(fixture);

        assertLogRejection(

                "unrelated-worker",

                request,

                FailureReason.OWNERSHIP_REJECTED
        );

        for (long token : new long[]{

                request.fencingToken(),

                request.fencingToken() + 1
        }) {

            var invalid = new WorkerExecutionLogReceipt(

                    UUID.randomUUID(),

                    request.assignmentEventId(),

                    request.executionId(),

                    request.jobId(),

                    request.attemptId(),

                    request.attemptNumber(),

                    request.workerId(),

                    token == request.fencingToken()

                            ? UUID.randomUUID()

                            : request.workerInstanceId(),

                    token,

                    request.executionVersion()
            );

            assertLogRejection(

                    invalid.workerId(),

                    invalid,

                    FailureReason.OWNERSHIP_REJECTED
            );
        }

        var wrongExecution = new WorkerExecutionLogReceipt(

                UUID.randomUUID(),

                request.assignmentEventId(),

                UUID.randomUUID(),

                request.jobId(),

                request.attemptId(),

                request.attemptNumber(),

                request.workerId(),

                request.workerInstanceId(),

                request.fencingToken(),

                request.executionVersion()
        );

        assertLogRejection(

                wrongExecution.workerId(),

                wrongExecution,

                FailureReason.OWNERSHIP_REJECTED
        );

        assertEquals(0L, diagnosticCount(fixture));
    }

    @Test
    void shouldAcceptHistoricalDiagnosticsAfterReceiptApplication() {

        var fixture = createCommittedFixture();

        var request = committedLogRequest(fixture);

        transaction().executeWithoutResult(status -> {

            revokeLease(fixture);

            jdbc.update(
                    """
                    UPDATE worker_result_inbox
                    SET status = 'APPLIED',
                        processed_at = CURRENT_TIMESTAMP,
                        updated_at = CURRENT_TIMESTAMP,
                        version = version + 1
                    WHERE attempt_id = ?
                    """,
                    fixture.attemptId()
            );
        });

        assertEquals(

                Disposition.DURABLY_RECEIVED,

                logReceipts.receive(
                        request.workerId(),
                        request
                ).disposition()
        );

        assertEquals(2L, diagnosticCount(fixture));
    }

    @Test
    void shouldRollbackBothDiagnosticsWhenSecondInsertFails() {

        var fixture = createCommittedFixture();

        var request = committedLogRequest(fixture);

        assertThrows(

                DataIntegrityViolationException.class,

                () -> transaction().executeWithoutResult(
                        status -> {

                            jdbc.execute(
                                    """
                                    ALTER TABLE execution_logs
                                    ADD CONSTRAINT test_worker_log_atomic
                                    CHECK (
                                        log_id <> '%s'::uuid
                                    )
                                    NOT VALID
                                    """.formatted(
                                            request.logId(
                                                    Event.ATTEMPT_OUTCOME_READY
                                            )
                                    )
                            );

                            logReceipts.receive(
                                    request.workerId(),
                                    request
                            );
                        }
                )
        );

        assertEquals(0L, diagnosticCount(fixture));

        assertEquals(

                0L,

                jdbc.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM pg_constraint
                        WHERE conname =
                              'test_worker_log_atomic'
                        """,
                        Long.class
                )
        );

        assertEquals(

                Disposition.DURABLY_RECEIVED,

                logReceipts.receive(
                        request.workerId(),
                        request
                ).disposition()
        );

        assertEquals(2L, diagnosticCount(fixture));
    }

    @Test
    void shouldPersistExactlyTwoDiagnosticsForConcurrentReceipts()
            throws Exception {

        var fixture = createCommittedFixture();

        var request = committedLogRequest(fixture);

        List<Callable<Disposition>> operations =
                new ArrayList<>();

        for (int i = 0; i < 4; i++) {

            operations.add(

                    () -> logReceipts.receive(

                            request.workerId(),

                            request

                    ).disposition()
            );
        }

        var dispositions = concurrently(operations);

        assertEquals(

                1L,

                dispositions.stream()
                        .filter(
                                Disposition.DURABLY_RECEIVED::equals
                        )
                        .count()
        );

        assertEquals(

                3L,

                dispositions.stream()
                        .filter(
                                Disposition.DURABLE_DUPLICATE::equals
                        )
                        .count()
        );

        assertEquals(2L, diagnosticCount(fixture));
    }
}
