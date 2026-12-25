package com.taskmesh.backend.execution;

import com.taskmesh.common.execution.WorkerExecutionResult;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;

import java.util.Objects;
import java.util.UUID;

@Service
public class WorkerResultReceiptService {

    public enum Disposition {

        DURABLY_RECEIVED,
        DURABLE_DUPLICATE
    }

    public static final class ReceiptConflictException
            extends RuntimeException {

        public ReceiptConflictException(String message) {

            super(message);
        }
    }

    public static final class OwnershipRejectedException
            extends RuntimeException {

        public OwnershipRejectedException(String message) {

            super(message);
        }
    }

    private record WorkerIdentity(
            long id,
            UUID instanceId,
            String status
    ) {}

    private record StoredOutcome(
            String status,
            String payload,
            String errorCode,
            String errorMessage
    ) {}

    private final JdbcTemplate jdbc;

    private final JsonMapper jsonMapper;

    private final ExecutionResultValidator resultValidator;

    private final boolean distributedExecutionEnabled;

    public WorkerResultReceiptService(
            JdbcTemplate jdbc,
            JsonMapper jsonMapper,
            ExecutionResultValidator resultValidator,

            @Value("${taskmesh.execution.distributed.enabled:false}")
            boolean distributedExecutionEnabled
    ) {

        this.jdbc = jdbc;

        this.jsonMapper = jsonMapper;

        this.resultValidator = resultValidator;

        this.distributedExecutionEnabled =
                distributedExecutionEnabled;
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public Disposition receive(
            String authenticatedWorkerId,
            WorkerExecutionResult report
    ) {

        Objects.requireNonNull(report);

        if (authenticatedWorkerId == null
                || !authenticatedWorkerId.equals(
                        report.workerId()
                )) {

            throw new SecurityException(
                    "Result worker identity mismatch"
            );
        }

        WorkerIdentity worker =
                lockWorker(authenticatedWorkerId);

        OffsetDateTime startedAt =
                databaseTimestamp(report.startedAt());

        OffsetDateTime finishedAt =
                databaseTimestamp(report.finishedAt());

        StoredOutcome outcome =
                validateOutcome(report);

        // Check durable history before checking the
        // current worker incarnation or lease.
        if (isDuplicate(
                report,
                worker.id(),
                startedAt,
                finishedAt,
                outcome
        )) {

            return Disposition.DURABLE_DUPLICATE;
        }

        validateCurrentWorker(worker, report);

        // Consistent lock order:
        // worker -> parent job -> execution
        // -> attempt -> lease -> assignment.
        requireJob(report.jobId());

        long executionRowId =
                lockExecution(
                        report,
                        startedAt
                );

        requireAttempt(
                worker.id(),
                executionRowId,
                report,
                startedAt
        );

        long leaseId = lockLease(
                worker.id(),
                executionRowId,
                report
        );

        requireAssignment(report);

        requireValidLease(leaseId);

        int inserted = jdbc.update(
                """
                INSERT INTO worker_result_inbox (
                    report_id,
                    assignment_event_id,
                    attempt_id,
                    execution_row_id,
                    worker_registry_id,
                    worker_instance_id,
                    fencing_token,
                    execution_version,
                    started_at,
                    finished_at,
                    reported_status,
                    result_payload,
                    error_code,
                    error_message
                )
                VALUES (
                    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                    CAST(? AS jsonb),
                    ?, ?
                )
                ON CONFLICT DO NOTHING
                """,
                report.reportId(),
                report.assignmentEventId(),
                report.attemptId(),
                executionRowId,
                worker.id(),
                report.workerInstanceId(),
                report.fencingToken(),
                report.executionVersion(),
                startedAt,
                finishedAt,
                outcome.status(),
                outcome.payload(),
                outcome.errorCode(),
                outcome.errorMessage()
        );

        if (inserted == 1) {

            return Disposition.DURABLY_RECEIVED;
        }

        // Resolve a conflicting concurrent insertion
        // without aborting the PostgreSQL transaction.
        if (isDuplicate(
                report,
                worker.id(),
                startedAt,
                finishedAt,
                outcome
        )) {

            return Disposition.DURABLE_DUPLICATE;
        }

        throw new ReceiptConflictException(
                "Conflicting result receipt"
        );
    }

    private WorkerIdentity lockWorker(
            String workerId
    ) {

        var rows = jdbc.query(
                """
                SELECT id, instance_id, status
                FROM workers
                WHERE worker_id = ?
                FOR UPDATE
                """,
                (rs, rowNum) -> new WorkerIdentity(
                        rs.getLong("id"),
                        rs.getObject(
                                "instance_id",
                                UUID.class
                        ),
                        rs.getString("status")
                ),
                workerId
        );

        if (rows.size() != 1) {

            throw new SecurityException(
                    "Unknown result worker"
            );
        }

        return rows.getFirst();
    }

    private void validateCurrentWorker(
            WorkerIdentity worker,
            WorkerExecutionResult report
    ) {

        if (!worker.instanceId().equals(
                report.workerInstanceId()
        )) {

            reject("Worker instance is no longer current");
        }

        switch (worker.status()) {

            case "ONLINE", "BUSY", "DRAINING" -> {
                // Result reporting is permitted.
            }

            default -> reject(
                    "Worker is unavailable for result reporting"
            );
        }
    }

    private void requireJob(long jobId) {

        var rows = jdbc.queryForList(
                """
                SELECT id
                FROM jobs
                WHERE id = ?
                FOR UPDATE
                """,
                Long.class,
                jobId
        );

        if (rows.size() != 1) {

            reject("Execution job is unavailable");
        }
    }

    private long lockExecution(
            WorkerExecutionResult report,
            OffsetDateTime startedAt
    ) {

        var rows = jdbc.queryForList(
                """
                SELECT id
                FROM job_executions
                WHERE execution_id = ?
                  AND job_id = ?
                  AND status IN (
                      'RUNNING',
                      'CANCEL_REQUESTED'
                  )

                  AND (
                      status = 'RUNNING'
                      OR cancellation_requested_at IS NOT NULL
                  )

                  AND version - CASE
                      WHEN status = 'CANCEL_REQUESTED'
                          THEN 1
                      ELSE 0
                  END = ?

                  AND attempt_count = ?
                  AND started_at = ?
                FOR UPDATE
                """,
                Long.class,
                report.executionId(),
                report.jobId(),
                report.executionVersion(),
                report.attemptNumber(),
                startedAt
        );

        if (rows.size() != 1) {

            reject("Execution ownership state does not match");
        }

        return rows.getFirst();
    }

    private void requireAttempt(
            long workerRegistryId,
            long executionRowId,
            WorkerExecutionResult report,
            OffsetDateTime startedAt
    ) {

        var rows = jdbc.queryForList(
                """
                SELECT id
                FROM execution_attempts a
                WHERE id = ?
                  AND execution_id = ?
                  AND worker_id = ?
                  AND worker_instance_id = ?
                  AND fencing_token = ?
                  AND attempt_number = ?
                  AND started_at = ?
                  AND status = 'RUNNING'

                  AND (
                      (
                          a.assignment_event_id = ?

                          AND EXISTS (
                              SELECT 1

                              FROM execution_assignment_intents i

                              JOIN job_executions e
                                ON e.id = i.execution_row_id

                              WHERE i.event_id =
                                    a.assignment_event_id

                                AND i.execution_row_id =
                                    a.execution_id

                                AND i.worker_registry_id =
                                    a.worker_id

                                AND i.worker_instance_id =
                                    a.worker_instance_id

                                AND i.job_type = e.job_type

                                AND i.expected_execution_version =
                                    e.version - 1 - CASE
                                        WHEN e.status =
                                            'CANCEL_REQUESTED'
                                            THEN 1
                                        ELSE 0
                                    END

                                AND i.status = 'CLAIMED'
                          )
                      )
                      OR
                      (
                          a.assignment_event_id IS NULL
                          AND NOT ?
                      )
                  )

                FOR UPDATE OF a
                """,
                Long.class,
                report.attemptId(),
                executionRowId,
                workerRegistryId,
                report.workerInstanceId(),
                report.fencingToken(),
                report.attemptNumber(),
                startedAt,

                report.assignmentEventId(),

                distributedExecutionEnabled
        );

        if (rows.size() != 1) {

            reject("Execution attempt ownership does not match");
        }
    }

    private long lockLease(
            long workerRegistryId,
            long executionRowId,
            WorkerExecutionResult report
    ) {

        var rows = jdbc.queryForList(
                """
                SELECT id
                FROM execution_leases
                WHERE execution_id = ?
                  AND attempt_id = ?
                  AND worker_id = ?
                  AND worker_instance_id = ?
                  AND fencing_token = ?
                FOR UPDATE
                """,
                Long.class,
                executionRowId,
                report.attemptId(),
                workerRegistryId,
                report.workerInstanceId(),
                report.fencingToken()
        );

        if (rows.size() != 1) {

            reject("Execution lease ownership does not match");
        }

        return rows.getFirst();
    }

    private void requireValidLease(long leaseId) {

        Boolean valid = jdbc.queryForObject(
                """
                SELECT EXISTS (
                    SELECT 1
                    FROM execution_leases
                    WHERE id = ?
                      AND status = 'ACTIVE'
                      AND acquired_at <= clock_timestamp()
                      AND expires_at > clock_timestamp()
                )
                """,
                Boolean.class,
                leaseId
        );

        if (!Boolean.TRUE.equals(valid)) {

            reject("Execution lease is no longer valid");
        }
    }

    private void requireAssignment(
            WorkerExecutionResult report
    ) {

        if (report.executionVersion() == 0) {

            reject("Invalid claimed execution version");
        }

        var rows = jdbc.queryForList(
                """
                SELECT event_id
                FROM worker_assignment_inbox
                WHERE event_id = ?
                  AND execution_id = ?
                  AND job_id = ?
                  AND worker_id = ?
                  AND worker_instance_id = ?
                  AND expected_execution_version = ?
                  AND status = 'PENDING'
                FOR UPDATE
                """,
                UUID.class,
                report.assignmentEventId(),
                report.executionId(),
                report.jobId(),
                report.workerId(),
                report.workerInstanceId(),
                report.executionVersion() - 1
        );

        if (rows.size() != 1) {

            reject("Assignment identity does not match");
        }
    }

    private boolean isDuplicate(
            WorkerExecutionResult report,
            long workerRegistryId,
            OffsetDateTime startedAt,
            OffsetDateTime finishedAt,
            StoredOutcome outcome
    ) {

        var matches = jdbc.queryForList(
                """
                SELECT (
                    r.report_id = ?
                    AND r.assignment_event_id = ?
                    AND r.attempt_id = ?
                    AND r.worker_registry_id = ?
                    AND r.worker_instance_id = ?
                    AND r.fencing_token = ?
                    AND r.execution_version = ?
                    AND e.execution_id = ?
                    AND e.job_id = ?
                    AND a.attempt_number = ?
                    AND r.started_at = ?
                    AND r.finished_at = ?
                    AND r.reported_status = ?
                    AND r.result_payload IS NOT DISTINCT FROM
                        CAST(? AS jsonb)
                    AND r.error_code IS NOT DISTINCT FROM
                        CAST(? AS varchar)
                    AND r.error_message IS NOT DISTINCT FROM
                        CAST(? AS varchar)
                ) AS identical

                FROM worker_result_inbox r

                JOIN job_executions e
                  ON e.id = r.execution_row_id

                JOIN execution_attempts a
                  ON a.id = r.attempt_id

                WHERE r.report_id = ?
                   OR r.attempt_id = ?
                """,
                Boolean.class,
                report.reportId(),
                report.assignmentEventId(),
                report.attemptId(),
                workerRegistryId,
                report.workerInstanceId(),
                report.fencingToken(),
                report.executionVersion(),
                report.executionId(),
                report.jobId(),
                report.attemptNumber(),
                startedAt,
                finishedAt,
                outcome.status(),
                outcome.payload(),
                outcome.errorCode(),
                outcome.errorMessage(),
                report.reportId(),
                report.attemptId()
        );

        if (matches.isEmpty()) {

            return false;
        }

        if (matches.size() == 1
                && Boolean.TRUE.equals(
                        matches.getFirst()
                )) {

            return true;
        }

        throw new ReceiptConflictException(
                "Conflicting result receipt"
        );
    }

    private StoredOutcome validateOutcome(
            WorkerExecutionResult report
    ) {

        var outcome = report.outcome();

        if (outcome.successful()) {

            if (!resultValidator.isValid(
                    outcome.result()
            )) {

                throw new IllegalArgumentException(
                        "Invalid result payload"
                );
            }

            return new StoredOutcome(
                    report.status().name(),
                    jsonMapper.writeValueAsString(
                            outcome.result().output()
                    ),
                    null,
                    null
            );
        }

        String message = outcome.errorMessage();

        if (message.indexOf(0) >= 0
                || !StandardCharsets.UTF_8
                        .newEncoder()
                        .canEncode(message)) {

            throw new IllegalArgumentException(
                    "Invalid result error message"
            );
        }

        return new StoredOutcome(
                report.status().name(),
                null,
                outcome.errorCode().name(),
                message
        );
    }

    private static OffsetDateTime databaseTimestamp(
            Instant timestamp
    ) {

        if (timestamp.isBefore(
                Instant.parse("1970-01-01T00:00:00Z")
            )
            || timestamp.isAfter(
                Instant.parse("9999-12-31T23:59:59.999999Z")
            )) {

            throw new IllegalArgumentException(
                    "Result timestamp outside supported range"
            );
        }

        return timestamp
                .truncatedTo(ChronoUnit.MICROS)
                .atOffset(ZoneOffset.UTC);
    }

    private static void reject(String message) {

        throw new OwnershipRejectedException(message);
    }
}
