package com.taskmesh.backend.execution;

import com.taskmesh.common.domain.LogLevel;

import com.taskmesh.common.execution.ExecutionLogSanitizer;
import com.taskmesh.common.execution.WorkerExecutionLogReceipt;
import com.taskmesh.common.execution.WorkerExecutionLogReceipt.Acknowledgment;
import com.taskmesh.common.execution.WorkerExecutionLogReceipt.Disposition;
import com.taskmesh.common.execution.WorkerExecutionLogReceipt.Event;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.OffsetDateTime;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Receipt-backed worker diagnostic ingestion.
 *
 * This service expects an authenticated worker identity
 * supplied by the internal HTTP security boundary.
 *
 * Durable historical result receipts permit log delivery
 * even after execution outcome application.
 */
@Service
public class WorkerExecutionLogReceiptService {

    private static final String SOURCE =
            "worker.execution";

    private final JdbcTemplate jdbc;

    private final ExecutionLogService logs;

    public WorkerExecutionLogReceiptService(

            JdbcTemplate jdbc,

            ExecutionLogService logs

    ) {

        this.jdbc = Objects.requireNonNull(jdbc);

        this.logs = Objects.requireNonNull(logs);
    }

    public enum FailureReason {

        OWNERSHIP_REJECTED,

        RECEIPT_PENDING,

        RECEIPT_REJECTED
    }

    public static final class ReceiptException
            extends RuntimeException {

        private final FailureReason reason;

        public ReceiptException(
                FailureReason reason
        ) {

            super(
                    "Worker log receipt rejected: "
                            + reason.name()
            );

            this.reason = reason;
        }

        public FailureReason reason() {

            return reason;
        }
    }

    private record Attempt(

            long executionRowId,

            String jobType

    ) {}

    private record ResultReceipt(

            Instant startedAt,

            Instant finishedAt,

            String reportedStatus,

            String errorCode,

            String receiptStatus

    ) {}

    @Transactional(
            isolation = Isolation.READ_COMMITTED,
            timeout = 5
    )
    public Acknowledgment receive(

            String authenticatedWorkerId,

            WorkerExecutionLogReceipt request

    ) {

        Objects.requireNonNull(request);

        if (authenticatedWorkerId == null

                || !authenticatedWorkerId.equals(
                        request.workerId()
                )) {

            throw rejected(
                    FailureReason.OWNERSHIP_REJECTED
            );
        }

        long workerRegistryId = lockWorker(request);

        Attempt attempt = requireAttempt(
                request,
                workerRegistryId
        );

        ResultReceipt receipt = requireReceipt(
                request,
                workerRegistryId,
                attempt.executionRowId()
        );

        Map<String, Object> startedContext =
                baseContext(request, attempt);

        startedContext.put(
                "event",
                Event.ATTEMPT_STARTED.name()
        );

        var started = append(

                request,

                Event.ATTEMPT_STARTED,

                LogLevel.INFO,

                "Distributed execution attempt started",

                startedContext,

                receipt.startedAt()
        );

        Map<String, Object> outcomeContext =
                baseContext(request, attempt);

        outcomeContext.put(
                "event",
                Event.ATTEMPT_OUTCOME_READY.name()
        );

        outcomeContext.put(
                "reportedOutcome",
                receipt.reportedStatus()
        );

        if (receipt.errorCode() != null) {

            outcomeContext.put(
                    "errorCode",
                    receipt.errorCode()
            );
        }

        LogLevel level = switch (
                receipt.reportedStatus()
        ) {

            case "SUCCEEDED" -> LogLevel.INFO;

            case "TIMED_OUT", "CANCELLED" ->
                    LogLevel.WARN;

            case "FAILED" -> LogLevel.ERROR;

            default -> throw new IllegalStateException(
                    "Unsupported stored diagnostic outcome"
            );
        };

        var outcome = append(

                request,

                Event.ATTEMPT_OUTCOME_READY,

                level,

                "Distributed attempt outcome ready",

                outcomeContext,

                receipt.finishedAt()
        );

        /*
         * Both appends participate in this transaction.
         * A failure in the second append rolls back
         * a newly inserted first diagnostic.
         */
        return new Acknowledgment(

                request.batchId(),

                started.duplicate()
                        && outcome.duplicate()

                        ? Disposition.DURABLE_DUPLICATE

                        : Disposition.DURABLY_RECEIVED
        );
    }

    private long lockWorker(
            WorkerExecutionLogReceipt request
    ) {

        /*
         * Lock the worker before inspecting its attempt.
         * A concurrent worker replacement must serialize
         * against this transaction.
         */
        var workers = jdbc.queryForList(
                """
                SELECT id
                FROM workers
                WHERE worker_id = ?
                  AND instance_id = ?
                  AND status IN (
                      'ONLINE', 'BUSY', 'DRAINING'
                  )
                FOR UPDATE
                """,

                Long.class,

                request.workerId(),

                request.workerInstanceId()
        );

        if (workers.size() != 1) {

            throw rejected(
                    FailureReason.OWNERSHIP_REJECTED
            );
        }

        return workers.getFirst();
    }

    private Attempt requireAttempt(

            WorkerExecutionLogReceipt request,

            long workerRegistryId

    ) {

        /*
         * Validate historical attempt identity.
         *
         * Do not require the current execution version,
         * current attempt number or an active lease:
         * these may have advanced after result receipt.
         */
        var attempts = jdbc.query(
                """
                SELECT e.id AS execution_row_id,
                       e.job_type
                FROM execution_attempts a

                JOIN job_executions e
                  ON e.id = a.execution_id

                JOIN worker_assignment_inbox s
                  ON s.event_id = a.assignment_event_id

                WHERE a.id = ?
                  AND e.execution_id = ?
                  AND e.job_id = ?
                  AND e.execution_engine = 'DISTRIBUTED'

                  AND a.worker_id = ?
                  AND a.worker_instance_id = ?
                  AND a.fencing_token = ?
                  AND a.attempt_number = ?

                  AND s.event_id = ?
                  AND s.execution_id = e.execution_id
                  AND s.job_id = e.job_id
                  AND s.job_type = e.job_type
                  AND s.worker_id = ?
                  AND s.worker_instance_id = ?
                  AND s.expected_execution_version = ?

                FOR KEY SHARE OF e, a, s
                """,

                (rs, row) -> new Attempt(

                        rs.getLong("execution_row_id"),

                        rs.getString("job_type")
                ),

                request.attemptId(),

                request.executionId(),

                request.jobId(),

                workerRegistryId,

                request.workerInstanceId(),

                request.fencingToken(),

                request.attemptNumber(),

                request.assignmentEventId(),

                request.workerId(),

                request.workerInstanceId(),

                request.executionVersion() - 1
        );

        if (attempts.size() != 1) {

            throw rejected(
                    FailureReason.OWNERSHIP_REJECTED
            );
        }

        return attempts.getFirst();
    }

    private ResultReceipt requireReceipt(

            WorkerExecutionLogReceipt request,

            long workerRegistryId,

            long executionRowId

    ) {

        var receipts = jdbc.query(
                """
                SELECT started_at,
                       finished_at,
                       reported_status,
                       error_code,
                       status

                FROM worker_result_inbox

                WHERE attempt_id = ?
                  AND assignment_event_id = ?
                  AND execution_row_id = ?
                  AND worker_registry_id = ?
                  AND worker_instance_id = ?
                  AND fencing_token = ?
                  AND execution_version = ?

                FOR SHARE
                """,

                (rs, row) -> new ResultReceipt(

                        rs.getObject(
                                "started_at",
                                OffsetDateTime.class
                        ).toInstant(),

                        rs.getObject(
                                "finished_at",
                                OffsetDateTime.class
                        ).toInstant(),

                        rs.getString("reported_status"),

                        rs.getString("error_code"),

                        rs.getString("status")
                ),

                request.attemptId(),

                request.assignmentEventId(),

                executionRowId,

                workerRegistryId,

                request.workerInstanceId(),

                request.fencingToken(),

                request.executionVersion()
        );

        if (receipts.isEmpty()) {

            throw rejected(
                    FailureReason.RECEIPT_PENDING
            );
        }

        if (receipts.size() != 1) {

            throw new IllegalStateException(
                    "Unexpected worker result receipt count"
            );
        }

        var receipt = receipts.getFirst();

        if (!receipt.receiptStatus().equals("PENDING")

                && !receipt.receiptStatus().equals(
                        "APPLIED"
                )) {

            throw rejected(
                    FailureReason.RECEIPT_REJECTED
            );
        }

        return receipt;
    }

    private Map<String, Object> baseContext(

            WorkerExecutionLogReceipt request,

            Attempt attempt

    ) {

        Map<String, Object> context =
                new LinkedHashMap<>();

        context.put("engine", "DISTRIBUTED");

        context.put("jobId", request.jobId());

        context.put("jobType", attempt.jobType());

        context.put(
                "attemptNumber",
                request.attemptNumber()
        );

        return context;
    }

    private ExecutionLogService.AppendResult append(

            WorkerExecutionLogReceipt request,

            Event event,

            LogLevel level,

            String message,

            Map<String, Object> context,

            Instant timestamp

    ) {

        return logs.append(

                new ExecutionLogService.AppendRequest(

                        request.logId(event),

                        request.executionId(),

                        request.attemptId(),

                        level,

                        SOURCE,

                        ExecutionLogSanitizer
                                .sanitizeMessage(message),

                        ExecutionLogSanitizer
                                .sanitizeContext(context),

                        request.executionId(),

                        timestamp
                )
        );
    }

    private static ReceiptException rejected(
            FailureReason reason
    ) {

        return new ReceiptException(reason);
    }
}
