package com.taskmesh.backend.execution;

import com.taskmesh.backend.entity.AuditLog;
import com.taskmesh.backend.entity.JobExecution;
import com.taskmesh.backend.event.LifecycleEventService;
import com.taskmesh.backend.audit.AuditWriteService;

import com.taskmesh.backend.execution
        .DistributedWorkerResultDiscoveryService.Candidate;

import com.taskmesh.backend.execution
        .DistributedWorkerResultAuthorizationService.AuthorizedResult;

import com.taskmesh.backend.execution
        .DistributedWorkerCapacityReleaseService.Ownership;

import com.taskmesh.backend.execution
        .DistributedWorkerCapacityReleaseService.ReleaseMode;

import com.taskmesh.common.domain.*;
import com.taskmesh.common.execution.JobHandlerException.Code;

import jakarta.persistence.EntityManager;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Atomically applies authorized durable worker results.
 *
 * Supports successful execution, retryable failure,
 * permanent failure, timeout and cancellation.
 *
 * Retry scheduling is handled separately.
 *
 * Original result receipts remain immutable except
 * for their processing disposition and metadata.
 *
 * No runtime scheduler invokes this service yet.
 */
@Service
@ConditionalOnProperty(
        prefix = "taskmesh.execution.distributed",
        name = "enabled",
        havingValue = "true"
)
public class DistributedWorkerResultApplicationService {

    private record EffectiveOutcome(

            AttemptStatus attemptStatus,

            ExecutionStatus executionStatus,

            EventType eventType,

            String errorCode,

            String errorMessage,

            OffsetDateTime completedAt

    ) {

        boolean successful() {

            return attemptStatus == AttemptStatus.SUCCEEDED;
        }

        boolean terminal() {

            return executionStatus.isTerminal();
        }

        boolean cancelled() {

            return executionStatus == ExecutionStatus.CANCELLED;
        }
    }

    private final JdbcTemplate jdbc;

    private final EntityManager entityManager;

    private final AuditWriteService auditWriter;

    private final LifecycleEventService lifecycleEvents;

    private final DistributedWorkerResultAuthorizationService
            authorization;

    private final DistributedWorkerCapacityReleaseService
            capacityRelease;

    public DistributedWorkerResultApplicationService(
            JdbcTemplate jdbc,
            EntityManager entityManager,
            AuditWriteService auditWriter,
            LifecycleEventService lifecycleEvents,
            DistributedWorkerResultAuthorizationService authorization,
            DistributedWorkerCapacityReleaseService capacityRelease
    ) {

        this.jdbc = Objects.requireNonNull(jdbc);

        this.entityManager =
                Objects.requireNonNull(entityManager);

        this.auditWriter =
                Objects.requireNonNull(auditWriter);

        this.lifecycleEvents =
                Objects.requireNonNull(lifecycleEvents);

        this.authorization =
                Objects.requireNonNull(authorization);

        this.capacityRelease =
                Objects.requireNonNull(capacityRelease);
    }

    @Transactional(
            isolation = Isolation.READ_COMMITTED
    )
    public boolean apply(Candidate candidate) {

        Objects.requireNonNull(candidate);

        var authorizedResult =
                authorization.authorize(candidate);

        if (authorizedResult.isEmpty()) {

            return false;
        }

        AuthorizedResult authorized =
                authorizedResult.orElseThrow();

        JobExecution execution = entityManager.find(
                JobExecution.class,
                candidate.executionRowId()
        );

        if (execution == null) {

            throw new IllegalStateException(
                    "Authorized execution disappeared"
            );
        }

        entityManager.refresh(execution);

        validateExecution(
                execution,
                authorized
        );

        OffsetDateTime processedAt =
                Objects.requireNonNull(
                        jdbc.queryForObject(
                                "SELECT clock_timestamp()",
                                OffsetDateTime.class
                        )
                );

        if (!validCompletionTime(
                execution,
                authorized,
                processedAt
        )) {

            // Anomalous receipts remain pending for
            // explicit reconciliation.

            return false;
        }

        EffectiveOutcome outcome =
                resolveOutcome(
                        execution,
                        authorized
                );

        Map<String, Object> previous =
                snapshot(execution);

        /*
         * All authorization checks are complete.
         *
         * From this point onward, failures must
         * abort every mutation in this transaction.
         */

        completeAttempt(
                authorized,
                outcome,
                processedAt
        );

        boolean released = capacityRelease.tryRelease(

                new Ownership(
                        candidate.workerRegistryId(),
                        candidate.workerInstanceId(),
                        candidate.executionRowId(),
                        candidate.attemptRowId(),
                        candidate.fencingToken()
                ),

                ReleaseMode.RELEASED
        );

        if (!released) {

            throw new IllegalStateException(
                    "Worker result capacity release failed"
            );
        }

        completeExecution(
                authorized,
                outcome,
                processedAt
        );

        entityManager.refresh(execution);

        if (execution.getStatus()
                    != outcome.executionStatus()

                || execution.getVersion()
                    != Math.addExact(
                            authorized.currentExecutionVersion(),
                            1L
                    )) {

            throw new IllegalStateException(
                    "Completed execution state mismatch"
            );
        }

        markApplied(
                candidate,
                processedAt
        );

        recordAudit(
                execution,
                authorized,
                outcome,
                previous,
                processedAt.toInstant()
        );

        lifecycleEvents.appendExecution(
                outcome.eventType(),
                execution,
                outcome.completedAt().toInstant()
        );

        entityManager.flush();

        return true;
    }

    private static void validateExecution(
            JobExecution execution,
            AuthorizedResult authorized
    ) {

        Candidate receipt =
                authorized.receipt();

        if (!Objects.equals(
                    execution.getExecutionId(),
                    receipt.executionId()
                )

                || !Objects.equals(
                    execution.getJobId(),
                    receipt.jobId()
                )

                || !execution.getStatus().name()
                    .equals(
                        authorized.currentExecutionStatus()
                    )

                || !Objects.equals(
                    execution.getVersion(),
                    authorized.currentExecutionVersion()
                )

                || execution.getAttemptCount()
                    != authorized.attemptNumber()

                || !Objects.equals(
                    execution.getStartedAt(),
                    receipt.startedAt().toInstant()
                )) {

            throw new IllegalStateException(
                    "Authorized execution state mismatch"
            );
        }
    }

    private static boolean validCompletionTime(
            JobExecution execution,
            AuthorizedResult authorized,
            OffsetDateTime processedAt
    ) {

        Candidate receipt =
                authorized.receipt();

        if (receipt.finishedAt().isBefore(
                    receipt.startedAt()
                )

                || receipt.finishedAt().isAfter(
                    processedAt
                )

                || receipt.receivedAt().isAfter(
                    processedAt
                )

                || receipt.finishedAt().isAfter(
                    authorized.leaseExpiresAt()
                )) {

            return false;
        }

        Instant deadline =
                receipt.startedAt()
                        .toInstant()
                        .plusSeconds(
                                execution.getTimeoutSeconds()
                        );

        /*
         * Successful execution must finish within
         * the execution budget.
         *
         * Failure, timeout and cancellation may be
         * reported during the reporting grace period.
         */
        if (authorized.successful()
                && receipt.finishedAt().toInstant()
                    .isAfter(deadline)) {

            return false;
        }

        if (authorized.cancellationRequested()) {

            Instant requestedAt =
                    execution.getCancellationRequestedAt();

            if (requestedAt == null
                    || requestedAt.isAfter(
                            processedAt.toInstant()
                        )) {

                return false;
            }
        }

        return true;
    }

    private static EffectiveOutcome resolveOutcome(
            JobExecution execution,
            AuthorizedResult authorized
    ) {

        Candidate receipt =
                authorized.receipt();

        OffsetDateTime completedAt =
                receipt.finishedAt();

        /*
         * A cancellation request takes precedence
         * over a valid but not yet applied result.
         */
        if (authorized.cancellationRequested()
                || "CANCELLED".equals(
                        receipt.reportedStatus()
                    )) {

            if (execution.getStatus()
                    == ExecutionStatus.RUNNING) {

                ExecutionStateMachine.validateTransition(
                        ExecutionStatus.RUNNING,
                        ExecutionStatus.CANCEL_REQUESTED
                );
            }

            ExecutionStateMachine.validateTransition(
                    ExecutionStatus.CANCEL_REQUESTED,
                    ExecutionStatus.CANCELLED
            );

            if (authorized.cancellationRequested()) {

                OffsetDateTime requestedAt =
                        execution.getCancellationRequestedAt()
                                .atOffset(ZoneOffset.UTC);

                if (requestedAt.isAfter(completedAt)) {

                    completedAt = requestedAt;
                }
            }

            return new EffectiveOutcome(
                    AttemptStatus.CANCELLED,
                    ExecutionStatus.CANCELLED,
                    EventType.EXECUTION_CANCELLED,
                    "CANCELLED",
                    "Execution cancelled",
                    completedAt
            );
        }

        if (authorized.successful()) {

            if (authorized.resultPayloadJson() == null
                    || authorized.errorCode() != null
                    || authorized.errorMessage() != null) {

                throw new IllegalStateException(
                        "Invalid authorized successful outcome"
                );
            }

            ExecutionStateMachine.validateTransition(
                    execution.getStatus(),
                    ExecutionStatus.SUCCEEDED
            );

            return new EffectiveOutcome(
                    AttemptStatus.SUCCEEDED,
                    ExecutionStatus.SUCCEEDED,
                    EventType.EXECUTION_SUCCEEDED,
                    null,
                    null,
                    completedAt
            );
        }

        if (authorized.resultPayloadJson() != null
                || authorized.errorCode() == null
                || authorized.errorMessage() == null) {

            throw new IllegalStateException(
                    "Invalid authorized failure outcome"
            );
        }

        String code = authorized.errorCode();

        boolean timeout =
                "TIMED_OUT".equals(
                        receipt.reportedStatus()
                );

        final Code failureCode;

        try {

            failureCode = Code.valueOf(code);

        } catch (IllegalArgumentException exception) {

            throw new IllegalStateException(
                    "Unsupported result error code"
            );
        }

        String message = switch (failureCode) {

            case INVALID_PAYLOAD ->
                    "Handler payload validation failed";

            case HANDLER_NOT_FOUND ->
                    "Required handler unavailable";

            case PERMANENT_FAILURE ->
                    "Permanent execution failure";

            case TRANSIENT_FAILURE ->
                    "Transient execution failure";

            case TIMED_OUT ->
                    "Execution deadline exceeded";

            case CANCELLED ->
                    throw new IllegalStateException(
                            "Cancellation must be resolved separately"
                    );
        };

        if (timeout != (failureCode == Code.TIMED_OUT)) {

            throw new IllegalStateException(
                    "Worker outcome status mismatch"
            );
        }

        if (!timeout
                && !"FAILED".equals(
                        receipt.reportedStatus()
                    )) {

            throw new IllegalStateException(
                    "Unsupported worker outcome status"
            );
        }

        AttemptStatus attemptStatus = timeout

                ? AttemptStatus.TIMED_OUT

                : AttemptStatus.FAILED;

        ExecutionStatus intermediateStatus = timeout

                ? ExecutionStatus.TIMED_OUT

                : ExecutionStatus.FAILED;

        ExecutionStateMachine.validateTransition(
                execution.getStatus(),
                intermediateStatus
        );

        if (!ExecutionRetryEligibilityPolicy.canRetry(
                failureCode,
                execution.getAttemptCount(),
                execution.getMaxRetries()
        )) {

            ExecutionStateMachine.validateTransition(
                    intermediateStatus,
                    ExecutionStatus.DEAD_LETTER
            );

            return new EffectiveOutcome(
                    attemptStatus,
                    ExecutionStatus.DEAD_LETTER,
                    EventType.EXECUTION_DEAD_LETTERED,
                    code,
                    message,
                    completedAt
            );
        }

        return new EffectiveOutcome(
                attemptStatus,

                intermediateStatus,

                timeout

                        ? EventType.EXECUTION_TIMED_OUT

                        : EventType.EXECUTION_FAILED,

                code,
                message,
                completedAt
        );
    }

    private void completeAttempt(
            AuthorizedResult authorized,
            EffectiveOutcome outcome,
            OffsetDateTime processedAt
    ) {

        Candidate receipt =
                authorized.receipt();

        long durationMs = Duration.between(
                receipt.startedAt().toInstant(),
                outcome.completedAt().toInstant()
        ).toMillis();

        int updated = jdbc.update(
                """
                UPDATE execution_attempts a

                SET status = ?,

                    completed_at = ?,

                    duration_ms = ?,

                    result_payload = CASE

                        WHEN ?

                        THEN r.result_payload

                        ELSE NULL

                    END,

                    error_code = ?,

                    error_message = ?,

                    updated_at = GREATEST(
                        a.updated_at,
                        CAST(? AS timestamptz)
                    ),

                    version = a.version + 1

                FROM worker_result_inbox r

                WHERE a.id = ?

                  AND a.version = ?

                  AND a.status = 'RUNNING'

                  AND a.execution_id = ?

                  AND a.worker_id = ?

                  AND a.worker_instance_id = ?

                  AND a.fencing_token = ?

                  AND a.assignment_event_id = ?

                  AND r.report_id = ?

                  AND r.attempt_id = a.id

                  AND r.version = ?

                  AND r.status = 'PENDING'
                """,

                outcome.attemptStatus().name(),

                outcome.completedAt(),

                durationMs,

                outcome.successful(),

                outcome.errorCode(),

                outcome.errorMessage(),

                processedAt,

                receipt.attemptRowId(),

                authorized.attemptVersion(),

                receipt.executionRowId(),

                receipt.workerRegistryId(),

                receipt.workerInstanceId(),

                receipt.fencingToken(),

                receipt.assignmentEventId(),

                receipt.reportId(),

                receipt.receiptVersion()
        );

        requireSingleUpdate(
                updated,
                "Execution attempt completion failed"
        );
    }

    private void completeExecution(
            AuthorizedResult authorized,
            EffectiveOutcome outcome,
            OffsetDateTime processedAt
    ) {

        Candidate receipt =
                authorized.receipt();

        String executionError =
                outcome.successful()

                        ? null

                        : outcome.errorCode()
                            + ": "
                            + outcome.errorMessage();

        int updated = jdbc.update(
                """
                UPDATE job_executions e

                SET status = ?,

                    result_payload = CASE

                        WHEN ?

                        THEN r.result_payload

                        ELSE NULL

                    END,

                    error_message = ?,

                    completed_at = CASE

                        WHEN ?

                        THEN CAST(? AS timestamptz)

                        ELSE NULL

                    END,

                    cancellation_requested_at = CASE

                        WHEN ? AND e.status = 'RUNNING'

                        THEN CAST(? AS timestamptz)

                        ELSE e.cancellation_requested_at

                    END,

                    next_retry_at = NULL,

                    updated_at = GREATEST(
                        e.updated_at,
                        CAST(? AS timestamptz)
                    ),

                    version = e.version + 1

                FROM worker_result_inbox r

                WHERE e.id = ?

                  AND e.execution_id = ?

                  AND e.job_id = ?

                  AND e.version = ?

                  AND e.status = ?

                  AND e.attempt_count = ?

                  AND e.started_at = r.started_at

                  AND r.report_id = ?

                  AND r.execution_row_id = e.id

                  AND r.version = ?

                  AND r.status = 'PENDING'
                """,

                outcome.executionStatus().name(),

                outcome.successful(),

                executionError,

                outcome.terminal(),

                outcome.completedAt(),

                outcome.cancelled(),

                outcome.completedAt(),

                processedAt,

                receipt.executionRowId(),

                receipt.executionId(),

                receipt.jobId(),

                authorized.currentExecutionVersion(),

                authorized.currentExecutionStatus(),

                authorized.attemptNumber(),

                receipt.reportId(),

                receipt.receiptVersion()
        );

        requireSingleUpdate(
                updated,
                "Execution completion failed"
        );
    }

    private void markApplied(
            Candidate receipt,
            OffsetDateTime processedAt
    ) {

        int updated = jdbc.update(
                """
                UPDATE worker_result_inbox

                SET status = 'APPLIED',

                    processed_at = ?,

                    rejection_reason = NULL,

                    updated_at = GREATEST(
                        updated_at,
                        CAST(? AS timestamptz)
                    ),

                    version = version + 1

                WHERE report_id = ?

                  AND version = ?

                  AND status = 'PENDING'

                  AND processed_at IS NULL

                  AND rejection_reason IS NULL
                """,

                processedAt,

                processedAt,

                receipt.reportId(),

                receipt.receiptVersion()
        );

        requireSingleUpdate(
                updated,
                "Worker result application finalization failed"
        );
    }

    private void recordAudit(
            JobExecution execution,
            AuthorizedResult authorized,
            EffectiveOutcome outcome,
            Map<String, Object> previous,
            Instant processedAt
    ) {

        Candidate receipt =
                authorized.receipt();

        AuditLog audit = new AuditLog();

        audit.setActorType(
                AuditActorType.SYSTEM
        );

        audit.setActorIdentifier(
                "taskmesh-distributed-result-applier"
        );

        audit.setAction(
                outcome.eventType().name()
        );

        audit.setResourceType("EXECUTION");

        audit.setResourceId(
                execution.getExecutionId().toString()
        );

        audit.setOutcome(
                outcome.successful()
                        || outcome.cancelled()

                        ? AuditOutcome.SUCCESS

                        : AuditOutcome.FAILURE
        );

        audit.setDescription(
                "Durable worker result applied"
        );

        audit.setPreviousState(previous);

        audit.setNewState(
                snapshot(execution)
        );

        Map<String, Object> metadata =
                new LinkedHashMap<>();

        metadata.put("jobId", receipt.jobId());

        metadata.put(
                "reportId",
                receipt.reportId().toString()
        );

        metadata.put(
                "assignmentEventId",
                receipt.assignmentEventId().toString()
        );

        metadata.put(
                "attemptId",
                receipt.attemptRowId()
        );

        metadata.put(
                "attemptNumber",
                authorized.attemptNumber()
        );

        metadata.put(
                "workerRegistryId",
                receipt.workerRegistryId()
        );

        metadata.put(
                "workerInstanceId",
                receipt.workerInstanceId().toString()
        );

        metadata.put(
                "fencingToken",
                receipt.fencingToken()
        );

        metadata.put(
                "reportedStatus",
                receipt.reportedStatus()
        );

        metadata.put(
                "effectiveAttemptStatus",
                outcome.attemptStatus().name()
        );

        metadata.put(
                "effectiveExecutionStatus",
                outcome.executionStatus().name()
        );

        metadata.put(
                "cancellationOverride",
                authorized.cancellationRequested()
        );

        metadata.put(
                "finishedAt",
                receipt.finishedAt().toInstant().toString()
        );

        metadata.put(
                "effectiveCompletedAt",
                outcome.completedAt().toInstant().toString()
        );

        metadata.put(
                "processedAt",
                processedAt.toString()
        );

        metadata.put(
                "retryPending",
                outcome.executionStatus()
                        .isRetryableFailure()
        );

        if (outcome.errorCode() != null) {

            metadata.put(
                    "errorCode",
                    outcome.errorCode()
            );
        }

        audit.setMetadata(metadata);

        auditWriter.append(audit);
    }

    private static void requireSingleUpdate(
            int updated,
            String message
    ) {

        if (updated != 1) {

            throw new IllegalStateException(message);
        }
    }

    private static Map<String, Object> snapshot(
            JobExecution execution
    ) {

        Map<String, Object> state =
                new LinkedHashMap<>();

        state.put(
                "status",
                execution.getStatus().name()
        );

        state.put(
                "version",
                execution.getVersion()
        );

        state.put(
                "attemptCount",
                execution.getAttemptCount()
        );

        state.put(
                "startedAt",
                timestamp(execution.getStartedAt())
        );

        state.put(
                "completedAt",
                timestamp(execution.getCompletedAt())
        );

        state.put(
                "cancellationRequestedAt",
                timestamp(
                    execution.getCancellationRequestedAt()
                )
        );

        state.put(
                "hasResult",
                execution.getResultPayload() != null
        );

        state.put(
                "errorMessage",
                execution.getErrorMessage()
        );

        return state;
    }

    private static String timestamp(Instant value) {

        return value == null

                ? null

                : value.toString();
    }
}
