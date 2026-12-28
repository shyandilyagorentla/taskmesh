package com.taskmesh.backend.execution;

import com.taskmesh.common.execution.HandlerExecutionOutcome;

import com.taskmesh.backend.entity.AuditLog;
import com.taskmesh.backend.event.LifecycleEventService;
import com.taskmesh.backend.entity.Job;
import com.taskmesh.backend.entity.JobExecution;

import com.taskmesh.backend.audit.AuditWriteService;
import com.taskmesh.backend.repository.JobExecutionRepository;

import com.taskmesh.common.domain.*;
import com.taskmesh.common.execution.JobHandlerException;

import jakarta.persistence.EntityManager;
import jakarta.persistence.LockModeType;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.temporal.ChronoUnit;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

@Service
public class ExecutionOutcomeService {

    public enum Result {

        APPLIED,
        STALE_OR_MISSING
    }

    private final EntityManager entityManager;

    private final JobExecutionRepository executionRepository;

    private final AuditWriteService auditWriter;

    private final LifecycleEventService lifecycleEvents;

    private final ExecutionResultValidator resultValidator;

    public ExecutionOutcomeService(
            LifecycleEventService lifecycleEvents,
            EntityManager entityManager,
            JobExecutionRepository executionRepository,
            AuditWriteService auditWriter,
            ExecutionResultValidator resultValidator
    ) {

        this.entityManager = entityManager;
        this.executionRepository = executionRepository;
        this.auditWriter = auditWriter;
        this.lifecycleEvents = lifecycleEvents;
        this.resultValidator = resultValidator;
    }

    @Transactional
    public Result complete(
            ExecutionLifecycleService.ClaimedExecution claim,
            HandlerExecutionOutcome outcome,
            Instant referenceTime
    ) {

        Objects.requireNonNull(claim);
        Objects.requireNonNull(outcome);

        Instant finishedAt =
                Objects.requireNonNull(referenceTime)
                        .truncatedTo(ChronoUnit.MICROS);

        // Preserve consistent lock ordering.
        // Completion remains permitted even if the
        // parent job was paused or archived after claiming.
        Job job = entityManager.find(
                Job.class,
                claim.jobId(),
                LockModeType.PESSIMISTIC_WRITE
        );

        if (job == null) {

            return Result.STALE_OR_MISSING;
        }

        JobExecution execution = entityManager.find(
                JobExecution.class,
                claim.id(),
                LockModeType.PESSIMISTIC_WRITE
        );

        if (!matchesClaim(execution, claim)) {

            return Result.STALE_OR_MISSING;
        }

        if (finishedAt.isBefore(execution.getStartedAt())) {

            throw new IllegalArgumentException(
                    "Completion cannot precede execution start"
            );
        }

        Map<String, Object> previous =
                snapshot(execution);

        boolean cancellationRequested =
                execution.getStatus()
                        == ExecutionStatus.CANCEL_REQUESTED;

        if (cancellationRequested
                && finishedAt.isBefore(
                        execution.getCancellationRequestedAt()
                )) {

            finishedAt =
                    execution.getCancellationRequestedAt();
        }

        boolean rejectedResult =
                !cancellationRequested
                && outcome.successful()
                && !resultValidator.isValid(
                        outcome.result()
                );

        HandlerExecutionOutcome effective =
                cancellationRequested

                        ? HandlerExecutionOutcome.failure(
                                JobHandlerException.Code.CANCELLED,
                                execution.getTriggerType()
                                        == TriggerType.DEPENDENCY

                                        ? "Workflow cancellation requested"

                                        : "Execution cancellation requested"
                        )

                        : rejectedResult

                        ? HandlerExecutionOutcome.failure(
                                JobHandlerException.Code.PERMANENT_FAILURE,
                                "Result payload rejected"
                        )
                        : outcome;

        execution.setNextRetryAt(null);

        if (effective.successful()) {

            applySuccess(
                    execution,
                    effective,
                    finishedAt
            );

        } else if (
                effective.errorCode()
                        == JobHandlerException.Code.CANCELLED
        ) {

            applyCancellation(
                    execution,
                    finishedAt
            );

        } else {

            applyFailure(
                    execution,
                    effective,
                    finishedAt,
                    rejectedResult
            );
        }

        executionRepository.saveAndFlush(execution);

        recordAudit(
                execution,
                effective,
                previous,
                finishedAt,
                rejectedResult
        );

        return Result.APPLIED;
    }

    private boolean matchesClaim(
            JobExecution execution,
            ExecutionLifecycleService.ClaimedExecution claim
    ) {

        return execution != null

                && execution.getExecutionEngine()
                    == ExecutionEngine.LOCAL

                && (
                        execution.getStatus()
                            == ExecutionStatus.RUNNING

                        || (
                            execution.getStatus()
                                == ExecutionStatus.CANCEL_REQUESTED

                            && execution.getCancellationRequestedAt()
                                != null
                        )
                )

                && Objects.equals(
                        execution.getId(),
                        claim.id()
                )

                && Objects.equals(
                        execution.getExecutionId(),
                        claim.executionId()
                )

                && Objects.equals(
                        execution.getJobId(),
                        claim.jobId()
                )

                && (
                        execution.getStatus()
                            == ExecutionStatus.RUNNING

                        ? Objects.equals(
                                execution.getVersion(),
                                claim.version()
                        )

                        : claim.version() != null

                          && claim.version() < Long.MAX_VALUE

                          && Objects.equals(
                                execution.getVersion(),
                                claim.version() + 1
                          )
                )

                && execution.getAttemptCount()
                    == claim.attemptNumber()

                && Objects.equals(
                        execution.getStartedAt(),
                        claim.startedAt()
                );
    }

    private void applySuccess(
            JobExecution execution,
            HandlerExecutionOutcome outcome,
            Instant finishedAt
    ) {

        execution.transitionTo(
                ExecutionStatus.SUCCEEDED
        );

        execution.setResultPayload(
                outcome.result().output()
        );

        execution.setErrorMessage(null);
        execution.setCompletedAt(finishedAt);
    }

    private void applyCancellation(
            JobExecution execution,
            Instant finishedAt
    ) {

        if (execution.getStatus()
                == ExecutionStatus.RUNNING) {

            execution.transitionTo(
                    ExecutionStatus.CANCEL_REQUESTED
            );

            execution.setCancellationRequestedAt(
                    finishedAt
            );
        }

        execution.transitionTo(
                ExecutionStatus.CANCELLED
        );

        execution.setResultPayload(null);

        execution.setErrorMessage(
                "CANCELLED: Execution cancelled"
        );

        execution.setCompletedAt(finishedAt);
    }

    private void applyFailure(
            JobExecution execution,
            HandlerExecutionOutcome outcome,
            Instant finishedAt,
            boolean rejectedResult
    ) {

        execution.transitionTo(
                outcome.status()
        );

        execution.setResultPayload(null);

        execution.setErrorMessage(
                outcome.errorCode().name()
                + ": "
                + safeErrorMessage(
                        outcome.errorCode(),
                        rejectedResult
                )
        );

        if (!ExecutionRetryEligibilityPolicy.canRetry(
                outcome.errorCode(),
                execution.getAttemptCount(),
                execution.getMaxRetries()
        )) {

            execution.transitionTo(
                    ExecutionStatus.DEAD_LETTER
            );

            execution.setCompletedAt(finishedAt);

        } else {

            // FAILED and TIMED_OUT are retryable,
            // nonterminal states in the current schema.
            execution.setCompletedAt(null);
        }
    }

    private static String safeErrorMessage(
            JobHandlerException.Code code,
            boolean rejectedResult
    ) {

        if (rejectedResult) {

            return "Invalid result payload or size limit exceeded";
        }

        return switch (code) {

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
                    "Execution cancelled";
        };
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
                "attemptCount",
                execution.getAttemptCount()
        );

        state.put(
                "version",
                execution.getVersion()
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

        return state;
    }

    private static String timestamp(Instant value) {

        return value == null
                ? null
                : value.toString();
    }

    private static String action(
            ExecutionStatus status
    ) {

        return switch (status) {

            case SUCCEEDED -> "EXECUTION_SUCCEEDED";

            case FAILED -> "EXECUTION_FAILED";

            case TIMED_OUT -> "EXECUTION_TIMED_OUT";

            case CANCELLED -> "EXECUTION_CANCELLED";

            case DEAD_LETTER -> "EXECUTION_DEAD_LETTERED";

            default ->
                    throw new IllegalArgumentException(
                            "Unsupported execution outcome"
                    );
        };
    }

    private void recordAudit(
            JobExecution execution,
            HandlerExecutionOutcome outcome,
            Map<String, Object> previous,
            Instant finishedAt,
            boolean rejectedResult
    ) {

        AuditLog audit = new AuditLog();

        audit.setActorType(AuditActorType.SYSTEM);

        audit.setActorIdentifier(
                "taskmesh-local-executor"
        );

        audit.setAction(
                action(execution.getStatus())
        );

        audit.setResourceType("EXECUTION");

        audit.setResourceId(
                execution.getExecutionId().toString()
        );

        audit.setOutcome(
                outcome.successful()
                        || execution.getStatus()
                            == ExecutionStatus.CANCELLED
                        ? AuditOutcome.SUCCESS
                        : AuditOutcome.FAILURE
        );

        audit.setDescription(
                "Local execution outcome persisted"
        );

        audit.setPreviousState(previous);

        audit.setNewState(snapshot(execution));

        Map<String, Object> metadata =
                new LinkedHashMap<>();

        metadata.put(
                "jobId",
                execution.getJobId()
        );

        metadata.put(
                "attemptNumber",
                execution.getAttemptCount()
        );

        metadata.put(
                "handlerStatus",
                outcome.status().name()
        );

        metadata.put(
                "retryable",
                outcome.retryable()
        );

        metadata.put(
                "retryPending",
                execution.getStatus() == ExecutionStatus.FAILED
                || execution.getStatus() == ExecutionStatus.TIMED_OUT
        );

        metadata.put(
                "finishedAt",
                finishedAt.toString()
        );

        metadata.put(
                "resultRejected",
                rejectedResult
        );

        if (outcome.errorCode() != null) {

            metadata.put(
                    "errorCode",
                    outcome.errorCode().name()
            );
        }

        audit.setMetadata(metadata);

        auditWriter.append(audit);

        lifecycleEvents.appendExecution(
                EventType.valueOf(action(execution.getStatus())),
                execution,
                finishedAt
        );
    }
}
