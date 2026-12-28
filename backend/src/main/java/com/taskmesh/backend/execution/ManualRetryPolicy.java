package com.taskmesh.backend.execution;

import com.taskmesh.backend.entity.JobExecution;

import com.taskmesh.common.domain.ExecutionEngine;
import com.taskmesh.common.domain.ExecutionStatus;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Objects;
import java.util.UUID;

/**
 * Preliminary eligibility for privileged manual retry.
 *
 * This policy does not authorize a database mutation.
 * Callers must independently establish:
 *
 * - current authenticated account and permissions;
 * - active parent job and execution ownership;
 * - expected execution version;
 * - finalized historical attempts and leases;
 * - absence of conflicting assignment intents;
 * - authoritative engine-specific retry eligibility;
 * - queue admission and transaction integrity.
 */
public final class ManualRetryPolicy {

    public enum Decision {

        SCHEDULE_RETRY,

        REQUEUE_RETRY,

        RETRY_NOT_DUE,

        INELIGIBLE
    }

    private ManualRetryPolicy() {
    }

    public static void validateRequest(
            UUID executionId,
            ExecutionDtos.ManualRetryRequest request
    ) {

        if (executionId == null

                || executionId.equals(
                        new UUID(0L, 0L)
                )

                || request == null

                || request.expectedVersion() == null

                || request.expectedVersion() < 0) {

            throw ExecutionApiException.invalidQuery();
        }
    }

    public static Decision evaluate(
            JobExecution execution,
            Instant referenceTime
    ) {

        Objects.requireNonNull(
                execution,
                "Execution is required"
        );

        Instant now = Objects.requireNonNull(
                referenceTime,
                "Retry reference time is required"
        ).truncatedTo(ChronoUnit.MICROS);

        ExecutionStatus status =
                execution.getStatus();

        ExecutionEngine engine =
                execution.getExecutionEngine();

        if (status != ExecutionStatus.FAILED

                && status != ExecutionStatus.TIMED_OUT

                && status != ExecutionStatus.RETRY_SCHEDULED) {

            return Decision.INELIGIBLE;
        }

        if (engine != ExecutionEngine.LOCAL

                && engine != ExecutionEngine.DISTRIBUTED) {

            return Decision.INELIGIBLE;
        }

        Integer maxRetries =
                execution.getMaxRetries();

        if (maxRetries == null

                || maxRetries < 0

                || maxRetries >
                    ExecutionRetryEligibilityPolicy.MAX_RETRIES

                || execution.getAttemptCount() < 1

                || !ExecutionRetryEligibilityPolicy
                        .hasRemainingAttempts(
                                execution.getAttemptCount(),
                                maxRetries
                        )) {

            return Decision.INELIGIBLE;
        }

        if (execution.getStartedAt() == null

                || execution.getStartedAt().isAfter(now)

                || execution.getCompletedAt() != null

                || execution.getCancellationRequestedAt()
                    != null

                || execution.getResultPayload() != null) {

            return Decision.INELIGIBLE;
        }

        if (engine == ExecutionEngine.LOCAL

                && !hasRetryableLocalFailure(
                        execution
                )) {

            return Decision.INELIGIBLE;
        }

        /*
         * Distributed failure eligibility depends on
         * durable attempt, lease and result receipt
         * records, not merely an error string.
         *
         * The distributed coordinator must perform
         * those authoritative validations.
         */

        if (status == ExecutionStatus.RETRY_SCHEDULED) {

            Instant nextRetryAt =
                    execution.getNextRetryAt();

            Instant availableAt =
                    execution.getAvailableAt();

            if (nextRetryAt == null

                    || availableAt == null

                    || !nextRetryAt.equals(
                            availableAt
                    )) {

                return Decision.INELIGIBLE;
            }

            return ExecutionRetryTimestampPolicy.isDue(
                    nextRetryAt,
                    availableAt,
                    now
            )

                    ? Decision.REQUEUE_RETRY

                    : Decision.RETRY_NOT_DUE;
        }

        if (execution.getNextRetryAt() != null) {

            return Decision.INELIGIBLE;
        }

        return Decision.SCHEDULE_RETRY;
    }

    private static boolean hasRetryableLocalFailure(
            JobExecution execution
    ) {

        String error =
                execution.getErrorMessage();

        if (error == null) {

            return false;
        }

        return switch (execution.getStatus()) {

            case FAILED ->

                    error.startsWith(
                            "TRANSIENT_FAILURE:"
                    );

            case TIMED_OUT ->

                    error.startsWith(
                            "TIMED_OUT:"
                    );

            case RETRY_SCHEDULED ->

                    error.startsWith(
                            "TRANSIENT_FAILURE:"
                    )

                    || error.startsWith(
                            "TIMED_OUT:"
                    );

            default -> false;
        };
    }
}
