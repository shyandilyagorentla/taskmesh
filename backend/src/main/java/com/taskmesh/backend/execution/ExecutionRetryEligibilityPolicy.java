package com.taskmesh.backend.execution;

import com.taskmesh.common.execution.JobHandlerException.Code;

import java.util.Objects;

/**
 * Shared execution retry eligibility rules.
 *
 * The initial execution attempt does not consume a retry.
 * Durable ownership and lifecycle validation remain the
 * responsibility of the calling service.
 */
public final class ExecutionRetryEligibilityPolicy {

    public static final int MAX_RETRIES = 10;

    private ExecutionRetryEligibilityPolicy() {
    }

    public static int maximumAttempts(int maxRetries) {

        if (maxRetries < 0 || maxRetries > MAX_RETRIES) {

            throw new IllegalArgumentException(
                    "Maximum retries must be between 0 and 10"
            );
        }

        return maxRetries + 1;
    }

    public static boolean hasRemainingAttempts(
            int attemptCount,
            int maxRetries
    ) {

        if (attemptCount < 0) {

            throw new IllegalArgumentException(
                    "Attempt count cannot be negative"
            );
        }

        return attemptCount < maximumAttempts(maxRetries);
    }

    public static boolean canRetry(
            Code failureCode,
            int attemptCount,
            int maxRetries
    ) {

        Objects.requireNonNull(failureCode);

        if (attemptCount < 1) {

            throw new IllegalArgumentException(
                    "Retry requires an existing execution attempt"
            );
        }

        boolean remaining = hasRemainingAttempts(
                attemptCount,
                maxRetries
        );

        return failureCode.isRetryable() && remaining;
    }

    public static int remainingAttempts(
            int attemptCount,
            int maxRetries
    ) {

        if (attemptCount < 0) {

            throw new IllegalArgumentException(
                    "Attempt count cannot be negative"
            );
        }

        return Math.max(
                0,
                maximumAttempts(maxRetries) - attemptCount
        );
    }
}
