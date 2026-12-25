package com.taskmesh.backend.execution;

import com.taskmesh.common.domain.RetryStrategy;

import java.util.Objects;

/**
 * Immutable retry configuration for an execution.
 *
 * Configuration is independent of execution ownership,
 * scheduling and database transactions.
 */
public record ExecutionRetryConfiguration(

        RetryStrategy strategy,

        int maxRetries,

        int initialDelaySeconds,

        int maxDelaySeconds,

        int jitterPercent

) {

    public static final int MIN_DELAY_SECONDS = 1;

    public static final int MAX_DELAY_SECONDS = 3600;

    public static final int MAX_JITTER_PERCENT = 50;

    public ExecutionRetryConfiguration {

        Objects.requireNonNull(
                strategy,
                "Retry strategy is required"
        );

        ExecutionRetryEligibilityPolicy.maximumAttempts(
                maxRetries
        );

        if (initialDelaySeconds < MIN_DELAY_SECONDS
                || initialDelaySeconds > MAX_DELAY_SECONDS) {

            throw new IllegalArgumentException(
                    "Initial retry delay must be between 1 and 3600 seconds"
            );
        }

        if (maxDelaySeconds < MIN_DELAY_SECONDS
                || maxDelaySeconds > MAX_DELAY_SECONDS) {

            throw new IllegalArgumentException(
                    "Maximum retry delay must be between 1 and 3600 seconds"
            );
        }

        if (maxDelaySeconds < initialDelaySeconds) {

            throw new IllegalArgumentException(
                    "Maximum retry delay cannot be below initial delay"
            );
        }

        if (jitterPercent < 0
                || jitterPercent > MAX_JITTER_PERCENT) {

            throw new IllegalArgumentException(
                    "Retry jitter must be between 0 and 50 percent"
            );
        }

        if (strategy == RetryStrategy.FIXED
                && jitterPercent != 0) {

            throw new IllegalArgumentException(
                    "Fixed retry strategy does not support jitter"
            );
        }
    }

    public static ExecutionRetryConfiguration fixed(
            int maxRetries,
            int delaySeconds
    ) {

        return new ExecutionRetryConfiguration(

                RetryStrategy.FIXED,

                maxRetries,

                delaySeconds,

                MAX_DELAY_SECONDS,

                0
        );
    }

    public int maximumAttempts() {

        return ExecutionRetryEligibilityPolicy.maximumAttempts(
                maxRetries
        );
    }

    public boolean hasRemainingAttempts(
            int attemptCount
    ) {

        return ExecutionRetryEligibilityPolicy.hasRemainingAttempts(
                attemptCount,
                maxRetries
        );
    }
}
