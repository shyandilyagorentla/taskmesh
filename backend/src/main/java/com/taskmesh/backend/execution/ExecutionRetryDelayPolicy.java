package com.taskmesh.backend.execution;

import java.util.Objects;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.IntUnaryOperator;

/**
 * Bounded execution retry delay calculation.
 *
 * Supports fixed delays, exponential backoff and
 * bounded additive jitter.
 *
 * This component performs no database operations,
 * sleeping or execution state mutations.
 */
public final class ExecutionRetryDelayPolicy {

    private ExecutionRetryDelayPolicy() {
    }

    public static int baseDelaySeconds(
            ExecutionRetryConfiguration configuration,
            int completedAttemptNumber
    ) {

        Objects.requireNonNull(
                configuration,
                "Retry configuration is required"
        );

        if (completedAttemptNumber < 1) {

            throw new IllegalArgumentException(
                    "Retry requires a completed execution attempt"
            );
        }

        if (!configuration.hasRemainingAttempts(
                completedAttemptNumber
        )) {

            throw new IllegalArgumentException(
                    "Execution retry allowance exhausted"
            );
        }

        return switch (configuration.strategy()) {

            case FIXED ->
                    configuration.initialDelaySeconds();

            case EXPONENTIAL ->
                    exponentialDelay(
                            configuration.initialDelaySeconds(),
                            configuration.maxDelaySeconds(),
                            completedAttemptNumber
                    );
        };
    }

    public static int delaySeconds(
            ExecutionRetryConfiguration configuration,
            int completedAttemptNumber
    ) {

        return delaySeconds(
                configuration,
                completedAttemptNumber,
                bound -> ThreadLocalRandom.current()
                        .nextInt(bound)
        );
    }

    /**
     * Package-private randomness injection enables
     * deterministic boundary testing.
     */
    static int delaySeconds(
            ExecutionRetryConfiguration configuration,
            int completedAttemptNumber,
            IntUnaryOperator randomBelow
    ) {

        Objects.requireNonNull(
                randomBelow,
                "Randomness source is required"
        );

        int base = baseDelaySeconds(
                configuration,
                completedAttemptNumber
        );

        int maximumJitter = maximumJitterSeconds(
                configuration,
                base
        );

        if (maximumJitter == 0) {

            return base;
        }

        int jitter = randomBelow.applyAsInt(
                maximumJitter + 1
        );

        if (jitter < 0 || jitter > maximumJitter) {

            throw new IllegalStateException(
                    "Randomness source returned an invalid jitter"
            );
        }

        return Math.addExact(base, jitter);
    }

    private static int maximumJitterSeconds(
            ExecutionRetryConfiguration configuration,
            int base
    ) {

        int percentage = configuration.jitterPercent();

        if (percentage == 0) {

            return 0;
        }

        long percentageLimit =
                (long) base * percentage / 100L;

        int remainingCapacity =
                configuration.maxDelaySeconds() - base;

        return (int) Math.min(
                percentageLimit,
                remainingCapacity
        );
    }

    private static int exponentialDelay(
            int initialDelay,
            int maximumDelay,
            int completedAttemptNumber
    ) {

        int delay = initialDelay;

        for (int attempt = 1;
             attempt < completedAttemptNumber;
             attempt++) {

            if (delay >= maximumDelay) {

                return maximumDelay;
            }

            delay = (int) Math.min(
                    (long) maximumDelay,
                    (long) delay * 2L
            );
        }

        return delay;
    }
}
