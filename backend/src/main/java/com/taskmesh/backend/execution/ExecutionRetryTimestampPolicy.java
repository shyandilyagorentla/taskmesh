package com.taskmesh.backend.execution;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Objects;

/**
 * Shared retry timestamp calculation and due-time validation.
 *
 * The caller must persist the calculated retry timestamp
 * in the same transaction as the lifecycle transition.
 *
 * Existing persisted retry timestamps must not be recalculated.
 */
public final class ExecutionRetryTimestampPolicy {

    private ExecutionRetryTimestampPolicy() {
    }

    public static Instant nextRetryAt(
            ExecutionRetryConfiguration configuration,
            int completedAttemptNumber,
            Instant referenceTime
    ) {

        Instant now = Objects.requireNonNull(
                referenceTime,
                "Retry reference time is required"
        ).truncatedTo(ChronoUnit.MICROS);

        int delaySeconds =
                ExecutionRetryDelayPolicy.delaySeconds(
                        configuration,
                        completedAttemptNumber
                );

        return now.plusSeconds(delaySeconds);
    }

    public static boolean isDue(
            Instant nextRetryAt,
            Instant availableAt,
            Instant referenceTime
    ) {

        Instant now = Objects.requireNonNull(
                referenceTime,
                "Retry reference time is required"
        ).truncatedTo(ChronoUnit.MICROS);

        if (nextRetryAt == null
                || availableAt == null) {

            return false;
        }

        return !nextRetryAt.isAfter(now)
                && !availableAt.isAfter(now);
    }
}
