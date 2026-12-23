package com.taskmesh.common.execution;

import com.taskmesh.common.domain.JobType;
import com.taskmesh.common.domain.JobPriority;

import java.time.Instant;
import java.time.Duration;

import java.util.Map;
import java.util.Objects;
import java.util.UUID;

public record WorkerExecutionGrant(

        UUID assignmentEventId,

        UUID executionId,

        long jobId,

        long attemptId,

        int attemptNumber,

        String workerId,

        UUID workerInstanceId,

        long fencingToken,

        long executionVersion,

        JobType jobType,

        JobPriority priority,

        Map<String, Object> payload,

        int timeoutSeconds,

        Instant startedAt,

        Instant leaseExpiresAt

) {

    private static final UUID NIL_UUID =
            new UUID(0L, 0L);

    public WorkerExecutionGrant {

        requireUuid(
                assignmentEventId,
                "assignmentEventId"
        );

        requireUuid(
                executionId,
                "executionId"
        );

        requireUuid(
                workerInstanceId,
                "workerInstanceId"
        );

        if (jobId <= 0 || attemptId <= 0) {

            throw new IllegalArgumentException(
                    "Job and attempt IDs must be positive"
            );
        }

        if (attemptNumber < 1 || attemptNumber > 11) {

            throw new IllegalArgumentException(
                    "Invalid execution attempt number"
            );
        }

        if (workerId == null
                || !workerId.matches(
                        "[A-Za-z0-9][A-Za-z0-9._-]{0,99}"
                )) {

            throw new IllegalArgumentException(
                    "Invalid execution grant worker ID"
            );
        }

        if (fencingToken <= 0) {

            throw new IllegalArgumentException(
                    "Fencing token must be positive"
            );
        }

        if (executionVersion < 0) {

            throw new IllegalArgumentException(
                    "Execution version must not be negative"
            );
        }

        Objects.requireNonNull(jobType);
        Objects.requireNonNull(priority);
        Objects.requireNonNull(startedAt);
        Objects.requireNonNull(leaseExpiresAt);

        if (timeoutSeconds < 1
                || timeoutSeconds > 86400) {

            throw new IllegalArgumentException(
                    "Execution timeout must be between 1 and 86400 seconds"
            );
        }

        if (!leaseExpiresAt.isAfter(startedAt)) {

            throw new IllegalArgumentException(
                    "Lease expiry must follow execution start"
            );
        }

        // Validate that the execution deadline
        // can be represented as an Instant.
        startedAt.plusSeconds(timeoutSeconds);

        payload = JsonValueSnapshot.copyObject(
                payload
        );
    }

    public boolean targets(
            String expectedWorkerId,
            UUID expectedInstanceId
    ) {

        return workerId.equals(expectedWorkerId)
                && workerInstanceId.equals(
                        expectedInstanceId
                );
    }

    public Instant executionDeadline() {

        return startedAt.plusSeconds(
                timeoutSeconds
        );
    }

    public Instant effectiveDeadline() {

        Instant deadline = executionDeadline();

        return leaseExpiresAt.isBefore(deadline)
                ? leaseExpiresAt
                : deadline;
    }

    public boolean isWithinTimeBudget(
            Instant referenceTime
    ) {

        Objects.requireNonNull(referenceTime);

        return !referenceTime.isBefore(startedAt)
                && referenceTime.isBefore(
                        effectiveDeadline()
                );
    }

    public Duration remainingBudget(
            Instant referenceTime
    ) {

        if (!isWithinTimeBudget(referenceTime)) {

            return Duration.ZERO;
        }

        return Duration.between(
                referenceTime,
                effectiveDeadline()
        );
    }

    private static void requireUuid(
            UUID value,
            String field
    ) {

        if (value == null || NIL_UUID.equals(value)) {

            throw new IllegalArgumentException(
                    "Invalid execution grant UUID: " + field
            );
        }
    }
}
