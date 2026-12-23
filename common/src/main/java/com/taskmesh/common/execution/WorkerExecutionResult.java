package com.taskmesh.common.execution;

import com.taskmesh.common.domain.ExecutionStatus;

import java.time.Duration;
import java.time.Instant;

import java.util.Objects;
import java.util.UUID;

public record WorkerExecutionResult(

        UUID reportId,

        UUID assignmentEventId,

        UUID executionId,

        long jobId,

        long attemptId,

        int attemptNumber,

        String workerId,

        UUID workerInstanceId,

        long fencingToken,

        long executionVersion,

        Instant startedAt,

        Instant finishedAt,

        HandlerExecutionOutcome outcome

) {

    private static final UUID NIL_UUID =
            new UUID(0L, 0L);

    public WorkerExecutionResult {

        requireUuid(reportId, "reportId");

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

        if (attemptNumber < 1
                || attemptNumber > 11) {

            throw new IllegalArgumentException(
                    "Invalid result attempt number"
            );
        }

        if (workerId == null
                || !workerId.matches(
                        "[A-Za-z0-9][A-Za-z0-9._-]{0,99}"
                )) {

            throw new IllegalArgumentException(
                    "Invalid result worker ID"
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

        Objects.requireNonNull(startedAt);

        Objects.requireNonNull(finishedAt);

        Objects.requireNonNull(outcome);

        if (finishedAt.isBefore(startedAt)) {

            throw new IllegalArgumentException(
                    "Execution finish cannot precede start"
            );
        }
    }

    public static WorkerExecutionResult fromGrant(
            UUID reportId,
            WorkerExecutionGrant grant,
            Instant finishedAt,
            HandlerExecutionOutcome outcome
    ) {

        Objects.requireNonNull(grant);

        return new WorkerExecutionResult(
                reportId,
                grant.assignmentEventId(),
                grant.executionId(),
                grant.jobId(),
                grant.attemptId(),
                grant.attemptNumber(),
                grant.workerId(),
                grant.workerInstanceId(),
                grant.fencingToken(),
                grant.executionVersion(),
                grant.startedAt(),
                finishedAt,
                outcome
        );
    }

    public boolean matchesGrant(
            WorkerExecutionGrant grant
    ) {

        return grant != null

                && assignmentEventId.equals(
                        grant.assignmentEventId()
                )

                && executionId.equals(
                        grant.executionId()
                )

                && jobId == grant.jobId()

                && attemptId == grant.attemptId()

                && attemptNumber == grant.attemptNumber()

                && workerId.equals(grant.workerId())

                && workerInstanceId.equals(
                        grant.workerInstanceId()
                )

                && fencingToken == grant.fencingToken()

                && executionVersion
                        == grant.executionVersion()

                && startedAt.equals(grant.startedAt());
    }

    public boolean belongsTo(
            String expectedWorkerId,
            UUID expectedInstanceId
    ) {

        return workerId.equals(expectedWorkerId)

                && workerInstanceId.equals(
                        expectedInstanceId
                );
    }

    public ExecutionStatus status() {

        return outcome.status();
    }

    public boolean successful() {

        return outcome.successful();
    }

    public boolean retryable() {

        return outcome.retryable();
    }

    public Duration elapsed() {

        return Duration.between(
                startedAt,
                finishedAt
        );
    }

    private static void requireUuid(
            UUID value,
            String field
    ) {

        if (value == null
                || NIL_UUID.equals(value)) {

            throw new IllegalArgumentException(
                    "Invalid execution result UUID: "
                            + field
            );
        }
    }
}
