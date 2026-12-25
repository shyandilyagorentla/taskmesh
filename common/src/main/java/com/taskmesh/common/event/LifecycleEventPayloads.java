package com.taskmesh.common.event;

import com.taskmesh.common.domain.*;
import com.taskmesh.common.execution.JsonValueSnapshot;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

public final class LifecycleEventPayloads {

    private LifecycleEventPayloads() {
    }

    public sealed interface Payload permits
            JobLifecycle,
            ScheduleLifecycle,
            ExecutionLifecycle,
            DeadLetterReplayLifecycle {

        Map<String, Object> toPayload();
    }

    public record JobLifecycle(

            long jobId,
            JobType jobType,
            JobStatus status,
            JobPriority priority,
            long version

    ) implements Payload {

        public JobLifecycle {

            requirePositive(jobId, "jobId");

            requireNonNegative(version, "version");

            Objects.requireNonNull(jobType);
            Objects.requireNonNull(status);
            Objects.requireNonNull(priority);
        }

        @Override
        public Map<String, Object> toPayload() {

            return Map.of(
                    "jobId", jobId,
                    "jobType", jobType.name(),
                    "status", status.name(),
                    "priority", priority.name(),
                    "version", version
            );
        }
    }

    public record ScheduleLifecycle(

            long scheduleId,
            long jobId,
            ScheduleType scheduleType,
            ScheduleStatus status,
            long totalRuns,
            Long maxRuns,
            Instant nextRunAt,
            long version

    ) implements Payload {

        public ScheduleLifecycle {

            requirePositive(
                    scheduleId,
                    "scheduleId"
            );

            requirePositive(jobId, "jobId");

            requireNonNegative(
                    totalRuns,
                    "totalRuns"
            );

            requireNonNegative(version, "version");

            Objects.requireNonNull(scheduleType);
            Objects.requireNonNull(status);

            if (maxRuns != null) {

                requirePositive(
                        maxRuns,
                        "maxRuns"
                );

                if (totalRuns > maxRuns) {

                    throw new IllegalArgumentException(
                            "Total runs exceed maximum runs"
                    );
                }
            }

            if (status != ScheduleStatus.ACTIVE
                    && nextRunAt != null) {

                throw new IllegalArgumentException(
                        "Inactive schedule cannot have a next occurrence"
                );
            }
        }

        @Override
        public Map<String, Object> toPayload() {

            Map<String, Object> payload =
                    new LinkedHashMap<>();

            payload.put("scheduleId", scheduleId);
            payload.put("jobId", jobId);

            payload.put(
                    "scheduleType",
                    scheduleType.name()
            );

            payload.put("status", status.name());
            payload.put("totalRuns", totalRuns);
            payload.put("maxRuns", maxRuns);

            payload.put(
                    "nextRunAt",
                    timestamp(nextRunAt)
            );

            payload.put("version", version);

            return JsonValueSnapshot.copyObject(
                    payload
            );
        }
    }

    public record ExecutionLifecycle(

            UUID executionId,
            long jobId,
            Long scheduleId,
            JobType jobType,
            JobPriority priority,
            TriggerType triggerType,
            ExecutionStatus status,
            int attemptCount,
            Instant scheduledAt,
            Instant completedAt,
            long version

    ) implements Payload {

        public ExecutionLifecycle {

            Objects.requireNonNull(executionId);
            Objects.requireNonNull(jobType);
            Objects.requireNonNull(priority);
            Objects.requireNonNull(triggerType);
            Objects.requireNonNull(status);
            Objects.requireNonNull(scheduledAt);

            requirePositive(jobId, "jobId");

            requireNonNegative(version, "version");

            if (attemptCount < 0
                    || attemptCount > 11) {

                throw new IllegalArgumentException(
                        "Invalid execution attempt count"
                );
            }

            if (scheduleId != null) {

                requirePositive(
                        scheduleId,
                        "scheduleId"
                );
            }

            if (triggerType == TriggerType.SCHEDULED
                    && scheduleId == null) {

                throw new IllegalArgumentException(
                        "Scheduled execution requires a schedule ID"
                );
            }

            if (triggerType != TriggerType.SCHEDULED
                    && scheduleId != null) {

                throw new IllegalArgumentException(
                        "Unexpected schedule ID"
                );
            }

            boolean terminal =
                    status == ExecutionStatus.SUCCEEDED
                    || status == ExecutionStatus.CANCELLED
                    || status == ExecutionStatus.DEAD_LETTER;

            if (terminal != (completedAt != null)) {

                throw new IllegalArgumentException(
                        "Completion timestamp does not match execution status"
                );
            }

            if (completedAt != null
                    && status != ExecutionStatus.CANCELLED
                    && completedAt.isBefore(scheduledAt)) {

                throw new IllegalArgumentException(
                        "Completion cannot precede scheduled time"
                );
            }
        }

        @Override
        public Map<String, Object> toPayload() {

            Map<String, Object> payload =
                    new LinkedHashMap<>();

            payload.put(
                    "executionId",
                    executionId.toString()
            );

            payload.put("jobId", jobId);
            payload.put("scheduleId", scheduleId);
            payload.put("jobType", jobType.name());
            payload.put("priority", priority.name());

            payload.put(
                    "triggerType",
                    triggerType.name()
            );

            payload.put("status", status.name());
            payload.put("attemptCount", attemptCount);

            payload.put(
                    "scheduledAt",
                    timestamp(scheduledAt)
            );

            payload.put(
                    "completedAt",
                    timestamp(completedAt)
            );

            payload.put("version", version);

            return JsonValueSnapshot.copyObject(
                    payload
            );
        }
    }


    /**
     * Records creation of a replacement execution
     * without changing the original terminal state.
     */
    public record DeadLetterReplayLifecycle(

            UUID executionId,

            UUID replayExecutionId,

            long jobId,

            UUID replayRequestId,

            long replayRequestedBy,

            Instant deadLetteredAt,

            Instant replayedAt,

            long deadLetterVersion

    ) implements Payload {

        public DeadLetterReplayLifecycle {

            UUID nil = new UUID(0L, 0L);

            Objects.requireNonNull(executionId);
            Objects.requireNonNull(replayExecutionId);
            Objects.requireNonNull(replayRequestId);
            Objects.requireNonNull(deadLetteredAt);
            Objects.requireNonNull(replayedAt);

            if (nil.equals(executionId)
                    || nil.equals(replayExecutionId)
                    || nil.equals(replayRequestId)) {

                throw new IllegalArgumentException(
                        "Replay identities cannot be nil"
                );
            }

            if (executionId.equals(replayExecutionId)) {

                throw new IllegalArgumentException(
                        "An execution cannot replay itself"
                );
            }

            requirePositive(jobId, "jobId");

            requirePositive(
                    replayRequestedBy,
                    "replayRequestedBy"
            );

            requirePositive(
                    deadLetterVersion,
                    "deadLetterVersion"
            );

            if (replayedAt.isBefore(deadLetteredAt)) {

                throw new IllegalArgumentException(
                        "Replay precedes terminal failure"
                );
            }
        }

        @Override
        public Map<String, Object> toPayload() {

            return Map.of(

                    "executionId",
                    executionId.toString(),

                    "replayExecutionId",
                    replayExecutionId.toString(),

                    "jobId",
                    jobId,

                    "replayRequestId",
                    replayRequestId.toString(),

                    "replayRequestedBy",
                    replayRequestedBy,

                    "deadLetteredAt",
                    deadLetteredAt.toString(),

                    "replayedAt",
                    replayedAt.toString(),

                    "deadLetterVersion",
                    deadLetterVersion
            );
        }
    }

    private static String timestamp(Instant value) {

        return value == null
                ? null
                : value.toString();
    }

    private static void requirePositive(
            long value,
            String field
    ) {

        if (value <= 0) {

            throw new IllegalArgumentException(
                    field + " must be positive"
            );
        }
    }

    private static void requireNonNegative(
            long value,
            String field
    ) {

        if (value < 0) {

            throw new IllegalArgumentException(
                    field + " cannot be negative"
            );
        }
    }
}
