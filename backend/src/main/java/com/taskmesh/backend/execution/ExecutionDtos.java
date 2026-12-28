package com.taskmesh.backend.execution;

import com.taskmesh.common.domain.*;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Size;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.PositiveOrZero;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

public final class ExecutionDtos {

    private ExecutionDtos() {
    }

    public record ExecutionResponse(
            UUID executionId,
            Long jobId,
            Long scheduleId,
            Long triggeredBy,
            TriggerType triggerType,
            ExecutionStatus status,
            JobType jobType,
            JobPriority priority,
            Map<String, Object> payload,
            Integer timeoutSeconds,
            Integer maxRetries,
            Integer retryDelaySeconds,
            int attemptCount,
            Instant scheduledAt,
            Instant availableAt,
            Instant queuedAt,
            Instant startedAt,
            Instant completedAt,
            Instant nextRetryAt,
            Object resultPayload,
            String errorMessage,
            Instant cancellationRequestedAt,
            Instant createdAt,
            Instant updatedAt,
            Long version,
            RetryStrategy retryStrategy,
            int retryMaxDelaySeconds,
            int retryJitterPercent
    ) {

        public ExecutionResponse(
                UUID executionId,
                Long jobId,
                Long scheduleId,
                Long triggeredBy,
                TriggerType triggerType,
                ExecutionStatus status,
                JobType jobType,
                JobPriority priority,
                Map<String, Object> payload,
                Integer timeoutSeconds,
                Integer maxRetries,
                Integer retryDelaySeconds,
                int attemptCount,
                Instant scheduledAt,
                Instant availableAt,
                Instant queuedAt,
                Instant startedAt,
                Instant completedAt,
                Instant nextRetryAt,
                Object resultPayload,
                String errorMessage,
                Instant cancellationRequestedAt,
                Instant createdAt,
                Instant updatedAt,
                Long version
        ) {

            this(
                    executionId,
                    jobId,
                    scheduleId,
                    triggeredBy,
                    triggerType,
                    status,
                    jobType,
                    priority,
                    payload,
                    timeoutSeconds,
                    maxRetries,
                    retryDelaySeconds,
                    attemptCount,
                    scheduledAt,
                    availableAt,
                    queuedAt,
                    startedAt,
                    completedAt,
                    nextRetryAt,
                    resultPayload,
                    errorMessage,
                    cancellationRequestedAt,
                    createdAt,
                    updatedAt,
                    version,
                    RetryStrategy.FIXED,
                    3600,
                    0
            );
        }
    }

    public record ExecutionPageResponse(
            List<ExecutionResponse> content,
            int page,
            int size,
            long totalElements,
            int totalPages,
            boolean first,
            boolean last
    ) {
    }

    public record ManualRetryRequest(
            @NotNull
            @PositiveOrZero
            Long expectedVersion
    ) {
    }

    public static final int MAX_ADMIN_BATCH_SIZE = 50;

    public record AdminCancellationItem(

            @NotNull
            UUID executionId,

            @NotNull
            @PositiveOrZero
            Long expectedVersion

    ) {
    }

    public record AdminCancellationRequest(

            @NotNull
            @Size(min = 1, max = MAX_ADMIN_BATCH_SIZE)
            List<@NotNull @Valid AdminCancellationItem>
                    executions

    ) {
    }

    public record AdminCancellationResponse(

            Long jobId,

            List<ExecutionResponse> executions

    ) {

        public AdminCancellationResponse {

            executions = List.copyOf(executions);
        }
    }

    public record CancelExecutionRequest(

            @NotNull
            @PositiveOrZero
            Long expectedVersion

    ) {
    }
}
