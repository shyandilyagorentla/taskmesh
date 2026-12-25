package com.taskmesh.backend.job;

import com.taskmesh.common.domain.JobType;
import com.taskmesh.common.domain.JobPriority;
import com.taskmesh.common.domain.JobStatus;
import com.taskmesh.common.domain.RetryStrategy;

import jakarta.validation.Valid;
import jakarta.validation.constraints.*;

import java.time.Instant;
import java.util.List;
import java.util.Map;

public final class JobDtos {

    private JobDtos() {
    }

    public record JobConfigRequest(

            @NotBlank
            @Size(max = 150)
            String name,

            @Size(max = 2000)
            String description,

            @NotNull
            JobType jobType,

            @NotNull
            JobPriority priority,

            @NotNull
            Map<String, Object> payload,

            @NotNull
            @Min(1)
            @Max(86400)
            Integer timeoutSeconds,

            @NotNull
            @Min(0)
            @Max(10)
            Integer maxRetries,

            @NotNull
            @Min(1)
            @Max(3600)
            Integer retryDelaySeconds,

            RetryStrategy retryStrategy,

            @Min(1)
            @Max(3600)
            Integer retryMaxDelaySeconds,

            @Min(0)
            @Max(50)
            Integer retryJitterPercent

    ) {

        public JobConfigRequest(
                String name,
                String description,
                JobType jobType,
                JobPriority priority,
                Map<String, Object> payload,
                Integer timeoutSeconds,
                Integer maxRetries,
                Integer retryDelaySeconds
        ) {

            this(
                    name,
                    description,
                    jobType,
                    priority,
                    payload,
                    timeoutSeconds,
                    maxRetries,
                    retryDelaySeconds,
                    null,
                    null,
                    null
            );
        }
    }

    public record UpdateJobRequest(

            @NotNull
            @Valid
            JobConfigRequest configuration,

            @NotNull
            @PositiveOrZero
            Long expectedVersion

    ) {
    }

    public record JobLifecycleRequest(

            @NotNull
            @PositiveOrZero
            Long expectedVersion

    ) {
    }

    public record JobResponse(
            Long id,
            Long createdBy,
            String name,
            String description,
            JobType jobType,
            JobStatus status,
            JobPriority priority,
            Map<String, Object> payload,
            int timeoutSeconds,
            int maxRetries,
            int retryDelaySeconds,
            Instant createdAt,
            Instant updatedAt,
            Long version,
            RetryStrategy retryStrategy,
            int retryMaxDelaySeconds,
            int retryJitterPercent
    ) {

        public JobResponse(
                Long id,
                Long createdBy,
                String name,
                String description,
                JobType jobType,
                JobStatus status,
                JobPriority priority,
                Map<String, Object> payload,
                int timeoutSeconds,
                int maxRetries,
                int retryDelaySeconds,
                Instant createdAt,
                Instant updatedAt,
                Long version
        ) {

            this(
                    id,
                    createdBy,
                    name,
                    description,
                    jobType,
                    status,
                    priority,
                    payload,
                    timeoutSeconds,
                    maxRetries,
                    retryDelaySeconds,
                    createdAt,
                    updatedAt,
                    version,
                    RetryStrategy.FIXED,
                    3600,
                    0
            );
        }
    }

    public record JobQuery(
            String search,
            JobStatus status,
            JobType jobType,
            JobPriority priority,
            Long createdBy,
            int page,
            int size,
            String sortBy,
            String direction
    ) {
    }

    public record JobPageResponse(
            List<JobResponse> content,
            int page,
            int size,
            long totalElements,
            int totalPages,
            boolean first,
            boolean last
    ) {
    }
}
