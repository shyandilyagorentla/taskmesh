package com.taskmesh.backend.worker;

import com.taskmesh.common.domain.JobType;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

import java.util.List;
import java.util.UUID;

public record WorkerRegistrationRequest(

        @NotBlank
        @Pattern(regexp = "[A-Za-z0-9][A-Za-z0-9._-]{0,99}")
        String workerId,

        @NotNull
        UUID instanceId,

        @NotBlank
        @Size(max = 150)
        String workerName,

        @Size(max = 255)
        String hostname,

        @NotBlank
        @Size(max = 50)
        String softwareVersion,

        @Min(1)
        @Max(64)
        int maxConcurrentJobs,

        @Min(1)
        @Max(300)
        int heartbeatIntervalSeconds,

        @NotNull
        @Size(min = 1, max = 6)
        List<@NotNull JobType> supportedJobTypes

) {}
