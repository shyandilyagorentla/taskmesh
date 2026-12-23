package com.taskmesh.backend.worker;

import com.taskmesh.common.domain.JobType;
import com.taskmesh.common.domain.WorkerStatus;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record WorkerRegistrationResponse(

        Long id,

        String workerId,

        UUID instanceId,

        String workerName,

        WorkerStatus status,

        int maxConcurrentJobs,

        int activeJobs,

        int heartbeatIntervalSeconds,

        List<JobType> supportedJobTypes,

        Instant registeredAt

) {}
