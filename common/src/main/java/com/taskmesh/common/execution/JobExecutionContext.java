package com.taskmesh.common.execution;

import com.taskmesh.common.domain.JobPriority;
import com.taskmesh.common.domain.JobType;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

public record JobExecutionContext(

        UUID executionId,

        long jobId,

        JobType jobType,

        JobPriority priority,

        Map<String, Object> payload,

        int attemptNumber,

        Instant startedAt,

        ExecutionControl control

) {

    public JobExecutionContext {

        Objects.requireNonNull(executionId);
        Objects.requireNonNull(jobType);
        Objects.requireNonNull(priority);
        Objects.requireNonNull(startedAt);
        Objects.requireNonNull(control);

        if (jobId < 1) {

            throw new IllegalArgumentException(
                    "Job ID must be positive"
            );
        }

        if (attemptNumber < 1
                || attemptNumber > 11) {

            throw new IllegalArgumentException(
                    "Attempt number must be between 1 and 11"
            );
        }

        payload = JsonValueSnapshot.copyObject(payload);
    }

    public void checkpoint() {

        control.check();
    }
}
