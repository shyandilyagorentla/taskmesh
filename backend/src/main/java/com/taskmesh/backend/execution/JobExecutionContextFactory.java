package com.taskmesh.backend.execution;

import com.taskmesh.common.execution.ExecutionControl;
import com.taskmesh.common.execution.JobExecutionContext;

import java.time.Duration;
import java.util.Objects;

public final class JobExecutionContextFactory {

    private JobExecutionContextFactory() {
    }

    public static JobExecutionContext fromClaim(
            ExecutionLifecycleService.ClaimedExecution claim
    ) {

        Objects.requireNonNull(claim);

        ExecutionControl control =
                new ExecutionControl(
                        Duration.ofSeconds(
                                claim.timeoutSeconds()
                        )
                );

        return new JobExecutionContext(
                claim.executionId(),
                claim.jobId(),
                claim.jobType(),
                claim.priority(),
                claim.payload(),
                claim.attemptNumber(),
                claim.startedAt(),
                control
        );
    }
}
