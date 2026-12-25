package com.taskmesh.backend.workflow;

import com.taskmesh.common.domain.DependencyType;
import com.taskmesh.common.domain.JobPriority;
import com.taskmesh.common.domain.JobType;
import com.taskmesh.common.domain.RetryStrategy;

import java.time.Instant;
import java.util.UUID;

public final class WorkflowModels {

    private WorkflowModels() {
    }

    public record Run(

            long id,

            UUID workflowId,

            UUID requestId,

            long requestedBy,

            long targetJobId,

            WorkflowRunStatus status,

            Instant cancellationRequestedAt,

            Instant completedAt,

            Instant createdAt,

            Instant updatedAt,

            long version

    ) {}

    public record JobSnapshot(

            String name,

            long jobVersion,

            JobType jobType,

            JobPriority priority,

            String payloadJson,

            int timeoutSeconds,

            int maxRetries,

            int retryDelaySeconds,

            RetryStrategy retryStrategy,

            int retryMaxDelaySeconds,

            int retryJitterPercent

    ) {}

    public record Node(

            long runId,

            long jobId,

            int topologicalIndex,

            JobSnapshot snapshot,

            WorkflowNodeStatus status,

            Long executionRowId,

            Instant releasedAt,

            Instant completedAt,

            Instant createdAt,

            Instant updatedAt,

            long version

    ) {}

    public record Edge(

            long runId,

            long jobId,

            long dependsOnJobId,

            int dependentIndex,

            int prerequisiteIndex,

            DependencyType dependencyType,

            Instant createdAt

    ) {}
}
