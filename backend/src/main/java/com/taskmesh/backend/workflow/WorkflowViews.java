package com.taskmesh.backend.workflow;

import com.taskmesh.common.domain.DependencyType;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public final class WorkflowViews {

    private WorkflowViews() {
    }

    public record RunResponse(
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
    ) {

        public static RunResponse from(
                WorkflowModels.Run run
        ) {

            return new RunResponse(
                    run.workflowId(),
                    run.requestId(),
                    run.requestedBy(),
                    run.targetJobId(),
                    run.status(),
                    run.cancellationRequestedAt(),
                    run.completedAt(),
                    run.createdAt(),
                    run.updatedAt(),
                    run.version()
            );
        }
    }

    public record NodeResponse(
            long jobId,
            int topologicalIndex,
            WorkflowModels.JobSnapshot snapshot,
            WorkflowNodeStatus status,
            UUID executionId,
            Instant releasedAt,
            Instant completedAt,
            long version
    ) {

        public static NodeResponse from(
                WorkflowModels.Node node,
                UUID executionId
        ) {

            return new NodeResponse(
                    node.jobId(),
                    node.topologicalIndex(),
                    node.snapshot(),
                    node.status(),
                    executionId,
                    node.releasedAt(),
                    node.completedAt(),
                    node.version()
            );
        }
    }

    public record EdgeResponse(
            long jobId,
            long dependsOnJobId,
            int dependentIndex,
            int prerequisiteIndex,
            DependencyType dependencyType
    ) {

        public static EdgeResponse from(
                WorkflowModels.Edge edge
        ) {

            return new EdgeResponse(
                    edge.jobId(),
                    edge.dependsOnJobId(),
                    edge.dependentIndex(),
                    edge.prerequisiteIndex(),
                    edge.dependencyType()
            );
        }
    }

    public record GraphResponse(
            RunResponse workflow,
            List<NodeResponse> nodes,
            List<EdgeResponse> edges
    ) {

        public GraphResponse {

            nodes = List.copyOf(nodes);
            edges = List.copyOf(edges);
        }
    }

    public record RunPage(
            List<RunResponse> items,
            Long nextCursor
    ) {

        public RunPage {

            items = List.copyOf(items);
        }
    }
}
