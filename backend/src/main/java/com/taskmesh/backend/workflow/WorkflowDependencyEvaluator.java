package com.taskmesh.backend.workflow;

import com.taskmesh.common.domain.DependencyType;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import static com.taskmesh.backend.workflow.WorkflowModels.*;

public final class WorkflowDependencyEvaluator {

    private WorkflowDependencyEvaluator() {
    }

    public enum Satisfaction {

        SATISFIED,

        PENDING,

        BLOCKED
    }

    public enum Readiness {

        READY,

        PENDING,

        BLOCKED
    }

    public record Decision(

            long jobId,

            Readiness readiness,

            List<Long> pendingPrerequisiteIds,

            List<Long> blockedPrerequisiteIds

    ) {

        public Decision {

            Objects.requireNonNull(readiness);

            pendingPrerequisiteIds =
                    List.copyOf(pendingPrerequisiteIds);

            blockedPrerequisiteIds =
                    List.copyOf(blockedPrerequisiteIds);
        }
    }

    private record Relationship(

            long jobId,

            long prerequisiteId

    ) {}

    /**
     * Evaluate a prerequisite using its durable
     * workflow-level state.
     *
     * RELEASED remains pending throughout execution
     * attempts, failures and retry scheduling.
     */
    public static Satisfaction evaluatePrerequisite(

            DependencyType dependencyType,

            WorkflowNodeStatus prerequisiteStatus,

            boolean executionBound

    ) {

        Objects.requireNonNull(dependencyType);

        Objects.requireNonNull(prerequisiteStatus);

        validateExecutionBinding(
                prerequisiteStatus,
                executionBound
        );

        return switch (prerequisiteStatus) {

            case WAITING, RELEASED ->

                    Satisfaction.PENDING;

            case SUCCEEDED ->

                    Satisfaction.SATISFIED;

            case FAILED ->

                    dependencyType == DependencyType.ON_COMPLETION

                            ? Satisfaction.SATISFIED

                            : Satisfaction.BLOCKED;

            case CANCELLED ->

                    executionBound

                            && dependencyType
                                == DependencyType.ON_COMPLETION

                            ? Satisfaction.SATISFIED

                            : Satisfaction.BLOCKED;

            case SKIPPED ->

                    Satisfaction.BLOCKED;
        };
    }

    /**
     * Evaluate waiting nodes against a single,
     * persisted workflow snapshot.
     *
     * Decisions are returned in topological order.
     *
     * A blocked prerequisite takes precedence over
     * pending prerequisites because the dependency
     * condition can no longer be satisfied.
     *
     * No speculative state transitions are performed.
     */
    public static List<Decision> evaluate(

            Run run,

            List<Node> nodes,

            List<Edge> edges

    ) {

        Objects.requireNonNull(run);

        Objects.requireNonNull(nodes);

        Objects.requireNonNull(edges);

        Objects.requireNonNull(run.status());

        if (run.id() <= 0 || run.targetJobId() <= 0) {

            throw new IllegalArgumentException(
                    "Invalid workflow identity"
            );
        }

        Map<Long, Node> byJob =
                new HashMap<>();

        Map<Long, List<Edge>> incoming =
                new HashMap<>();

        Set<Integer> positions =
                new HashSet<>();

        Set<Long> executionBindings =
                new HashSet<>();

        for (Node node : nodes) {

            Objects.requireNonNull(node);

            if (node.runId() != run.id()

                    || node.jobId() <= 0

                    || node.topologicalIndex() < 0

                    || node.status() == null

                    || node.snapshot() == null) {

                throw new IllegalArgumentException(
                        "Invalid workflow node"
                );
            }

            if (byJob.putIfAbsent(
                    node.jobId(),
                    node
            ) != null) {

                throw new IllegalArgumentException(
                        "Duplicate workflow node"
                );
            }

            if (!positions.add(
                    node.topologicalIndex()
            )) {

                throw new IllegalArgumentException(
                        "Duplicate workflow topological index"
                );
            }

            validateExecutionBinding(

                    node.status(),

                    node.executionRowId() != null
            );

            if (node.executionRowId() != null) {

                if (node.executionRowId() <= 0

                        || !executionBindings.add(
                                node.executionRowId()
                        )) {

                    throw new IllegalArgumentException(
                            "Invalid workflow execution binding"
                    );
                }
            }

            incoming.put(
                    node.jobId(),
                    new ArrayList<>()
            );
        }

        if (!byJob.containsKey(run.targetJobId())) {

            throw new IllegalArgumentException(
                    "Workflow target node unavailable"
            );
        }

        Set<Relationship> relationships =
                new HashSet<>();

        for (Edge edge : edges) {

            Objects.requireNonNull(edge);

            Node dependent =
                    byJob.get(edge.jobId());

            Node prerequisite =
                    byJob.get(edge.dependsOnJobId());

            if (edge.runId() != run.id()

                    || dependent == null

                    || prerequisite == null

                    || edge.dependencyType() == null

                    || edge.dependentIndex()
                        != dependent.topologicalIndex()

                    || edge.prerequisiteIndex()
                        != prerequisite.topologicalIndex()

                    || edge.prerequisiteIndex()
                        >= edge.dependentIndex()) {

                throw new IllegalArgumentException(
                        "Invalid workflow dependency edge"
                );
            }

            if (!relationships.add(

                    new Relationship(

                            edge.jobId(),

                            edge.dependsOnJobId()
                    )
            )) {

                throw new IllegalArgumentException(
                        "Duplicate workflow dependency edge"
                );
            }

            incoming.get(edge.jobId()).add(edge);
        }

        // Cancelling or terminal workflows must
        // never release additional nodes.

        if (run.status() != WorkflowRunStatus.RUNNING) {

            return List.of();
        }

        List<Node> ordered = nodes.stream()

                .sorted(
                        Comparator.comparingInt(
                                Node::topologicalIndex
                        )
                )

                .toList();

        List<Decision> decisions =
                new ArrayList<>();

        for (Node node : ordered) {

            if (node.status()
                    != WorkflowNodeStatus.WAITING) {

                continue;
            }

            List<Long> pending =
                    new ArrayList<>();

            List<Long> blocked =
                    new ArrayList<>();

            for (Edge edge :
                    incoming.get(node.jobId())) {

                Node prerequisite = byJob.get(
                        edge.dependsOnJobId()
                );

                Satisfaction result =
                        evaluatePrerequisite(

                                edge.dependencyType(),

                                prerequisite.status(),

                                prerequisite.executionRowId()
                                        != null
                        );

                switch (result) {

                    case PENDING ->

                            pending.add(
                                    prerequisite.jobId()
                            );

                    case BLOCKED ->

                            blocked.add(
                                    prerequisite.jobId()
                            );

                    case SATISFIED -> {
                        // No remaining prerequisite.
                    }
                }
            }

            pending.sort(Long::compareTo);

            blocked.sort(Long::compareTo);

            Readiness readiness;

            if (!blocked.isEmpty()) {

                readiness = Readiness.BLOCKED;

            } else if (!pending.isEmpty()) {

                readiness = Readiness.PENDING;

            } else {

                readiness = Readiness.READY;
            }

            decisions.add(

                    new Decision(

                            node.jobId(),

                            readiness,

                            pending,

                            blocked
                    )
            );
        }

        return List.copyOf(decisions);
    }

    private static void validateExecutionBinding(

            WorkflowNodeStatus status,

            boolean executionBound

    ) {

        boolean valid = switch (status) {

            case WAITING, SKIPPED -> !executionBound;

            case RELEASED, SUCCEEDED, FAILED -> executionBound;

            case CANCELLED -> true;
        };

        if (!valid) {

            throw new IllegalArgumentException(
                    "Inconsistent workflow node execution binding"
            );
        }
    }
}
