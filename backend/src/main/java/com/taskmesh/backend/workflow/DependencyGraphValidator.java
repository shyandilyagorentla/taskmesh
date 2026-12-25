package com.taskmesh.backend.workflow;

import com.taskmesh.common.domain.DependencyType;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Set;

/**
 * Validates directed job dependency graphs and produces
 * deterministic prerequisite-first topological ordering.
 *
 * An edge points from dependsOnJobId to jobId.
 *
 * Disabled relationships are structurally validated
 * but do not participate in cycle detection.
 */
public final class DependencyGraphValidator {

    private DependencyGraphValidator() {
    }

    public record Edge(
            long jobId,
            long dependsOnJobId,
            DependencyType dependencyType,
            boolean enabled
    ) {

        public Edge {

            if (jobId <= 0 || dependsOnJobId <= 0) {

                throw new IllegalArgumentException(
                        "Dependency job IDs must be positive"
                );
            }

            if (jobId == dependsOnJobId) {

                throw new IllegalArgumentException(
                        "Self-dependency is not permitted"
                );
            }

            if (dependencyType == null) {

                throw new IllegalArgumentException(
                        "Dependency type is required"
                );
            }
        }
    }

    private record Relationship(
            long jobId,
            long dependsOnJobId
    ) {}

    public static List<Long> topologicalOrder(
            Collection<Long> jobIds,
            Collection<Edge> dependencies
    ) {

        if (jobIds == null || dependencies == null) {

            throw new IllegalArgumentException(
                    "Graph nodes and dependencies are required"
            );
        }

        Map<Long, Integer> inDegree =
                new HashMap<>();

        Map<Long, List<Long>> outgoing =
                new HashMap<>();

        for (Long jobId : jobIds) {

            if (jobId == null || jobId <= 0) {

                throw new IllegalArgumentException(
                        "Graph job IDs must be positive"
                );
            }

            if (inDegree.putIfAbsent(jobId, 0) != null) {

                throw new IllegalArgumentException(
                        "Duplicate graph job ID: " + jobId
                );
            }

            outgoing.put(
                    jobId,
                    new ArrayList<>()
            );
        }

        Set<Relationship> relationships =
                new HashSet<>();

        for (Edge dependency : dependencies) {

            if (dependency == null) {

                throw new IllegalArgumentException(
                        "Dependency must not be null"
                );
            }

            long dependent = dependency.jobId();

            long prerequisite =
                    dependency.dependsOnJobId();

            if (!inDegree.containsKey(dependent)

                    || !inDegree.containsKey(
                            prerequisite
                    )) {

                throw new IllegalArgumentException(
                        "Dependency references an unknown job"
                );
            }

            Relationship relationship =
                    new Relationship(
                            dependent,
                            prerequisite
                    );

            if (!relationships.add(relationship)) {

                throw new IllegalArgumentException(
                        "Duplicate dependency relationship: "
                                + prerequisite
                                + " -> "
                                + dependent
                );
            }

            if (!dependency.enabled()) {

                continue;
            }

            outgoing.get(prerequisite)
                    .add(dependent);

            inDegree.merge(
                    dependent,
                    1,
                    Integer::sum
            );
        }

        // Choose the smallest available job ID.
        // This makes the result independent of
        // database row and collection iteration order.

        PriorityQueue<Long> ready =
                new PriorityQueue<>();

        inDegree.forEach((jobId, degree) -> {

            if (degree == 0) {

                ready.add(jobId);
            }
        });

        List<Long> ordered =
                new ArrayList<>(inDegree.size());

        while (!ready.isEmpty()) {

            long prerequisite = ready.remove();

            ordered.add(prerequisite);

            for (long dependent :
                    outgoing.get(prerequisite)) {

                int remaining = inDegree.merge(
                        dependent,
                        -1,
                        Integer::sum
                );

                if (remaining == 0) {

                    ready.add(dependent);
                }
            }
        }

        if (ordered.size() != inDegree.size()) {

            List<Long> blocked = inDegree.entrySet()
                    .stream()
                    .filter(entry -> entry.getValue() > 0)
                    .map(Map.Entry::getKey)
                    .sorted()
                    .limit(12)
                    .toList();

            throw new IllegalArgumentException(
                    "Dependency cycle detected; "
                            + "blocked job IDs include: "
                            + blocked
            );
        }

        return List.copyOf(ordered);
    }
}
