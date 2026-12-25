package com.taskmesh.backend.workflow;

import com.taskmesh.common.domain.DependencyType;
import com.taskmesh.common.domain.ExecutionStatus;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.*;

class DependencyGraphValidatorTest {

    private static DependencyGraphValidator.Edge edge(
            long dependent,
            long prerequisite
    ) {

        return new DependencyGraphValidator.Edge(
                dependent,
                prerequisite,
                DependencyType.ON_SUCCESS,
                true
        );
    }

    private static List<Long> order(
            List<Long> jobs,
            List<DependencyGraphValidator.Edge> edges
    ) {

        return DependencyGraphValidator.topologicalOrder(
                jobs,
                edges
        );
    }

    @Test
    void shouldAcceptEmptyGraph() {

        assertEquals(
                List.of(),
                order(List.of(), List.of())
        );
    }

    @Test
    void shouldOrderIndependentJobsDeterministically() {

        assertEquals(
                List.of(1L, 2L, 3L, 4L),
                order(
                        List.of(4L, 2L, 1L, 3L),
                        List.of()
                )
        );
    }

    @Test
    void shouldPlacePrerequisiteBeforeDependent() {

        assertEquals(
                List.of(3L, 2L, 1L),

                order(
                        List.of(1L, 2L, 3L),

                        List.of(
                                edge(1, 2),
                                edge(2, 3)
                        )
                )
        );
    }

    @Test
    void shouldAcceptDiamondDependencyGraph() {

        assertEquals(
                List.of(1L, 2L, 3L, 4L),

                order(
                        List.of(4L, 3L, 2L, 1L),

                        List.of(
                                edge(2, 1),
                                edge(3, 1),
                                edge(4, 2),
                                edge(4, 3)
                        )
                )
        );
    }

    @Test
    void shouldAcceptDisconnectedComponents() {

        assertEquals(
                List.of(1L, 2L, 3L, 4L, 5L),

                order(
                        List.of(5L, 4L, 3L, 2L, 1L),

                        List.of(
                                edge(2, 1),
                                edge(4, 3)
                        )
                )
        );
    }

    @Test
    void shouldIncludeBothDependencyTypesInGraph() {

        var completion =
                new DependencyGraphValidator.Edge(
                        3,
                        2,
                        DependencyType.ON_COMPLETION,
                        true
                );

        assertEquals(
                List.of(1L, 2L, 3L),

                order(
                        List.of(3L, 2L, 1L),

                        List.of(
                                edge(2, 1),
                                completion
                        )
                )
        );
    }

    @Test
    void shouldRejectSelfDependencies() {

        for (boolean enabled :
                new boolean[]{true, false}) {

            assertThrows(
                    IllegalArgumentException.class,

                    () -> new DependencyGraphValidator.Edge(
                            1,
                            1,
                            DependencyType.ON_SUCCESS,
                            enabled
                    )
            );
        }
    }

    @Test
    void shouldRejectDuplicateRelationships() {

        var duplicate =
                new DependencyGraphValidator.Edge(
                        2,
                        1,
                        DependencyType.ON_COMPLETION,
                        false
                );

        assertThrows(
                IllegalArgumentException.class,

                () -> order(
                        List.of(1L, 2L),

                        List.of(
                                edge(2, 1),
                                duplicate
                        )
                )
        );

        assertThrows(
                IllegalArgumentException.class,

                () -> order(
                        List.of(1L, 2L),

                        List.of(
                                edge(2, 1),
                                edge(2, 1)
                        )
                )
        );
    }

    @Test
    void shouldRejectDirectCycle() {

        var failure = assertThrows(
                IllegalArgumentException.class,

                () -> order(
                        List.of(1L, 2L),

                        List.of(
                                edge(2, 1),
                                edge(1, 2)
                        )
                )
        );

        assertTrue(
                failure.getMessage()
                        .contains("cycle detected")
        );
    }

    @Test
    void shouldRejectIndirectCycle() {

        assertThrows(
                IllegalArgumentException.class,

                () -> order(
                        List.of(1L, 2L, 3L, 4L),

                        List.of(
                                edge(2, 1),
                                edge(3, 2),
                                edge(4, 3),
                                edge(1, 4)
                        )
                )
        );
    }

    @Test
    void shouldRejectCycleInDisconnectedComponent() {

        assertThrows(
                IllegalArgumentException.class,

                () -> order(
                        List.of(1L, 2L, 3L, 4L),

                        List.of(
                                edge(2, 1),
                                edge(4, 3),
                                edge(3, 4)
                        )
                )
        );
    }

    @Test
    void shouldIgnoreDisabledEdgesDuringTraversal() {

        var disabled =
                new DependencyGraphValidator.Edge(
                        1,
                        3,
                        DependencyType.ON_SUCCESS,
                        false
                );

        assertEquals(
                List.of(1L, 2L, 3L),

                order(
                        List.of(3L, 2L, 1L),

                        List.of(
                                edge(2, 1),
                                edge(3, 2),
                                disabled
                        )
                )
        );
    }

    @Test
    void shouldRejectCycleWhenDisabledEdgeIsReenabled() {

        var enabled =
                new DependencyGraphValidator.Edge(
                        1,
                        3,
                        DependencyType.ON_COMPLETION,
                        true
                );

        assertThrows(
                IllegalArgumentException.class,

                () -> order(
                        List.of(1L, 2L, 3L),

                        List.of(
                                edge(2, 1),
                                edge(3, 2),
                                enabled
                        )
                )
        );
    }

    @Test
    void shouldRejectUnknownDependencyEndpoints() {

        assertThrows(
                IllegalArgumentException.class,

                () -> order(
                        List.of(1L),
                        List.of(edge(2, 1))
                )
        );

        assertThrows(
                IllegalArgumentException.class,

                () -> order(
                        List.of(1L),
                        List.of(edge(1, 2))
                )
        );
    }

    @Test
    void shouldRejectInvalidGraphInput() {

        assertThrows(
                IllegalArgumentException.class,
                () -> order(null, List.of())
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> order(List.of(1L), null)
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> order(List.of(0L), List.of())
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> order(List.of(-1L), List.of())
        );

        assertThrows(
                IllegalArgumentException.class,

                () -> order(
                        Arrays.asList(1L, null),
                        List.of()
                )
        );

        assertThrows(
                IllegalArgumentException.class,

                () -> order(
                        List.of(1L),
                        Collections.singletonList(null)
                )
        );

        assertThrows(
                IllegalArgumentException.class,

                () -> new DependencyGraphValidator.Edge(
                        0,
                        1,
                        DependencyType.ON_SUCCESS,
                        true
                )
        );

        assertThrows(
                IllegalArgumentException.class,

                () -> new DependencyGraphValidator.Edge(
                        2,
                        -1,
                        DependencyType.ON_SUCCESS,
                        true
                )
        );

        assertThrows(
                IllegalArgumentException.class,

                () -> new DependencyGraphValidator.Edge(
                        2,
                        1,
                        null,
                        true
                )
        );
    }

    @Test
    void shouldRejectDuplicateGraphNodes() {

        assertThrows(
                IllegalArgumentException.class,

                () -> order(
                        List.of(1L, 1L, 2L),
                        List.of()
                )
        );
    }

    @Test
    void shouldProcessLargeGraphWithoutRecursion() {

        int size = 10_000;

        List<Long> jobs = new ArrayList<>();

        List<DependencyGraphValidator.Edge> edges =
                new ArrayList<>();

        for (long id = 1; id <= size; id++) {

            jobs.add(id);

            if (id > 1) {

                edges.add(edge(id, id - 1));
            }
        }

        List<Long> expected = List.copyOf(jobs);

        Collections.shuffle(
                jobs,
                new Random(13)
        );

        Collections.shuffle(
                edges,
                new Random(31)
        );

        assertEquals(
                expected,
                order(jobs, edges)
        );

        edges.add(edge(1, size));

        assertThrows(
                IllegalArgumentException.class,

                () -> order(jobs, edges)
        );
    }

    @Test
    void shouldProduceStableImmutableOrdering() {

        List<Long> jobs =
                new ArrayList<>(
                        List.of(4L, 2L, 3L, 1L)
                );

        List<DependencyGraphValidator.Edge> edges =
                new ArrayList<>(
                        List.of(
                                edge(4, 3),
                                edge(3, 1),
                                edge(4, 2),
                                edge(2, 1)
                        )
                );

        List<Long> originalJobs =
                List.copyOf(jobs);

        var originalEdges =
                List.copyOf(edges);

        List<Long> result = order(jobs, edges);

        assertEquals(
                originalJobs,
                jobs
        );

        assertEquals(
                originalEdges,
                edges
        );

        assertThrows(
                UnsupportedOperationException.class,

                () -> result.add(5L)
        );

        for (int seed = 0; seed < 100; seed++) {

            Collections.shuffle(
                    jobs,
                    new Random(seed)
            );

            Collections.shuffle(
                    edges,
                    new Random(seed + 100)
            );

            assertEquals(
                    result,
                    order(jobs, edges)
            );
        }
    }

    @Test
    void shouldPreserveDependencyOutcomeSemantics() {

        for (ExecutionStatus status :
                ExecutionStatus.values()) {

            assertEquals(

                    status == ExecutionStatus.SUCCEEDED,

                    DependencyType.ON_SUCCESS
                            .isSatisfiedBy(status)
            );

            boolean terminal =
                    status == ExecutionStatus.SUCCEEDED

                    || status == ExecutionStatus.CANCELLED

                    || status == ExecutionStatus.DEAD_LETTER;

            assertEquals(

                    terminal,

                    DependencyType.ON_COMPLETION
                            .isSatisfiedBy(status)
            );
        }

        assertFalse(
                DependencyType.ON_SUCCESS
                        .isSatisfiedBy(null)
        );

        assertFalse(
                DependencyType.ON_COMPLETION
                        .isSatisfiedBy(null)
        );
    }
}
