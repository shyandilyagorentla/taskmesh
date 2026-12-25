package com.taskmesh.backend.workflow;

import com.taskmesh.common.domain.DependencyType;
import com.taskmesh.common.domain.ExecutionStatus;
import com.taskmesh.common.domain.JobPriority;
import com.taskmesh.common.domain.JobType;
import com.taskmesh.common.domain.RetryStrategy;

import org.junit.jupiter.api.Test;

import java.time.Instant;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

import static com.taskmesh.backend.workflow.WorkflowModels.*;

import static com.taskmesh.backend.workflow.WorkflowDependencyEvaluator.*;

import static com.taskmesh.backend.workflow.WorkflowNodeStatus.*;

import static com.taskmesh.common.domain.DependencyType.*;

class WorkflowDependencyEvaluatorTest {

    private static final long RUN_ID = 1L;

    private static final Instant NOW =
            Instant.parse("2026-12-25T12:00:00Z");

    private static final JobSnapshot SNAPSHOT =
            new JobSnapshot(

                    "Workflow evaluator fixture",

                    0,

                    JobType.SIMULATION,

                    JobPriority.NORMAL,

                    "{\"durationMs\":100}",

                    120,

                    3,

                    5,

                    RetryStrategy.FIXED,

                    3600,

                    0
            );

    private static Run run(
            long target,
            WorkflowRunStatus status
    ) {

        boolean cancellation =

                status == WorkflowRunStatus.CANCEL_REQUESTED

                || status == WorkflowRunStatus.CANCELLED;

        return new Run(

                RUN_ID,

                UUID.randomUUID(),

                UUID.randomUUID(),

                1,

                target,

                status,

                cancellation ? NOW : null,

                status.isTerminal() ? NOW : null,

                NOW,

                NOW,

                0
        );
    }

    private static Run running(long target) {

        return run(
                target,
                WorkflowRunStatus.RUNNING
        );
    }

    private static Node node(
            long jobId,
            int position,
            WorkflowNodeStatus status
    ) {

        Long executionId = switch (status) {

            case RELEASED, SUCCEEDED, FAILED ->

                    1000L + jobId;

            default -> null;
        };

        return node(
                RUN_ID,
                jobId,
                position,
                status,
                executionId
        );
    }

    private static Node node(

            long runId,

            long jobId,

            int position,

            WorkflowNodeStatus status,

            Long executionId

    ) {

        return new Node(

                runId,

                jobId,

                position,

                SNAPSHOT,

                status,

                executionId,

                executionId == null ? null : NOW,

                status.isTerminal() ? NOW : null,

                NOW,

                NOW,

                0
        );
    }

    private static Edge edge(

            long dependent,

            long prerequisite,

            int dependentIndex,

            int prerequisiteIndex,

            DependencyType type

    ) {

        return new Edge(

                RUN_ID,

                dependent,

                prerequisite,

                dependentIndex,

                prerequisiteIndex,

                type,

                NOW
        );
    }

    private static Decision decision(

            long jobId,

            List<Decision> decisions

    ) {

        return decisions.stream()

                .filter(item -> item.jobId() == jobId)

                .findFirst()

                .orElseThrow();
    }

    private static List<Edge> diamondEdges() {

        return List.of(

                edge(2, 1, 1, 0, ON_SUCCESS),

                edge(3, 1, 2, 0, ON_SUCCESS),

                edge(4, 2, 3, 1, ON_SUCCESS),

                edge(4, 3, 3, 2, ON_COMPLETION)
        );
    }

    @Test
    void shouldEvaluateEveryValidPrerequisiteState() {

        for (DependencyType type :
                DependencyType.values()) {

            for (WorkflowNodeStatus status :
                    WorkflowNodeStatus.values()) {

                for (boolean bound :
                        new boolean[]{false, true}) {

                    boolean valid = switch (status) {

                        case WAITING, SKIPPED -> !bound;

                        case RELEASED, SUCCEEDED, FAILED -> bound;

                        case CANCELLED -> true;
                    };

                    if (!valid) {

                        assertThrows(

                                IllegalArgumentException.class,

                                () -> evaluatePrerequisite(
                                        type,
                                        status,
                                        bound
                                )
                        );

                        continue;
                    }

                    Satisfaction expected = switch (status) {

                        case WAITING, RELEASED ->

                                Satisfaction.PENDING;

                        case SUCCEEDED ->

                                Satisfaction.SATISFIED;

                        case FAILED ->

                                type == ON_COMPLETION

                                        ? Satisfaction.SATISFIED

                                        : Satisfaction.BLOCKED;

                        case CANCELLED ->

                                bound && type == ON_COMPLETION

                                        ? Satisfaction.SATISFIED

                                        : Satisfaction.BLOCKED;

                        case SKIPPED ->

                                Satisfaction.BLOCKED;
                    };

                    assertEquals(

                            expected,

                            evaluatePrerequisite(
                                    type,
                                    status,
                                    bound
                            )
                    );
                }
            }
        }
    }

    @Test
    void shouldReleaseRootNodesWithoutPrerequisites() {

        var decisions = evaluate(

                running(3),

                List.of(

                        node(1, 0, WAITING),

                        node(2, 1, WAITING),

                        node(3, 2, WAITING)
                ),

                List.of(

                        edge(3, 1, 2, 0, ON_SUCCESS),

                        edge(3, 2, 2, 1, ON_SUCCESS)
                )
        );

        assertEquals(3, decisions.size());

        assertEquals(
                Readiness.READY,
                decision(1, decisions).readiness()
        );

        assertEquals(
                Readiness.READY,
                decision(2, decisions).readiness()
        );

        assertEquals(
                Readiness.PENDING,
                decision(3, decisions).readiness()
        );

        assertEquals(

                List.of(1L, 2L),

                decision(3, decisions)
                        .pendingPrerequisiteIds()
        );
    }

    @Test
    void shouldReleaseSingleJobWorkflow() {

        var decisions = evaluate(

                running(1),

                List.of(
                        node(1, 0, WAITING)
                ),

                List.of()
        );

        assertEquals(

                List.of(
                        new Decision(
                                1,
                                Readiness.READY,
                                List.of(),
                                List.of()
                        )
                ),

                decisions
        );
    }

    @Test
    void shouldRequireAllDiamondPrerequisites() {

        var decisions = evaluate(

                running(4),

                List.of(

                        node(1, 0, SUCCEEDED),

                        node(2, 1, SUCCEEDED),

                        node(3, 2, RELEASED),

                        node(4, 3, WAITING)
                ),

                diamondEdges()
        );

        assertEquals(1, decisions.size());

        assertEquals(

                Readiness.PENDING,

                decisions.getFirst().readiness()
        );

        assertEquals(

                List.of(3L),

                decisions.getFirst()
                        .pendingPrerequisiteIds()
        );
    }

    @Test
    void shouldAcceptMixedSatisfiedDependencyTypes() {

        var decisions = evaluate(

                running(4),

                List.of(

                        node(1, 0, SUCCEEDED),

                        node(2, 1, SUCCEEDED),

                        node(3, 2, FAILED),

                        node(4, 3, WAITING)
                ),

                diamondEdges()
        );

        assertEquals(

                Readiness.READY,

                decision(4, decisions).readiness()
        );
    }

    @Test
    void shouldBlockSuccessDependencyAfterPermanentFailure() {

        var decisions = evaluate(

                running(2),

                List.of(

                        node(1, 0, FAILED),

                        node(2, 1, WAITING)
                ),

                List.of(
                        edge(2, 1, 1, 0, ON_SUCCESS)
                )
        );

        assertEquals(

                Readiness.BLOCKED,

                decision(2, decisions).readiness()
        );

        assertEquals(

                List.of(1L),

                decision(2, decisions)
                        .blockedPrerequisiteIds()
        );
    }

    @Test
    void shouldPrioritizeBlockedOverPendingPrerequisites() {

        var decisions = evaluate(

                running(4),

                List.of(

                        node(1, 0, SUCCEEDED),

                        node(2, 1, FAILED),

                        node(3, 2, RELEASED),

                        node(4, 3, WAITING)
                ),

                diamondEdges()
        );

        var target = decision(4, decisions);

        assertEquals(
                Readiness.BLOCKED,
                target.readiness()
        );

        assertEquals(
                List.of(2L),
                target.blockedPrerequisiteIds()
        );

        assertEquals(
                List.of(3L),
                target.pendingPrerequisiteIds()
        );
    }

    @Test
    void shouldDistinguishCancelledExecutionFromUnreleasedCancellation() {

        assertEquals(

                Satisfaction.SATISFIED,

                evaluatePrerequisite(
                        ON_COMPLETION,
                        CANCELLED,
                        true
                )
        );

        assertEquals(

                Satisfaction.BLOCKED,

                evaluatePrerequisite(
                        ON_COMPLETION,
                        CANCELLED,
                        false
                )
        );

        assertEquals(

                Satisfaction.BLOCKED,

                evaluatePrerequisite(
                        ON_SUCCESS,
                        CANCELLED,
                        true
                )
        );

        assertEquals(

                Satisfaction.BLOCKED,

                evaluatePrerequisite(
                        ON_COMPLETION,
                        SKIPPED,
                        false
                )
        );
    }

    @Test
    void shouldKeepRetryableExecutionOutcomesPending() {

        for (ExecutionStatus status :
                ExecutionStatus.values()) {

            if (status.isTerminal()) {

                continue;
            }

            assertTrue(

                    WorkflowStateMachine
                            .terminalNodeOutcome(status)
                            .isEmpty()
            );

            for (DependencyType type :
                    DependencyType.values()) {

                assertEquals(

                        Satisfaction.PENDING,

                        evaluatePrerequisite(
                                type,
                                RELEASED,
                                true
                        )
                );
            }
        }
    }

    @Test
    void shouldNeverSpeculativelyReleaseDownstreamNodes() {

        var decisions = evaluate(

                running(3),

                List.of(

                        node(1, 0, SUCCEEDED),

                        node(2, 1, WAITING),

                        node(3, 2, WAITING)
                ),

                List.of(

                        edge(2, 1, 1, 0, ON_SUCCESS),

                        edge(3, 2, 2, 1, ON_SUCCESS)
                )
        );

        assertEquals(

                Readiness.READY,

                decision(2, decisions).readiness()
        );

        assertEquals(

                Readiness.PENDING,

                decision(3, decisions).readiness()
        );
    }

    @Test
    void shouldExcludeReleasedAndTerminalNodesFromDecisions() {

        var decisions = evaluate(

                running(4),

                List.of(

                        node(1, 0, SUCCEEDED),

                        node(2, 1, RELEASED),

                        node(3, 2, SKIPPED),

                        node(4, 3, WAITING)
                ),

                diamondEdges()
        );

        assertEquals(1, decisions.size());

        assertEquals(4, decisions.getFirst().jobId());

        assertEquals(

                Readiness.BLOCKED,

                decisions.getFirst().readiness()
        );
    }

    @Test
    void shouldPreventReleaseForNonRunningWorkflows() {

        for (WorkflowRunStatus status :
                WorkflowRunStatus.values()) {

            if (status == WorkflowRunStatus.RUNNING) {

                continue;
            }

            assertTrue(

                    evaluate(

                            run(1, status),

                            List.of(
                                    node(1, 0, WAITING)
                            ),

                            List.of()

                    ).isEmpty()
            );
        }
    }

    @Test
    void shouldProduceDeterministicImmutableDecisions() {

        Run run = running(4);

        var nodes = new ArrayList<>(

                List.of(

                        node(1, 0, WAITING),

                        node(2, 1, WAITING),

                        node(3, 2, WAITING),

                        node(4, 3, WAITING)
                )
        );

        var edges = new ArrayList<>(
                diamondEdges()
        );

        var expected = evaluate(
                run,
                nodes,
                edges
        );

        for (int seed = 0; seed < 100; seed++) {

            Collections.shuffle(
                    nodes,
                    new Random(seed)
            );

            Collections.shuffle(
                    edges,
                    new Random(seed + 100)
            );

            assertEquals(

                    expected,

                    evaluate(
                            run,
                            nodes,
                            edges
                    )
            );
        }

        assertThrows(

                UnsupportedOperationException.class,

                () -> expected.clear()
        );

        assertThrows(

                UnsupportedOperationException.class,

                () -> decision(4, expected)
                        .pendingPrerequisiteIds()
                        .clear()
        );

        assertThrows(

                UnsupportedOperationException.class,

                () -> decision(4, expected)
                        .blockedPrerequisiteIds()
                        .add(100L)
        );
    }

    @Test
    void shouldRejectInvalidGraphStructureAndBindings() {

        Run run = running(2);

        var nodes = List.of(

                node(1, 0, WAITING),

                node(2, 1, WAITING)
        );

        var edge = edge(
                2, 1, 1, 0, ON_SUCCESS
        );

        assertThrows(

                IllegalArgumentException.class,

                () -> evaluate(
                        run,
                        nodes,
                        List.of(edge, edge)
                )
        );

        assertThrows(

                IllegalArgumentException.class,

                () -> evaluate(

                        run,

                        nodes,

                        List.of(
                                edge(1, 2, 0, 1, ON_SUCCESS)
                        )
                )
        );

        assertThrows(

                IllegalArgumentException.class,

                () -> evaluate(

                        run,

                        nodes,

                        List.of(
                                edge(2, 99, 1, 0, ON_SUCCESS)
                        )
                )
        );

        assertThrows(

                IllegalArgumentException.class,

                () -> evaluate(

                        run,

                        List.of(
                                node(1, 0, WAITING)
                        ),

                        List.of()
                )
        );

        assertThrows(

                IllegalArgumentException.class,

                () -> evaluate(

                        run,

                        List.of(
                                node(1, 0, WAITING),
                                node(1, 1, WAITING),
                                node(2, 2, WAITING)
                        ),

                        List.of()
                )
        );

        assertThrows(

                IllegalArgumentException.class,

                () -> evaluate(

                        run,

                        List.of(
                                node(1, 0, WAITING),
                                node(2, 0, WAITING)
                        ),

                        List.of()
                )
        );

        assertThrows(

                IllegalArgumentException.class,

                () -> evaluate(

                        run,

                        List.of(
                                node(
                                        2L,
                                        1L,
                                        0,
                                        WAITING,
                                        null
                                ),
                                node(2, 1, WAITING)
                        ),

                        List.of(edge)
                )
        );

        assertThrows(

                IllegalArgumentException.class,

                () -> evaluate(

                        run,

                        nodes,

                        List.of(

                                new Edge(
                                        99L,
                                        2L,
                                        1L,
                                        1,
                                        0,
                                        ON_SUCCESS,
                                        NOW
                                )
                        )
                )
        );

        assertThrows(

                IllegalArgumentException.class,

                () -> evaluate(

                        run,

                        List.of(
                                node(
                                        RUN_ID,
                                        1L,
                                        0,
                                        SUCCEEDED,
                                        null
                                ),
                                node(2, 1, WAITING)
                        ),

                        List.of(edge)
                )
        );

        assertThrows(

                IllegalArgumentException.class,

                () -> evaluate(

                        run,

                        List.of(

                                node(
                                        RUN_ID,
                                        1L,
                                        0,
                                        SUCCEEDED,
                                        100L
                                ),

                                node(
                                        RUN_ID,
                                        2L,
                                        1,
                                        RELEASED,
                                        100L
                                )
                        ),

                        List.of(edge)
                )
        );
    }

    @Test
    void shouldEvaluatePersistedSkipWithoutSpeculativePropagation() {

        Run run = running(3);

        var edges = List.of(

                edge(2, 1, 1, 0, ON_SUCCESS),

                edge(3, 2, 2, 1, ON_COMPLETION)
        );

        var before = evaluate(

                run,

                List.of(

                        node(1, 0, FAILED),

                        node(2, 1, WAITING),

                        node(3, 2, WAITING)
                ),

                edges
        );

        assertEquals(

                Readiness.BLOCKED,

                decision(2, before).readiness()
        );

        assertEquals(

                Readiness.PENDING,

                decision(3, before).readiness()
        );

        var after = evaluate(

                run,

                List.of(

                        node(1, 0, FAILED),

                        node(2, 1, SKIPPED),

                        node(3, 2, WAITING)
                ),

                edges
        );

        assertEquals(

                Readiness.BLOCKED,

                decision(3, after).readiness()
        );
    }
}
