package com.taskmesh.backend.workflow;

import com.taskmesh.common.domain.ExecutionStatus;

import org.junit.jupiter.api.Test;

import java.util.Set;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;

class WorkflowStateMachineTest {

    @Test
    void shouldValidateEveryWorkflowRunTransition() {

        Set<String> allowed = Set.of(

                "RUNNING:SUCCEEDED",

                "RUNNING:FAILED",

                "RUNNING:CANCEL_REQUESTED",

                "CANCEL_REQUESTED:CANCELLED"
        );

        for (var current : WorkflowRunStatus.values()) {

            for (var target : WorkflowRunStatus.values()) {

                boolean expected = allowed.contains(

                        current.name() + ":" + target.name()
                );

                assertEquals(

                        expected,

                        WorkflowStateMachine.canTransition(
                                current,
                                target
                        )
                );

                if (expected) {

                    assertDoesNotThrow(
                            () -> WorkflowStateMachine
                                    .validateTransition(
                                            current,
                                            target
                                    )
                    );

                } else {

                    assertThrows(
                            IllegalStateException.class,

                            () -> WorkflowStateMachine
                                    .validateTransition(
                                            current,
                                            target
                                    )
                    );
                }
            }
        }
    }

    @Test
    void shouldValidateEveryWorkflowNodeTransition() {

        Set<String> allowed = Set.of(

                "WAITING:RELEASED",

                "WAITING:SKIPPED",

                "WAITING:CANCELLED",

                "RELEASED:SUCCEEDED",

                "RELEASED:FAILED",

                "RELEASED:CANCELLED"
        );

        for (var current : WorkflowNodeStatus.values()) {

            for (var target : WorkflowNodeStatus.values()) {

                boolean expected = allowed.contains(

                        current.name() + ":" + target.name()
                );

                assertEquals(

                        expected,

                        WorkflowStateMachine.canTransition(
                                current,
                                target
                        )
                );

                if (expected) {

                    assertDoesNotThrow(
                            () -> WorkflowStateMachine
                                    .validateTransition(
                                            current,
                                            target
                                    )
                    );

                } else {

                    assertThrows(
                            IllegalStateException.class,

                            () -> WorkflowStateMachine
                                    .validateTransition(
                                            current,
                                            target
                                    )
                    );
                }
            }
        }
    }

    @Test
    void shouldIdentifyTerminalWorkflowStates() {

        for (var status : WorkflowRunStatus.values()) {

            boolean expected = Set.of(

                    WorkflowRunStatus.SUCCEEDED,

                    WorkflowRunStatus.FAILED,

                    WorkflowRunStatus.CANCELLED

            ).contains(status);

            assertEquals(
                    expected,
                    status.isTerminal()
            );
        }

        for (var status : WorkflowNodeStatus.values()) {

            boolean expected = Set.of(

                    WorkflowNodeStatus.SUCCEEDED,

                    WorkflowNodeStatus.FAILED,

                    WorkflowNodeStatus.SKIPPED,

                    WorkflowNodeStatus.CANCELLED

            ).contains(status);

            assertEquals(
                    expected,
                    status.isTerminal()
            );
        }
    }

    @Test
    void shouldMapOnlyDefinitiveExecutionOutcomes() {

        for (var status : ExecutionStatus.values()) {

            Optional<WorkflowNodeStatus> expected =
                    switch (status) {

                        case SUCCEEDED ->

                                Optional.of(
                                        WorkflowNodeStatus.SUCCEEDED
                                );

                        case DEAD_LETTER ->

                                Optional.of(
                                        WorkflowNodeStatus.FAILED
                                );

                        case CANCELLED ->

                                Optional.of(
                                        WorkflowNodeStatus.CANCELLED
                                );

                        default -> Optional.empty();
                    };

            assertEquals(

                    expected,

                    WorkflowStateMachine
                            .terminalNodeOutcome(status)
            );

            assertEquals(

                    status.isTerminal(),

                    expected.isPresent()
            );
        }
    }

    @Test
    void shouldRejectNullTransitions() {

        assertFalse(
                WorkflowStateMachine.canTransition(
                        null,
                        WorkflowRunStatus.RUNNING
                )
        );

        assertFalse(
                WorkflowStateMachine.canTransition(
                        WorkflowRunStatus.RUNNING,
                        null
                )
        );

        assertFalse(
                WorkflowStateMachine.canTransition(
                        null,
                        WorkflowNodeStatus.RELEASED
                )
        );

        assertFalse(
                WorkflowStateMachine.canTransition(
                        WorkflowNodeStatus.WAITING,
                        null
                )
        );

        assertThrows(

                NullPointerException.class,

                () -> WorkflowStateMachine
                        .terminalNodeOutcome(null)
        );
    }
}
