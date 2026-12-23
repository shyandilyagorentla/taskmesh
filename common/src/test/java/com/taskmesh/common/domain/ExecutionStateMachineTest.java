package com.taskmesh.common.domain;

import java.util.Map;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import static com.taskmesh.common.domain.ExecutionStatus.*;
import static org.junit.jupiter.api.Assertions.*;

class ExecutionStateMachineTest {

    private static final Map<ExecutionStatus, Set<ExecutionStatus>>
            EXPECTED_TRANSITIONS = Map.ofEntries(

            Map.entry(SCHEDULED, Set.of(QUEUED, CANCELLED)),
            Map.entry(QUEUED, Set.of(RUNNING, CANCELLED)),

            Map.entry(
                    RUNNING,
                    Set.of(
                            SUCCEEDED,
                            FAILED,
                            TIMED_OUT,
                            CANCEL_REQUESTED
                    )
            ),

            Map.entry(
                    FAILED,
                    Set.of(
                            RETRY_SCHEDULED,
                            DEAD_LETTER,
                            CANCELLED
                    )
            ),

            Map.entry(
                    TIMED_OUT,
                    Set.of(
                            RETRY_SCHEDULED,
                            DEAD_LETTER,
                            CANCELLED
                    )
            ),

            Map.entry(
                    RETRY_SCHEDULED,
                    Set.of(QUEUED, CANCELLED)
            ),

            Map.entry(
                    CANCEL_REQUESTED,
                    Set.of(CANCELLED)
            ),

            Map.entry(SUCCEEDED, Set.of()),
            Map.entry(CANCELLED, Set.of()),
            Map.entry(DEAD_LETTER, Set.of())
    );

    @ParameterizedTest
    @EnumSource(ExecutionStatus.class)
    void shouldEnforceAllTransitionRules(
            ExecutionStatus current
    ) {
        Set<ExecutionStatus> expected =
                EXPECTED_TRANSITIONS.get(current);

        for (ExecutionStatus target :
                ExecutionStatus.values()) {

            assertEquals(
                    expected.contains(target),
                    ExecutionStateMachine.canTransition(
                            current, target
                    ),
                    current + " -> " + target
            );
        }
    }

    @ParameterizedTest
    @EnumSource(ExecutionStatus.class)
    void shouldReturnCorrectAllowedTransitions(
            ExecutionStatus current
    ) {
        assertEquals(
                EXPECTED_TRANSITIONS.get(current),
                ExecutionStateMachine.allowedTransitions(
                        current
                )
        );
    }

    @ParameterizedTest
    @EnumSource(ExecutionStatus.class)
    void shouldValidateEveryTransition(
            ExecutionStatus current
    ) {
        for (ExecutionStatus target :
                ExecutionStatus.values()) {

            if (EXPECTED_TRANSITIONS
                    .get(current).contains(target)) {

                assertDoesNotThrow(
                        () -> ExecutionStateMachine
                                .validateTransition(
                                        current, target
                                )
                );

            } else {

                assertThrows(
                        IllegalStateException.class,
                        () -> ExecutionStateMachine
                                .validateTransition(
                                        current, target
                                )
                );
            }
        }
    }

    @Test
    void shouldRejectNullCurrentStatus() {
        assertFalse(
                ExecutionStateMachine.canTransition(
                        null, QUEUED
                )
        );
    }

    @Test
    void shouldRejectNullTargetStatus() {
        assertFalse(
                ExecutionStateMachine.canTransition(
                        RUNNING, null
                )
        );
    }

    @Test
    void shouldRejectTwoNullStatuses() {
        assertFalse(
                ExecutionStateMachine.canTransition(
                        null, null
                )
        );
    }

    @Test
    void shouldReturnNoTransitionsForNullStatus() {
        assertTrue(
                ExecutionStateMachine
                        .allowedTransitions(null)
                        .isEmpty()
        );
    }

    @Test
    void shouldRejectNullDuringValidation() {
        assertThrows(
                IllegalStateException.class,
                () -> ExecutionStateMachine
                        .validateTransition(null, RUNNING)
        );
    }

    @Test
    void shouldPreventTransitionSetModification() {
        Set<ExecutionStatus> transitions =
                ExecutionStateMachine.allowedTransitions(
                        SCHEDULED
                );

        assertThrows(
                UnsupportedOperationException.class,
                () -> transitions.add(SUCCEEDED)
        );
    }

    @Test
    void shouldSupportSuccessfulExecutionLifecycle() {
        assertDoesNotThrow(() -> {
            ExecutionStateMachine.validateTransition(
                    SCHEDULED, QUEUED
            );

            ExecutionStateMachine.validateTransition(
                    QUEUED, RUNNING
            );

            ExecutionStateMachine.validateTransition(
                    RUNNING, SUCCEEDED
            );
        });
    }

    @Test
    void shouldSupportRetryLifecycle() {
        assertDoesNotThrow(() -> {
            ExecutionStateMachine.validateTransition(
                    RUNNING, FAILED
            );

            ExecutionStateMachine.validateTransition(
                    FAILED, RETRY_SCHEDULED
            );

            ExecutionStateMachine.validateTransition(
                    RETRY_SCHEDULED, QUEUED
            );

            ExecutionStateMachine.validateTransition(
                    QUEUED, RUNNING
            );

            ExecutionStateMachine.validateTransition(
                    RUNNING, SUCCEEDED
            );
        });
    }

    @Test
    void shouldSupportTimeoutAndRetry() {
        assertDoesNotThrow(() -> {
            ExecutionStateMachine.validateTransition(
                    RUNNING, TIMED_OUT
            );

            ExecutionStateMachine.validateTransition(
                    TIMED_OUT, RETRY_SCHEDULED
            );
        });
    }

    @Test
    void shouldSupportDeadLetterLifecycle() {
        assertDoesNotThrow(() -> {
            ExecutionStateMachine.validateTransition(
                    RUNNING, FAILED
            );

            ExecutionStateMachine.validateTransition(
                    FAILED, DEAD_LETTER
            );
        });
    }

    @Test
    void shouldSupportRunningExecutionCancellation() {
        assertDoesNotThrow(() -> {
            ExecutionStateMachine.validateTransition(
                    RUNNING, CANCEL_REQUESTED
            );

            ExecutionStateMachine.validateTransition(
                    CANCEL_REQUESTED, CANCELLED
            );
        });
    }

    @Test
    void shouldIncludeStatusesInValidationError() {
        IllegalStateException exception =
                assertThrows(
                        IllegalStateException.class,
                        () -> ExecutionStateMachine
                                .validateTransition(
                                        SUCCEEDED, RUNNING
                                )
                );

        assertTrue(
                exception.getMessage().contains(
                        "SUCCEEDED -> RUNNING"
                )
        );
    }
}
