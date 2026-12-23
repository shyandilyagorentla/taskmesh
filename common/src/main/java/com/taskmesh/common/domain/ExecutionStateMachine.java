package com.taskmesh.common.domain;

import java.util.Map;
import java.util.Set;

import static com.taskmesh.common.domain.ExecutionStatus.*;

public final class ExecutionStateMachine {

    private static final Map<ExecutionStatus, Set<ExecutionStatus>>
            TRANSITIONS = Map.ofEntries(

            Map.entry(
                    SCHEDULED,
                    Set.of(QUEUED, CANCELLED)
            ),

            Map.entry(
                    QUEUED,
                    Set.of(RUNNING, CANCELLED)
            ),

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

    private ExecutionStateMachine() {
    }

    public static boolean canTransition(
            ExecutionStatus current,
            ExecutionStatus target
    ) {
        if (current == null || target == null) {
            return false;
        }

        return TRANSITIONS
                .getOrDefault(current, Set.of())
                .contains(target);
    }

    public static void validateTransition(
            ExecutionStatus current,
            ExecutionStatus target
    ) {
        if (!canTransition(current, target)) {
            throw new IllegalStateException(
                    "Invalid execution state transition: "
                            + current + " -> " + target
            );
        }
    }

    public static Set<ExecutionStatus> allowedTransitions(
            ExecutionStatus current
    ) {
        if (current == null) {
            return Set.of();
        }

        return TRANSITIONS.getOrDefault(current, Set.of());
    }
}
