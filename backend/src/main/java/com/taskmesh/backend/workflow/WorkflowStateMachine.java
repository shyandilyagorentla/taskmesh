package com.taskmesh.backend.workflow;

import com.taskmesh.common.domain.ExecutionStatus;

import java.util.Objects;
import java.util.Optional;

public final class WorkflowStateMachine {

    private WorkflowStateMachine() {
    }

    public static boolean canTransition(
            WorkflowRunStatus current,
            WorkflowRunStatus target
    ) {

        if (current == null || target == null) {

            return false;
        }

        return switch (current) {

            case RUNNING ->

                    target == WorkflowRunStatus.SUCCEEDED

                    || target == WorkflowRunStatus.FAILED

                    || target == WorkflowRunStatus.CANCEL_REQUESTED;

            case CANCEL_REQUESTED ->

                    target == WorkflowRunStatus.CANCELLED;

            case SUCCEEDED, FAILED, CANCELLED -> false;
        };
    }

    public static boolean canTransition(
            WorkflowNodeStatus current,
            WorkflowNodeStatus target
    ) {

        if (current == null || target == null) {

            return false;
        }

        return switch (current) {

            case WAITING ->

                    target == WorkflowNodeStatus.RELEASED

                    || target == WorkflowNodeStatus.SKIPPED

                    || target == WorkflowNodeStatus.CANCELLED;

            case RELEASED ->

                    target == WorkflowNodeStatus.SUCCEEDED

                    || target == WorkflowNodeStatus.FAILED

                    || target == WorkflowNodeStatus.CANCELLED;

            case SUCCEEDED, FAILED, SKIPPED, CANCELLED -> false;
        };
    }

    public static void validateTransition(
            WorkflowRunStatus current,
            WorkflowRunStatus target
    ) {

        if (!canTransition(current, target)) {

            throw new IllegalStateException(
                    "Invalid workflow run transition: "
                            + current + " -> " + target
            );
        }
    }

    public static void validateTransition(
            WorkflowNodeStatus current,
            WorkflowNodeStatus target
    ) {

        if (!canTransition(current, target)) {

            throw new IllegalStateException(
                    "Invalid workflow node transition: "
                            + current + " -> " + target
            );
        }
    }

    /**
     * Converts definitive execution outcomes into
     * workflow node outcomes.
     *
     * FAILED and TIMED_OUT are not terminal execution
     * states because retry reconciliation may follow.
     */
    public static Optional<WorkflowNodeStatus> terminalNodeOutcome(
            ExecutionStatus executionStatus
    ) {

        Objects.requireNonNull(executionStatus);

        return switch (executionStatus) {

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
    }
}
