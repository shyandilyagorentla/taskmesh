package com.taskmesh.backend.workflow;

public enum WorkflowNodeStatus {

    WAITING,

    RELEASED,

    SUCCEEDED,

    FAILED,

    SKIPPED,

    CANCELLED;

    public boolean isTerminal() {

        return this == SUCCEEDED

                || this == FAILED

                || this == SKIPPED

                || this == CANCELLED;
    }
}
