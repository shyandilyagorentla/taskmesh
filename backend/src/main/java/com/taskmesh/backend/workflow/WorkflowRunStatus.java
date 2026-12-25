package com.taskmesh.backend.workflow;

public enum WorkflowRunStatus {

    RUNNING,

    SUCCEEDED,

    FAILED,

    CANCEL_REQUESTED,

    CANCELLED;

    public boolean isTerminal() {

        return this == SUCCEEDED

                || this == FAILED

                || this == CANCELLED;
    }
}
