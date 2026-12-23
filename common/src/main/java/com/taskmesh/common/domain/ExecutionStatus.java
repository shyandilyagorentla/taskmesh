package com.taskmesh.common.domain;

public enum ExecutionStatus {

    SCHEDULED,
    QUEUED,
    RUNNING,
    SUCCEEDED,
    FAILED,
    RETRY_SCHEDULED,
    CANCEL_REQUESTED,
    CANCELLED,
    TIMED_OUT,
    DEAD_LETTER;

    public boolean isTerminal() {
        return switch (this) {
            case SUCCEEDED,
                 CANCELLED,
                 DEAD_LETTER -> true;

            default -> false;
        };
    }

    public boolean isRetryableFailure() {
        return this == FAILED || this == TIMED_OUT;
    }
}
