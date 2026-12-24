package com.taskmesh.common.domain;

public enum OutboxStatus {

    PENDING,
    PROCESSING,
    PUBLISHED,
    FAILED,
    SUPPRESSED;

    public boolean isTerminal() {
        return this == PUBLISHED
                || this == FAILED
                || this == SUPPRESSED;
    }

    public boolean isPublishable() {
        return this == PENDING;
    }

    public boolean isClaimed() {
        return this == PROCESSING;
    }
}
