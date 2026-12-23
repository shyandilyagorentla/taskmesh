package com.taskmesh.common.domain;

public enum OutboxStatus {

    PENDING,
    PROCESSING,
    PUBLISHED,
    FAILED;

    public boolean isTerminal() {
        return this == PUBLISHED
                || this == FAILED;
    }

    public boolean isPublishable() {
        return this == PENDING;
    }

    public boolean isClaimed() {
        return this == PROCESSING;
    }
}
