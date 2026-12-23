package com.taskmesh.common.domain;

public enum LeaseStatus {

    ACTIVE,
    RELEASED,
    EXPIRED,
    REVOKED;

    public boolean isActive() {
        return this == ACTIVE;
    }

    public boolean isTerminal() {
        return this != ACTIVE;
    }
}
