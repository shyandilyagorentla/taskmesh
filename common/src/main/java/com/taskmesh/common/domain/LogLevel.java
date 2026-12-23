package com.taskmesh.common.domain;

public enum LogLevel {

    TRACE(10),
    DEBUG(20),
    INFO(30),
    WARN(40),
    ERROR(50);

    private final int severity;

    LogLevel(int severity) {
        this.severity = severity;
    }

    public int getSeverity() {
        return severity;
    }

    public boolean isAtLeast(LogLevel minimum) {
        return minimum != null
                && severity >= minimum.severity;
    }
}
