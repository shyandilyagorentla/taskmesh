package com.taskmesh.backend.entity;

import com.taskmesh.common.domain.LogLevel;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Table;

import org.hibernate.annotations.Immutable;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

@Entity
@Immutable
@Table(name = "execution_logs")
public class ExecutionLog
        extends AbstractAppendOnlyEntity {

    @Column(
            name = "log_id",
            nullable = false,
            unique = true,
            updatable = false
    )
    private UUID logId = UUID.randomUUID();

    @Column(
            name = "execution_id",
            nullable = false,
            updatable = false
    )
    private Long executionId;

    @Column(
            name = "attempt_id",
            updatable = false
    )
    private Long attemptId;

    @Enumerated(EnumType.STRING)
    @Column(
            name = "log_level",
            nullable = false,
            length = 10,
            updatable = false
    )
    private LogLevel logLevel = LogLevel.INFO;

    @Column(
            name = "source",
            nullable = false,
            length = 100,
            updatable = false
    )
    private String source;

    @Column(
            name = "message",
            nullable = false,
            length = 8000,
            updatable = false
    )
    private String message;

    @JdbcTypeCode(SqlTypes.JSON)
    @Column(
            name = "context",
            nullable = false,
            columnDefinition = "jsonb",
            updatable = false
    )
    private Map<String, Object> context =
            new LinkedHashMap<>();

    @Column(
            name = "correlation_id",
            updatable = false
    )
    private UUID correlationId;

    @Column(
            name = "logged_at",
            nullable = false,
            updatable = false
    )
    private Instant loggedAt = Instant.now();

    public ExecutionLog() {
    }

    public UUID getLogId() {
        return logId;
    }

    public Long getExecutionId() {
        return executionId;
    }

    public void setExecutionId(Long executionId) {
        this.executionId = executionId;
    }

    public Long getAttemptId() {
        return attemptId;
    }

    public void setAttemptId(Long attemptId) {
        this.attemptId = attemptId;
    }

    public LogLevel getLogLevel() {
        return logLevel;
    }

    public void setLogLevel(LogLevel logLevel) {
        this.logLevel = logLevel;
    }

    public String getSource() {
        return source;
    }

    public void setSource(String source) {
        this.source = source;
    }

    public String getMessage() {
        return message;
    }

    public void setMessage(String message) {
        this.message = message;
    }

    public Map<String, Object> getContext() {
        return context;
    }

    public void setContext(
            Map<String, Object> context
    ) {
        this.context = context == null
                ? new LinkedHashMap<>()
                : new LinkedHashMap<>(context);
    }

    public UUID getCorrelationId() {
        return correlationId;
    }

    public void setCorrelationId(UUID correlationId) {
        this.correlationId = correlationId;
    }

    public Instant getLoggedAt() {
        return loggedAt;
    }

    public void setLoggedAt(Instant loggedAt) {
        this.loggedAt = loggedAt;
    }

    public boolean isError() {
        return logLevel == LogLevel.ERROR;
    }

    public boolean meetsMinimumLevel(
            LogLevel minimumLevel
    ) {
        return logLevel != null
                && logLevel.isAtLeast(minimumLevel);
    }
}
