package com.taskmesh.backend.entity;

import com.taskmesh.common.domain.AttemptStatus;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Table;

import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "execution_attempts")
public class ExecutionAttempt
        extends AbstractVersionedEntity {

    @Column(
            name = "attempt_id",
            nullable = false,
            unique = true,
            updatable = false
    )
    private UUID attemptId = UUID.randomUUID();

    @Column(name = "execution_id", nullable = false)
    private Long executionId;

    @Column(name = "worker_id", nullable = false)
    private Long workerId;

    @Column(name = "worker_instance_id", nullable = false)
    private UUID workerInstanceId;

    @Column(name = "attempt_number", nullable = false)
    private Integer attemptNumber;

    @Enumerated(EnumType.STRING)
    @Column(
            name = "status",
            nullable = false,
            length = 20
    )
    private AttemptStatus status = AttemptStatus.RUNNING;

    @Column(name = "fencing_token", nullable = false)
    private Long fencingToken;

    @Column(name = "started_at", nullable = false)
    private Instant startedAt = Instant.now();

    @Column(name = "completed_at")
    private Instant completedAt;

    @Column(name = "duration_ms")
    private Long durationMs;

    @JdbcTypeCode(SqlTypes.JSON)
    @Column(
            name = "result_payload",
            columnDefinition = "jsonb"
    )
    private Object resultPayload;

    @Column(name = "error_code", length = 100)
    private String errorCode;

    @Column(name = "error_message", length = 4000)
    private String errorMessage;

    public ExecutionAttempt() {
    }

    public UUID getAttemptId() {
        return attemptId;
    }

    public Long getExecutionId() {
        return executionId;
    }

    public void setExecutionId(Long executionId) {
        this.executionId = executionId;
    }

    public Long getWorkerId() {
        return workerId;
    }

    public void setWorkerId(Long workerId) {
        this.workerId = workerId;
    }

    public UUID getWorkerInstanceId() {
        return workerInstanceId;
    }

    public void setWorkerInstanceId(
            UUID workerInstanceId
    ) {
        this.workerInstanceId = workerInstanceId;
    }

    public Integer getAttemptNumber() {
        return attemptNumber;
    }

    public void setAttemptNumber(
            Integer attemptNumber
    ) {
        this.attemptNumber = attemptNumber;
    }

    public AttemptStatus getStatus() {
        return status;
    }

    public void setStatus(AttemptStatus status) {
        this.status = status;
    }

    public Long getFencingToken() {
        return fencingToken;
    }

    public void setFencingToken(Long fencingToken) {
        this.fencingToken = fencingToken;
    }

    public Instant getStartedAt() {
        return startedAt;
    }

    public void setStartedAt(Instant startedAt) {
        this.startedAt = startedAt;
    }

    public Instant getCompletedAt() {
        return completedAt;
    }

    public void setCompletedAt(Instant completedAt) {
        this.completedAt = completedAt;
    }

    public Long getDurationMs() {
        return durationMs;
    }

    public void setDurationMs(Long durationMs) {
        this.durationMs = durationMs;
    }

    public Object getResultPayload() {
        return resultPayload;
    }

    public void setResultPayload(Object resultPayload) {
        this.resultPayload = resultPayload;
    }

    public String getErrorCode() {
        return errorCode;
    }

    public void setErrorCode(String errorCode) {
        this.errorCode = errorCode;
    }

    public String getErrorMessage() {
        return errorMessage;
    }

    public void setErrorMessage(String errorMessage) {
        this.errorMessage = errorMessage;
    }

    public boolean isRunning() {
        return status == AttemptStatus.RUNNING;
    }

    public boolean isTerminal() {
        return status != null
                && status != AttemptStatus.RUNNING;
    }

    public boolean isSuccessful() {
        return status == AttemptStatus.SUCCEEDED;
    }
}
