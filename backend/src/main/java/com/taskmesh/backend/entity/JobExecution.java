package com.taskmesh.backend.entity;

import com.taskmesh.common.domain.ExecutionStateMachine;
import com.taskmesh.common.domain.ExecutionStatus;
import com.taskmesh.common.domain.ExecutionEngine;
import com.taskmesh.common.domain.JobPriority;
import com.taskmesh.common.domain.JobType;
import com.taskmesh.common.domain.RetryStrategy;
import com.taskmesh.common.domain.TriggerType;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Table;

import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

@Entity
@Table(name = "job_executions")
public class JobExecution extends AbstractVersionedEntity {

    @Column(
            name = "execution_id",
            nullable = false,
            unique = true,
            updatable = false
    )
    private UUID executionId = UUID.randomUUID();

    @Column(name = "job_id", nullable = false)
    private Long jobId;

    @Column(name = "schedule_id")
    private Long scheduleId;

    @Column(name = "triggered_by")
    private Long triggeredBy;

    @Enumerated(EnumType.STRING)
    @Column(
            name = "trigger_type",
            nullable = false,
            length = 20
    )
    private TriggerType triggerType;

    @Enumerated(EnumType.STRING)
    @Column(
            name = "status",
            nullable = false,
            length = 30
    )
    private ExecutionStatus status =
            ExecutionStatus.SCHEDULED;

    @Enumerated(EnumType.STRING)
    @Column(
            name = "job_type",
            nullable = false,
            length = 40
    )
    private JobType jobType;

    @Enumerated(EnumType.STRING)
    @Column(
            name = "priority",
            nullable = false,
            length = 20
    )
    private JobPriority priority;

    @Column(
            name = "priority_weight",
            insertable = false,
            updatable = false
    )
    private Integer priorityWeight;

    @JdbcTypeCode(SqlTypes.JSON)
    @Column(
            name = "payload",
            nullable = false,
            columnDefinition = "jsonb"
    )
    private Map<String, Object> payload =
            new LinkedHashMap<>();

    @Column(name = "timeout_seconds", nullable = false)
    private Integer timeoutSeconds;

    @Column(name = "max_retries", nullable = false)
    private Integer maxRetries;

    @Column(name = "retry_delay_seconds", nullable = false)
    private Integer retryDelaySeconds;

    @Enumerated(EnumType.STRING)
    @Column(
            name = "retry_strategy",
            nullable = false,
            length = 20
    )
    private RetryStrategy retryStrategy = RetryStrategy.FIXED;

    @Column(
            name = "retry_max_delay_seconds",
            nullable = false
    )
    private int retryMaxDelaySeconds = 3600;

    @Column(
            name = "retry_jitter_percent",
            nullable = false
    )
    private int retryJitterPercent = 0;


    @Column(name = "attempt_count", nullable = false)
    private int attemptCount = 0;

    @Enumerated(EnumType.STRING)
    @Column(
            name = "execution_engine",
            length = 20
    )
    private ExecutionEngine executionEngine;

    @Column(name = "scheduled_at", nullable = false)
    private Instant scheduledAt;

    @Column(name = "available_at", nullable = false)
    private Instant availableAt;

    @Column(name = "queued_at")
    private Instant queuedAt;

    @Column(name = "started_at")
    private Instant startedAt;

    @Column(name = "completed_at")
    private Instant completedAt;

    @Column(name = "next_retry_at")
    private Instant nextRetryAt;

    @JdbcTypeCode(SqlTypes.JSON)
    @Column(
            name = "result_payload",
            columnDefinition = "jsonb"
    )
    private Object resultPayload;

    @Column(name = "error_message", length = 4000)
    private String errorMessage;

    @Column(name = "cancellation_requested_at")
    private Instant cancellationRequestedAt;

    public JobExecution() {
    }

    public UUID getExecutionId() {
        return executionId;
    }

    public Long getJobId() {
        return jobId;
    }

    public void setJobId(Long jobId) {
        this.jobId = jobId;
    }

    public Long getScheduleId() {
        return scheduleId;
    }

    public void setScheduleId(Long scheduleId) {
        this.scheduleId = scheduleId;
    }

    public Long getTriggeredBy() {
        return triggeredBy;
    }

    public void setTriggeredBy(Long triggeredBy) {
        this.triggeredBy = triggeredBy;
    }

    public TriggerType getTriggerType() {
        return triggerType;
    }

    public void setTriggerType(TriggerType triggerType) {
        this.triggerType = triggerType;
    }

    public ExecutionStatus getStatus() {
        return status;
    }

    public void transitionTo(ExecutionStatus target) {
        ExecutionStateMachine.validateTransition(
                this.status,
                target
        );

        this.status = target;
    }

    public JobType getJobType() {
        return jobType;
    }

    public void setJobType(JobType jobType) {
        this.jobType = jobType;
    }

    public JobPriority getPriority() {
        return priority;
    }

    public void setPriority(JobPriority priority) {
        this.priority = priority;
    }

    public Integer getPriorityWeight() {
        return priorityWeight;
    }

    public Map<String, Object> getPayload() {
        return payload;
    }

    public void setPayload(Map<String, Object> payload) {
        this.payload = payload == null
                ? new LinkedHashMap<>()
                : new LinkedHashMap<>(payload);
    }

    public Integer getTimeoutSeconds() {
        return timeoutSeconds;
    }

    public void setTimeoutSeconds(Integer timeoutSeconds) {
        this.timeoutSeconds = timeoutSeconds;
    }

    public Integer getMaxRetries() {
        return maxRetries;
    }

    public void setMaxRetries(Integer maxRetries) {
        this.maxRetries = maxRetries;
    }

    public Integer getRetryDelaySeconds() {
        return retryDelaySeconds;
    }

    public void setRetryDelaySeconds(
            Integer retryDelaySeconds
    ) {
        this.retryDelaySeconds = retryDelaySeconds;
    }

    public ExecutionEngine getExecutionEngine() {

        return executionEngine;
    }

    public void setExecutionEngine(
            ExecutionEngine executionEngine
    ) {

        this.executionEngine = executionEngine;
    }

    public int getAttemptCount() {
        return attemptCount;
    }

    public void setAttemptCount(int attemptCount) {
        this.attemptCount = attemptCount;
    }

    public Instant getScheduledAt() {
        return scheduledAt;
    }

    public void setScheduledAt(Instant scheduledAt) {
        this.scheduledAt = scheduledAt;
    }

    public Instant getAvailableAt() {
        return availableAt;
    }

    public void setAvailableAt(Instant availableAt) {
        this.availableAt = availableAt;
    }

    public Instant getQueuedAt() {
        return queuedAt;
    }

    public void setQueuedAt(Instant queuedAt) {
        this.queuedAt = queuedAt;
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

    public Instant getNextRetryAt() {
        return nextRetryAt;
    }

    public void setNextRetryAt(Instant nextRetryAt) {
        this.nextRetryAt = nextRetryAt;
    }

    public Object getResultPayload() {
        return resultPayload;
    }

    public void setResultPayload(Object resultPayload) {
        this.resultPayload = resultPayload;
    }

    public String getErrorMessage() {
        return errorMessage;
    }

    public void setErrorMessage(String errorMessage) {
        this.errorMessage = errorMessage;
    }

    public Instant getCancellationRequestedAt() {
        return cancellationRequestedAt;
    }

    public void setCancellationRequestedAt(
            Instant cancellationRequestedAt
    ) {
        this.cancellationRequestedAt =
                cancellationRequestedAt;
    }

    public RetryStrategy getRetryStrategy() {

        return retryStrategy;
    }

    public void setRetryStrategy(
            RetryStrategy retryStrategy
    ) {

        this.retryStrategy = retryStrategy;
    }

    public int getRetryMaxDelaySeconds() {

        return retryMaxDelaySeconds;
    }

    public void setRetryMaxDelaySeconds(
            int retryMaxDelaySeconds
    ) {

        this.retryMaxDelaySeconds = retryMaxDelaySeconds;
    }

    public int getRetryJitterPercent() {

        return retryJitterPercent;
    }

    public void setRetryJitterPercent(
            int retryJitterPercent
    ) {

        this.retryJitterPercent = retryJitterPercent;
    }
}
