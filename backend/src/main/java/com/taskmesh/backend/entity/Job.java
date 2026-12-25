package com.taskmesh.backend.entity;

import com.taskmesh.common.domain.JobPriority;
import com.taskmesh.common.domain.JobStatus;
import com.taskmesh.common.domain.JobType;
import com.taskmesh.common.domain.RetryStrategy;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Table;

import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

import java.util.LinkedHashMap;
import java.util.Map;

@Entity
@Table(name = "jobs")
public class Job extends AbstractVersionedEntity {

    @Column(name = "created_by", nullable = false)
    private Long createdBy;

    @Column(name = "name", nullable = false, length = 150)
    private String name;

    @Column(name = "description", length = 2000)
    private String description;

    @Enumerated(EnumType.STRING)
    @Column(
            name = "job_type",
            nullable = false,
            length = 40
    )
    private JobType jobType;

    @Enumerated(EnumType.STRING)
    @Column(
            name = "status",
            nullable = false,
            length = 20
    )
    private JobStatus status = JobStatus.DRAFT;

    @Enumerated(EnumType.STRING)
    @Column(
            name = "priority",
            nullable = false,
            length = 20
    )
    private JobPriority priority = JobPriority.NORMAL;

    @JdbcTypeCode(SqlTypes.JSON)
    @Column(
            name = "payload",
            nullable = false,
            columnDefinition = "jsonb"
    )
    private Map<String, Object> payload =
            new LinkedHashMap<>();

    @Column(name = "timeout_seconds", nullable = false)
    private int timeoutSeconds = 300;

    @Column(name = "max_retries", nullable = false)
    private int maxRetries = 3;

    @Column(name = "retry_delay_seconds", nullable = false)
    private int retryDelaySeconds = 10;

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


    public Job() {
    }

    public Long getCreatedBy() {
        return createdBy;
    }

    public void setCreatedBy(Long createdBy) {
        this.createdBy = createdBy;
    }

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public String getDescription() {
        return description;
    }

    public void setDescription(String description) {
        this.description = description;
    }

    public JobType getJobType() {
        return jobType;
    }

    public void setJobType(JobType jobType) {
        this.jobType = jobType;
    }

    public JobStatus getStatus() {
        return status;
    }

    public void setStatus(JobStatus status) {
        this.status = status;
    }

    public JobPriority getPriority() {
        return priority;
    }

    public void setPriority(JobPriority priority) {
        this.priority = priority;
    }

    public Map<String, Object> getPayload() {
        return payload;
    }

    public void setPayload(Map<String, Object> payload) {
        this.payload = payload == null
                ? new LinkedHashMap<>()
                : new LinkedHashMap<>(payload);
    }

    public int getTimeoutSeconds() {
        return timeoutSeconds;
    }

    public void setTimeoutSeconds(int timeoutSeconds) {
        this.timeoutSeconds = timeoutSeconds;
    }

    public int getMaxRetries() {
        return maxRetries;
    }

    public void setMaxRetries(int maxRetries) {
        this.maxRetries = maxRetries;
    }

    public int getRetryDelaySeconds() {
        return retryDelaySeconds;
    }

    public void setRetryDelaySeconds(
            int retryDelaySeconds
    ) {
        this.retryDelaySeconds = retryDelaySeconds;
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
