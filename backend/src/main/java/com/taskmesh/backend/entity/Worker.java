package com.taskmesh.backend.entity;

import com.taskmesh.common.domain.JobType;
import com.taskmesh.common.domain.WorkerStatus;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Table;

import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@Entity
@Table(name = "workers")
public class Worker extends AbstractVersionedEntity {

    @Column(
            name = "worker_id",
            nullable = false,
            unique = true,
            length = 100
    )
    private String workerId;

    @Column(
            name = "instance_id",
            nullable = false,
            unique = true
    )
    private UUID instanceId = UUID.randomUUID();

    @Column(
            name = "worker_name",
            nullable = false,
            length = 150
    )
    private String workerName;

    @Column(name = "hostname", length = 255)
    private String hostname;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 20)
    private WorkerStatus status = WorkerStatus.REGISTERING;

    @Column(
            name = "software_version",
            nullable = false,
            length = 50
    )
    private String softwareVersion;

    @Column(
            name = "max_concurrent_jobs",
            nullable = false
    )
    private int maxConcurrentJobs = 4;

    @Column(name = "active_jobs", nullable = false)
    private int activeJobs = 0;

    @Column(
            name = "heartbeat_interval_seconds",
            nullable = false
    )
    private int heartbeatIntervalSeconds = 10;

    @JdbcTypeCode(SqlTypes.JSON)
    @Column(
            name = "supported_job_types",
            nullable = false,
            columnDefinition = "jsonb"
    )
    private List<JobType> supportedJobTypes =
            new ArrayList<>();

    @JdbcTypeCode(SqlTypes.JSON)
    @Column(
            name = "metadata",
            nullable = false,
            columnDefinition = "jsonb"
    )
    private Map<String, Object> metadata =
            new LinkedHashMap<>();

    @Column(name = "registered_at", nullable = false)
    private Instant registeredAt = Instant.now();

    @Column(name = "last_heartbeat_at")
    private Instant lastHeartbeatAt;

    @Column(name = "disconnected_at")
    private Instant disconnectedAt;

    public Worker() {
    }

    public String getWorkerId() {
        return workerId;
    }

    public void setWorkerId(String workerId) {
        this.workerId = workerId;
    }

    public UUID getInstanceId() {
        return instanceId;
    }

    public void setInstanceId(UUID instanceId) {
        this.instanceId = instanceId;
    }

    public String getWorkerName() {
        return workerName;
    }

    public void setWorkerName(String workerName) {
        this.workerName = workerName;
    }

    public String getHostname() {
        return hostname;
    }

    public void setHostname(String hostname) {
        this.hostname = hostname;
    }

    public WorkerStatus getStatus() {
        return status;
    }

    public void setStatus(WorkerStatus status) {
        this.status = status;
    }

    public String getSoftwareVersion() {
        return softwareVersion;
    }

    public void setSoftwareVersion(
            String softwareVersion
    ) {
        this.softwareVersion = softwareVersion;
    }

    public int getMaxConcurrentJobs() {
        return maxConcurrentJobs;
    }

    public void setMaxConcurrentJobs(
            int maxConcurrentJobs
    ) {
        this.maxConcurrentJobs = maxConcurrentJobs;
    }

    public int getActiveJobs() {
        return activeJobs;
    }

    public void setActiveJobs(int activeJobs) {
        this.activeJobs = activeJobs;
    }

    public int getHeartbeatIntervalSeconds() {
        return heartbeatIntervalSeconds;
    }

    public void setHeartbeatIntervalSeconds(
            int heartbeatIntervalSeconds
    ) {
        this.heartbeatIntervalSeconds =
                heartbeatIntervalSeconds;
    }

    public List<JobType> getSupportedJobTypes() {
        return supportedJobTypes;
    }

    public void setSupportedJobTypes(
            List<JobType> supportedJobTypes
    ) {
        this.supportedJobTypes =
                supportedJobTypes == null
                        ? new ArrayList<>()
                        : new ArrayList<>(supportedJobTypes);
    }

    public Map<String, Object> getMetadata() {
        return metadata;
    }

    public void setMetadata(
            Map<String, Object> metadata
    ) {
        this.metadata = metadata == null
                ? new LinkedHashMap<>()
                : new LinkedHashMap<>(metadata);
    }

    public Instant getRegisteredAt() {
        return registeredAt;
    }

    public void setRegisteredAt(Instant registeredAt) {
        this.registeredAt = registeredAt;
    }

    public Instant getLastHeartbeatAt() {
        return lastHeartbeatAt;
    }

    public void setLastHeartbeatAt(
            Instant lastHeartbeatAt
    ) {
        this.lastHeartbeatAt = lastHeartbeatAt;
    }

    public Instant getDisconnectedAt() {
        return disconnectedAt;
    }

    public void setDisconnectedAt(
            Instant disconnectedAt
    ) {
        this.disconnectedAt = disconnectedAt;
    }

    public int getAvailableSlots() {
        return Math.max(
                0,
                maxConcurrentJobs - activeJobs
        );
    }

    public boolean hasAvailableCapacity() {
        return (
                status == WorkerStatus.ONLINE
                || status == WorkerStatus.BUSY
        ) && getAvailableSlots() > 0;
    }

    public boolean supportsJobType(JobType jobType) {
        return jobType != null
                && supportedJobTypes.contains(jobType);
    }
}
