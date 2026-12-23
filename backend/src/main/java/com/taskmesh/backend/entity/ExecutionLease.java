package com.taskmesh.backend.entity;

import com.taskmesh.common.domain.LeaseStatus;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Table;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

@Entity
@Table(name = "execution_leases")
public class ExecutionLease
        extends AbstractVersionedEntity {

    @Column(
            name = "lease_id",
            nullable = false,
            unique = true
    )
    private UUID leaseId = UUID.randomUUID();

    @Column(
            name = "execution_id",
            nullable = false,
            unique = true
    )
    private Long executionId;

    @Column(
            name = "attempt_id",
            nullable = false,
            unique = true
    )
    private Long attemptId;

    @Column(name = "worker_id", nullable = false)
    private Long workerId;

    @Column(
            name = "worker_instance_id",
            nullable = false
    )
    private UUID workerInstanceId;

    @Column(name = "fencing_token", nullable = false)
    private Long fencingToken;

    @Enumerated(EnumType.STRING)
    @Column(
            name = "status",
            nullable = false,
            length = 20
    )
    private LeaseStatus status = LeaseStatus.ACTIVE;

    @Column(name = "acquired_at", nullable = false)
    private Instant acquiredAt = Instant.now();

    @Column(name = "renewed_at", nullable = false)
    private Instant renewedAt = acquiredAt;

    @Column(name = "expires_at", nullable = false)
    private Instant expiresAt;

    @Column(name = "released_at")
    private Instant releasedAt;

    @Column(name = "release_reason", length = 500)
    private String releaseReason;

    @Column(name = "renewal_count", nullable = false)
    private long renewalCount = 0;

    public ExecutionLease() {
    }

    public UUID getLeaseId() {
        return leaseId;
    }

    public void setLeaseId(UUID leaseId) {
        this.leaseId = leaseId;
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

    public Long getFencingToken() {
        return fencingToken;
    }

    public void setFencingToken(Long fencingToken) {
        this.fencingToken = fencingToken;
    }

    public LeaseStatus getStatus() {
        return status;
    }

    public void setStatus(LeaseStatus status) {
        this.status = status;
    }

    public Instant getAcquiredAt() {
        return acquiredAt;
    }

    public void setAcquiredAt(Instant acquiredAt) {
        this.acquiredAt = acquiredAt;
    }

    public Instant getRenewedAt() {
        return renewedAt;
    }

    public void setRenewedAt(Instant renewedAt) {
        this.renewedAt = renewedAt;
    }

    public Instant getExpiresAt() {
        return expiresAt;
    }

    public void setExpiresAt(Instant expiresAt) {
        this.expiresAt = expiresAt;
    }

    public Instant getReleasedAt() {
        return releasedAt;
    }

    public void setReleasedAt(Instant releasedAt) {
        this.releasedAt = releasedAt;
    }

    public String getReleaseReason() {
        return releaseReason;
    }

    public void setReleaseReason(String releaseReason) {
        this.releaseReason = releaseReason;
    }

    public long getRenewalCount() {
        return renewalCount;
    }

    public void setRenewalCount(long renewalCount) {
        this.renewalCount = renewalCount;
    }

    public boolean isActive() {
        return status == LeaseStatus.ACTIVE;
    }

    public boolean isExpiredAt(Instant referenceTime) {
        return referenceTime != null
                && expiresAt != null
                && !expiresAt.isAfter(referenceTime);
    }

    public boolean isValidAt(Instant referenceTime) {
        return isActive()
                && referenceTime != null
                && acquiredAt != null
                && expiresAt != null
                && !referenceTime.isBefore(acquiredAt)
                && expiresAt.isAfter(referenceTime);
    }

    public boolean isOwnedBy(
            Long expectedWorkerId,
            UUID expectedInstanceId,
            Long expectedFencingToken
    ) {
        return expectedWorkerId != null
                && expectedInstanceId != null
                && expectedFencingToken != null
                && expectedFencingToken > 0
                && Objects.equals(
                        workerId, expectedWorkerId
                )
                && Objects.equals(
                        workerInstanceId,
                        expectedInstanceId
                )
                && Objects.equals(
                        fencingToken,
                        expectedFencingToken
                );
    }

    public boolean canBeUsedBy(
            Long expectedWorkerId,
            UUID expectedInstanceId,
            Long expectedFencingToken,
            Instant referenceTime
    ) {
        return isValidAt(referenceTime)
                && isOwnedBy(
                        expectedWorkerId,
                        expectedInstanceId,
                        expectedFencingToken
                );
    }
}
