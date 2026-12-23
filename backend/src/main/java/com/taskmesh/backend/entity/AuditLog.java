package com.taskmesh.backend.entity;

import com.taskmesh.common.domain.AuditActorType;
import com.taskmesh.common.domain.AuditOutcome;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Table;

import org.hibernate.annotations.Immutable;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

import java.net.InetAddress;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

@Entity
@Immutable
@Table(name = "audit_logs")
public class AuditLog
        extends AbstractAppendOnlyEntity {

    @Column(
            name = "audit_id",
            nullable = false,
            unique = true,
            updatable = false
    )
    private UUID auditId = UUID.randomUUID();

    @Enumerated(EnumType.STRING)
    @Column(
            name = "actor_type",
            nullable = false,
            length = 20,
            updatable = false
    )
    private AuditActorType actorType;

    @Column(
            name = "actor_user_id",
            updatable = false
    )
    private Long actorUserId;

    @Column(
            name = "actor_identifier",
            nullable = false,
            length = 150,
            updatable = false
    )
    private String actorIdentifier;

    @Column(
            name = "action",
            nullable = false,
            length = 100,
            updatable = false
    )
    private String action;

    @Column(
            name = "resource_type",
            nullable = false,
            length = 100,
            updatable = false
    )
    private String resourceType;

    @Column(
            name = "resource_id",
            length = 150,
            updatable = false
    )
    private String resourceId;

    @Enumerated(EnumType.STRING)
    @Column(
            name = "outcome",
            nullable = false,
            length = 20,
            updatable = false
    )
    private AuditOutcome outcome =
            AuditOutcome.SUCCESS;

    @Column(
            name = "description",
            length = 2000,
            updatable = false
    )
    private String description;

    @JdbcTypeCode(SqlTypes.JSON)
    @Column(
            name = "previous_state",
            columnDefinition = "jsonb",
            updatable = false
    )
    private Map<String, Object> previousState;

    @JdbcTypeCode(SqlTypes.JSON)
    @Column(
            name = "new_state",
            columnDefinition = "jsonb",
            updatable = false
    )
    private Map<String, Object> newState;

    @JdbcTypeCode(SqlTypes.JSON)
    @Column(
            name = "metadata",
            nullable = false,
            columnDefinition = "jsonb",
            updatable = false
    )
    private Map<String, Object> metadata =
            new LinkedHashMap<>();

    @Column(
            name = "correlation_id",
            updatable = false
    )
    private UUID correlationId;

    @JdbcTypeCode(SqlTypes.INET)
    @Column(
            name = "ip_address",
            columnDefinition = "inet",
            updatable = false
    )
    private InetAddress ipAddress;

    @Column(
            name = "user_agent",
            length = 1000,
            updatable = false
    )
    private String userAgent;

    @Column(
            name = "occurred_at",
            nullable = false,
            updatable = false
    )
    private Instant occurredAt = Instant.now();

    public AuditLog() {
    }

    public UUID getAuditId() {
        return auditId;
    }

    public AuditActorType getActorType() {
        return actorType;
    }

    public void setActorType(
            AuditActorType actorType
    ) {
        this.actorType = actorType;
    }

    public Long getActorUserId() {
        return actorUserId;
    }

    public void setActorUserId(Long actorUserId) {
        this.actorUserId = actorUserId;
    }

    public String getActorIdentifier() {
        return actorIdentifier;
    }

    public void setActorIdentifier(
            String actorIdentifier
    ) {
        this.actorIdentifier = actorIdentifier;
    }

    public String getAction() {
        return action;
    }

    public void setAction(String action) {
        this.action = action;
    }

    public String getResourceType() {
        return resourceType;
    }

    public void setResourceType(
            String resourceType
    ) {
        this.resourceType = resourceType;
    }

    public String getResourceId() {
        return resourceId;
    }

    public void setResourceId(String resourceId) {
        this.resourceId = resourceId;
    }

    public AuditOutcome getOutcome() {
        return outcome;
    }

    public void setOutcome(AuditOutcome outcome) {
        this.outcome = outcome;
    }

    public String getDescription() {
        return description;
    }

    public void setDescription(String description) {
        this.description = description;
    }

    public Map<String, Object> getPreviousState() {
        return previousState;
    }

    public void setPreviousState(
            Map<String, Object> previousState
    ) {
        this.previousState =
                previousState == null
                        ? null
                        : new LinkedHashMap<>(
                                previousState
                        );
    }

    public Map<String, Object> getNewState() {
        return newState;
    }

    public void setNewState(
            Map<String, Object> newState
    ) {
        this.newState = newState == null
                ? null
                : new LinkedHashMap<>(newState);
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

    public UUID getCorrelationId() {
        return correlationId;
    }

    public void setCorrelationId(
            UUID correlationId
    ) {
        this.correlationId = correlationId;
    }

    public InetAddress getIpAddress() {
        return ipAddress;
    }

    public void setIpAddress(
            InetAddress ipAddress
    ) {
        this.ipAddress = ipAddress;
    }

    public String getUserAgent() {
        return userAgent;
    }

    public void setUserAgent(String userAgent) {
        this.userAgent = userAgent;
    }

    public Instant getOccurredAt() {
        return occurredAt;
    }

    public void setOccurredAt(Instant occurredAt) {
        this.occurredAt = occurredAt;
    }

    public boolean isSuccessful() {
        return outcome == AuditOutcome.SUCCESS;
    }

    public boolean isDenied() {
        return outcome == AuditOutcome.DENIED;
    }

    public boolean isUserAction() {
        return actorType == AuditActorType.USER;
    }
}
