package com.taskmesh.backend.entity;

import com.taskmesh.common.domain.AggregateType;
import com.taskmesh.common.domain.EventType;
import com.taskmesh.common.domain.OutboxStatus;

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
import java.util.Objects;
import java.util.UUID;

@Entity
@Table(name = "outbox_events")
public class OutboxEvent extends AbstractVersionedEntity {

    @Column(
            name = "event_id",
            nullable = false,
            unique = true,
            updatable = false
    )
    private UUID eventId = UUID.randomUUID();

    @Enumerated(EnumType.STRING)
    @Column(
            name = "aggregate_type",
            nullable = false,
            length = 100
    )
    private AggregateType aggregateType;

    @Column(
            name = "aggregate_id",
            nullable = false,
            length = 150
    )
    private String aggregateId;

    @Enumerated(EnumType.STRING)
    @Column(
            name = "event_type",
            nullable = false,
            length = 100
    )
    private EventType eventType;

    @Column(
            name = "event_version",
            nullable = false
    )
    private int eventVersion = 1;

    @Column(
            name = "topic",
            nullable = false,
            length = 249
    )
    private String topic;

    @Column(
            name = "partition_key",
            nullable = false,
            length = 255
    )
    private String partitionKey;

    @JdbcTypeCode(SqlTypes.JSON)
    @Column(
            name = "payload",
            nullable = false,
            columnDefinition = "jsonb"
    )
    private Map<String, Object> payload =
            new LinkedHashMap<>();

    @JdbcTypeCode(SqlTypes.JSON)
    @Column(
            name = "headers",
            nullable = false,
            columnDefinition = "jsonb"
    )
    private Map<String, Object> headers =
            new LinkedHashMap<>();

    @Column(name = "correlation_id")
    private UUID correlationId;

    @Column(name = "causation_id")
    private UUID causationId;

    @Enumerated(EnumType.STRING)
    @Column(
            name = "status",
            nullable = false,
            length = 20
    )
    private OutboxStatus status = OutboxStatus.PENDING;

    @Column(
            name = "publish_attempts",
            nullable = false
    )
    private int publishAttempts = 0;

    @Column(
            name = "max_publish_attempts",
            nullable = false
    )
    private int maxPublishAttempts = 10;

    @Column(
            name = "next_attempt_at",
            nullable = false
    )
    private Instant nextAttemptAt = Instant.now();

    @Column(name = "claimed_by", length = 150)
    private String claimedBy;

    @Column(name = "claim_token")
    private UUID claimToken;

    @Column(name = "claimed_at")
    private Instant claimedAt;

    @Column(name = "claim_expires_at")
    private Instant claimExpiresAt;

    @Column(name = "published_at")
    private Instant publishedAt;

    @Column(name = "kafka_partition")
    private Integer kafkaPartition;

    @Column(name = "kafka_offset")
    private Long kafkaOffset;

    @Column(name = "last_error", length = 4000)
    private String lastError;

    @Column(name = "occurred_at", nullable = false)
    private Instant occurredAt = Instant.now();

    public OutboxEvent() {
    }

    public UUID getEventId() {
        return eventId;
    }

    public AggregateType getAggregateType() {
        return aggregateType;
    }

    public void setAggregateType(
            AggregateType aggregateType
    ) {
        this.aggregateType = aggregateType;
    }

    public String getAggregateId() {
        return aggregateId;
    }

    public void setAggregateId(String aggregateId) {
        this.aggregateId = aggregateId;
    }

    public EventType getEventType() {
        return eventType;
    }

    public void setEventType(EventType eventType) {
        this.eventType = eventType;
    }

    public int getEventVersion() {
        return eventVersion;
    }

    public void setEventVersion(int eventVersion) {
        this.eventVersion = eventVersion;
    }

    public String getTopic() {
        return topic;
    }

    public void setTopic(String topic) {
        this.topic = topic;
    }

    public String getPartitionKey() {
        return partitionKey;
    }

    public void setPartitionKey(String partitionKey) {
        this.partitionKey = partitionKey;
    }

    public Map<String, Object> getPayload() {
        return payload;
    }

    public void setPayload(
            Map<String, Object> payload
    ) {
        this.payload = payload == null
                ? new LinkedHashMap<>()
                : new LinkedHashMap<>(payload);
    }

    public Map<String, Object> getHeaders() {
        return headers;
    }

    public void setHeaders(
            Map<String, Object> headers
    ) {
        this.headers = headers == null
                ? new LinkedHashMap<>()
                : new LinkedHashMap<>(headers);
    }

    public UUID getCorrelationId() {
        return correlationId;
    }

    public void setCorrelationId(UUID correlationId) {
        this.correlationId = correlationId;
    }

    public UUID getCausationId() {
        return causationId;
    }

    public void setCausationId(UUID causationId) {
        this.causationId = causationId;
    }

    public OutboxStatus getStatus() {
        return status;
    }

    public void setStatus(OutboxStatus status) {
        this.status = status;
    }

    public int getPublishAttempts() {
        return publishAttempts;
    }

    public void setPublishAttempts(
            int publishAttempts
    ) {
        this.publishAttempts = publishAttempts;
    }

    public int getMaxPublishAttempts() {
        return maxPublishAttempts;
    }

    public void setMaxPublishAttempts(
            int maxPublishAttempts
    ) {
        this.maxPublishAttempts = maxPublishAttempts;
    }

    public Instant getNextAttemptAt() {
        return nextAttemptAt;
    }

    public void setNextAttemptAt(
            Instant nextAttemptAt
    ) {
        this.nextAttemptAt = nextAttemptAt;
    }

    public String getClaimedBy() {
        return claimedBy;
    }

    public void setClaimedBy(String claimedBy) {
        this.claimedBy = claimedBy;
    }

    public UUID getClaimToken() {
        return claimToken;
    }

    public void setClaimToken(UUID claimToken) {
        this.claimToken = claimToken;
    }

    public Instant getClaimedAt() {
        return claimedAt;
    }

    public void setClaimedAt(Instant claimedAt) {
        this.claimedAt = claimedAt;
    }

    public Instant getClaimExpiresAt() {
        return claimExpiresAt;
    }

    public void setClaimExpiresAt(
            Instant claimExpiresAt
    ) {
        this.claimExpiresAt = claimExpiresAt;
    }

    public Instant getPublishedAt() {
        return publishedAt;
    }

    public void setPublishedAt(Instant publishedAt) {
        this.publishedAt = publishedAt;
    }

    public Integer getKafkaPartition() {
        return kafkaPartition;
    }

    public void setKafkaPartition(
            Integer kafkaPartition
    ) {
        this.kafkaPartition = kafkaPartition;
    }

    public Long getKafkaOffset() {
        return kafkaOffset;
    }

    public void setKafkaOffset(Long kafkaOffset) {
        this.kafkaOffset = kafkaOffset;
    }

    public String getLastError() {
        return lastError;
    }

    public void setLastError(String lastError) {
        this.lastError = lastError;
    }

    public Instant getOccurredAt() {
        return occurredAt;
    }

    public void setOccurredAt(Instant occurredAt) {
        this.occurredAt = occurredAt;
    }

    public boolean isPending() {
        return status == OutboxStatus.PENDING;
    }

    public boolean isProcessing() {
        return status == OutboxStatus.PROCESSING;
    }

    public boolean isPublished() {
        return status == OutboxStatus.PUBLISHED;
    }

    public boolean isFailed() {
        return status == OutboxStatus.FAILED;
    }

    public boolean isTerminal() {
        return status != null && status.isTerminal();
    }

    public boolean hasRemainingAttempts() {
        return publishAttempts >= 0
                && publishAttempts < maxPublishAttempts;
    }

    public boolean isReadyAt(Instant referenceTime) {
        return isPending()
                && hasRemainingAttempts()
                && referenceTime != null
                && nextAttemptAt != null
                && !nextAttemptAt.isAfter(referenceTime);
    }

    public boolean isClaimExpiredAt(
            Instant referenceTime
    ) {
        return isProcessing()
                && referenceTime != null
                && claimExpiresAt != null
                && !claimExpiresAt.isAfter(referenceTime);
    }

    public boolean isClaimedBy(
            String expectedPublisher,
            UUID expectedClaimToken
    ) {
        return isProcessing()
                && expectedPublisher != null
                && !expectedPublisher.isBlank()
                && expectedClaimToken != null
                && Objects.equals(
                        claimedBy,
                        expectedPublisher
                )
                && Objects.equals(
                        claimToken,
                        expectedClaimToken
                );
    }

    public boolean hasValidClaim(
            String expectedPublisher,
            UUID expectedClaimToken,
            Instant referenceTime
    ) {
        return isClaimedBy(
                    expectedPublisher,
                    expectedClaimToken
                )
                && referenceTime != null
                && claimedAt != null
                && claimExpiresAt != null
                && !referenceTime.isBefore(claimedAt)
                && claimExpiresAt.isAfter(referenceTime);
    }
}
