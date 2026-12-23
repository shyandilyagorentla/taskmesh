package com.taskmesh.backend.entity;

import com.taskmesh.common.domain.AggregateType;
import com.taskmesh.common.domain.EventType;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.UniqueConstraint;

import org.hibernate.annotations.Immutable;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

@Entity
@Immutable
@Table(
        name = "processed_events",
        uniqueConstraints = {
                @UniqueConstraint(
                        name = "uq_processed_events_consumer_event",
                        columnNames = {
                                "consumer_name",
                                "event_id"
                        }
                ),
                @UniqueConstraint(
                        name = "uq_processed_events_consumer_offset",
                        columnNames = {
                                "consumer_name",
                                "topic",
                                "kafka_partition",
                                "kafka_offset"
                        }
                )
        }
)
public class ProcessedEvent {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(
            name = "event_id",
            nullable = false,
            updatable = false
    )
    private UUID eventId;

    @Column(
            name = "consumer_name",
            nullable = false,
            length = 150,
            updatable = false
    )
    private String consumerName;

    @Enumerated(EnumType.STRING)
    @Column(
            name = "event_type",
            nullable = false,
            length = 100,
            updatable = false
    )
    private EventType eventType;

    @Column(
            name = "event_version",
            nullable = false,
            updatable = false
    )
    private int eventVersion = 1;

    @Column(
            name = "topic",
            nullable = false,
            length = 249,
            updatable = false
    )
    private String topic;

    @Column(
            name = "kafka_partition",
            nullable = false,
            updatable = false
    )
    private Integer kafkaPartition;

    @Column(
            name = "kafka_offset",
            nullable = false,
            updatable = false
    )
    private Long kafkaOffset;

    @Enumerated(EnumType.STRING)
    @Column(
            name = "aggregate_type",
            length = 100,
            updatable = false
    )
    private AggregateType aggregateType;

    @Column(
            name = "aggregate_id",
            length = 150,
            updatable = false
    )
    private String aggregateId;

    @Column(
            name = "correlation_id",
            updatable = false
    )
    private UUID correlationId;

    @Column(
            name = "processing_duration_ms",
            updatable = false
    )
    private Long processingDurationMs;

    @Column(
            name = "processed_at",
            nullable = false,
            updatable = false
    )
    private Instant processedAt = Instant.now();

    public ProcessedEvent() {
    }

    public Long getId() {
        return id;
    }

    public UUID getEventId() {
        return eventId;
    }

    public void setEventId(UUID eventId) {
        this.eventId = eventId;
    }

    public String getConsumerName() {
        return consumerName;
    }

    public void setConsumerName(
            String consumerName
    ) {
        this.consumerName = consumerName;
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

    public UUID getCorrelationId() {
        return correlationId;
    }

    public void setCorrelationId(UUID correlationId) {
        this.correlationId = correlationId;
    }

    public Long getProcessingDurationMs() {
        return processingDurationMs;
    }

    public void setProcessingDurationMs(
            Long processingDurationMs
    ) {
        this.processingDurationMs =
                processingDurationMs;
    }

    public Instant getProcessedAt() {
        return processedAt;
    }

    public void setProcessedAt(Instant processedAt) {
        this.processedAt = processedAt;
    }

    public boolean matchesEvent(
            String expectedConsumer,
            UUID expectedEventId
    ) {
        return expectedConsumer != null
                && expectedEventId != null
                && Objects.equals(
                        consumerName,
                        expectedConsumer
                )
                && Objects.equals(
                        eventId,
                        expectedEventId
                );
    }

    public boolean matchesKafkaPosition(
            String expectedConsumer,
            String expectedTopic,
            Integer expectedPartition,
            Long expectedOffset
    ) {
        return expectedConsumer != null
                && expectedTopic != null
                && expectedPartition != null
                && expectedOffset != null
                && expectedPartition >= 0
                && expectedOffset >= 0
                && Objects.equals(
                        consumerName,
                        expectedConsumer
                )
                && Objects.equals(topic, expectedTopic)
                && Objects.equals(
                        kafkaPartition,
                        expectedPartition
                )
                && Objects.equals(
                        kafkaOffset,
                        expectedOffset
                );
    }
}
