package com.taskmesh.backend.repository;

import com.taskmesh.backend.entity.ProcessedEvent;
import com.taskmesh.common.domain.AggregateType;
import com.taskmesh.common.domain.EventType;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.repository.Repository;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface ProcessedEventRepository
        extends Repository<ProcessedEvent, Long> {

    <S extends ProcessedEvent> S save(S entity);

    Optional<ProcessedEvent> findById(Long id);

    Optional<ProcessedEvent>
    findByConsumerNameAndEventId(
            String consumerName,
            UUID eventId
    );

    Optional<ProcessedEvent>
    findByConsumerNameAndTopicAndKafkaPartitionAndKafkaOffset(
            String consumerName,
            String topic,
            Integer kafkaPartition,
            Long kafkaOffset
    );

    boolean existsByConsumerNameAndEventId(
            String consumerName,
            UUID eventId
    );

    boolean
    existsByConsumerNameAndTopicAndKafkaPartitionAndKafkaOffset(
            String consumerName,
            String topic,
            Integer kafkaPartition,
            Long kafkaOffset
    );

    Page<ProcessedEvent> findAll(
            Pageable pageable
    );

    Page<ProcessedEvent> findByEventId(
            UUID eventId,
            Pageable pageable
    );

    Page<ProcessedEvent> findByConsumerName(
            String consumerName,
            Pageable pageable
    );

    Page<ProcessedEvent> findByEventType(
            EventType eventType,
            Pageable pageable
    );

    Page<ProcessedEvent>
    findByConsumerNameAndEventType(
            String consumerName,
            EventType eventType,
            Pageable pageable
    );

    Page<ProcessedEvent>
    findByAggregateTypeAndAggregateId(
            AggregateType aggregateType,
            String aggregateId,
            Pageable pageable
    );

    Page<ProcessedEvent> findByCorrelationId(
            UUID correlationId,
            Pageable pageable
    );

    Page<ProcessedEvent> findByProcessedAtBetween(
            Instant from,
            Instant to,
            Pageable pageable
    );

    List<ProcessedEvent>
    findByProcessedAtBeforeOrderByProcessedAtAscIdAsc(
            Instant threshold,
            Pageable pageable
    );

    long count();

    long countByConsumerName(String consumerName);

    long countByEventId(UUID eventId);

    long countByEventType(EventType eventType);

    long countByConsumerNameAndEventType(
            String consumerName,
            EventType eventType
    );
}
