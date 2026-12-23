package com.taskmesh.backend.repository;

import com.taskmesh.backend.entity.OutboxEvent;
import com.taskmesh.common.domain.AggregateType;
import com.taskmesh.common.domain.EventType;
import com.taskmesh.common.domain.OutboxStatus;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public interface OutboxEventRepository
        extends JpaRepository<OutboxEvent, Long> {

    Optional<OutboxEvent> findByEventId(
            UUID eventId
    );

    Optional<OutboxEvent>
    findByEventIdAndStatus(
            UUID eventId,
            OutboxStatus status
    );

    Optional<OutboxEvent>
    findByEventIdAndClaimTokenAndStatus(
            UUID eventId,
            UUID claimToken,
            OutboxStatus status
    );

    boolean existsByEventId(UUID eventId);

    Page<OutboxEvent> findByStatus(
            OutboxStatus status,
            Pageable pageable
    );

    Page<OutboxEvent> findByEventType(
            EventType eventType,
            Pageable pageable
    );

    Page<OutboxEvent> findByEventTypeAndStatus(
            EventType eventType,
            OutboxStatus status,
            Pageable pageable
    );

    Page<OutboxEvent>
    findByAggregateTypeAndAggregateIdOrderByCreatedAtAscIdAsc(
            AggregateType aggregateType,
            String aggregateId,
            Pageable pageable
    );

    Page<OutboxEvent> findByTopic(
            String topic,
            Pageable pageable
    );

    Page<OutboxEvent> findByCorrelationId(
            UUID correlationId,
            Pageable pageable
    );

    Page<OutboxEvent> findByCausationId(
            UUID causationId,
            Pageable pageable
    );

    Page<OutboxEvent> findByCreatedAtBetween(
            Instant from,
            Instant to,
            Pageable pageable
    );

    @Query("""
            SELECT e
            FROM OutboxEvent e
            WHERE e.status = :status
              AND e.nextAttemptAt <= :referenceTime
              AND e.publishAttempts < e.maxPublishAttempts
            ORDER BY e.nextAttemptAt ASC, e.id ASC
            """)
    List<OutboxEvent> findReadyForPublication(
            @Param("status")
            OutboxStatus status,
            @Param("referenceTime")
            Instant referenceTime,
            Pageable pageable
    );

    List<OutboxEvent>
    findByStatusAndClaimExpiresAtLessThanEqualOrderByClaimExpiresAtAscIdAsc(
            OutboxStatus status,
            Instant referenceTime,
            Pageable pageable
    );

    List<OutboxEvent>
    findByStatusAndPublishedAtBeforeOrderByPublishedAtAscIdAsc(
            OutboxStatus status,
            Instant threshold,
            Pageable pageable
    );

    List<OutboxEvent>
    findByStatusAndClaimedByOrderByIdAsc(
            OutboxStatus status,
            String claimedBy,
            Pageable pageable
    );

    long countByStatus(OutboxStatus status);

    long countByEventType(EventType eventType);

    long countByEventTypeAndStatus(
            EventType eventType,
            OutboxStatus status
    );

    long countByStatusAndClaimExpiresAtLessThanEqual(
            OutboxStatus status,
            Instant referenceTime
    );

    @Query("""
            SELECT COUNT(e)
            FROM OutboxEvent e
            WHERE e.status = :status
              AND e.publishAttempts >= e.maxPublishAttempts
            """)
    long countExhaustedEvents(
            @Param("status")
            OutboxStatus status
    );
}
