package com.taskmesh.backend.integration;

import com.taskmesh.backend.entity.OutboxEvent;
import com.taskmesh.backend.entity.ProcessedEvent;
import com.taskmesh.backend.repository.OutboxEventRepository;
import com.taskmesh.backend.repository.ProcessedEventRepository;
import com.taskmesh.common.domain.AggregateType;
import com.taskmesh.common.domain.EventType;
import com.taskmesh.common.domain.OutboxStatus;

import jakarta.persistence.EntityManager;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.domain.PageRequest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.transaction.annotation.Transactional;

import java.sql.SQLException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
@Transactional
class EventPersistenceIntegrationTest {

    private static final String TOPIC =
            "taskmesh.execution.events";

    private static final String CONSUMER =
            "test-execution-consumer";

    @Autowired
    private EntityManager entityManager;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private OutboxEventRepository outboxRepository;

    @Autowired
    private ProcessedEventRepository processedRepository;

    private Instant now;

    @BeforeEach
    void verifyTestDatabase() {

        assertEquals(
                "taskmesh_test",
                jdbcTemplate.queryForObject(
                        "SELECT current_database()",
                        String.class
                ),
                "Refusing to write outside test database"
        );

        now = Instant.now()
                .truncatedTo(ChronoUnit.SECONDS);
    }

    private OutboxEvent createEvent(
            Instant nextAttemptAt
    ) {

        OutboxEvent event = new OutboxEvent();

        event.setAggregateType(
                AggregateType.EXECUTION
        );

        event.setAggregateId(
                UUID.randomUUID().toString()
        );

        event.setEventType(
                EventType.EXECUTION_QUEUED
        );

        event.setEventVersion(1);
        event.setTopic(TOPIC);

        event.setPartitionKey(
                event.getAggregateId()
        );

        event.setPayload(
                Map.of(
                        "status", "QUEUED",
                        "priority", "NORMAL",
                        "attemptCount", 0
                )
        );

        event.setHeaders(
                Map.of(
                        "source", "taskmesh-backend",
                        "environment", "test"
                )
        );

        event.setCorrelationId(UUID.randomUUID());
        event.setCausationId(UUID.randomUUID());

        event.setOccurredAt(now);
        event.setNextAttemptAt(nextAttemptAt);

        return outboxRepository.saveAndFlush(
                event
        );
    }

    private UUID claimEvent(
            OutboxEvent event,
            String publisher,
            Instant claimedAt,
            Instant expiresAt
    ) {

        UUID token = UUID.randomUUID();

        event.setStatus(
                OutboxStatus.PROCESSING
        );

        event.setClaimedBy(publisher);
        event.setClaimToken(token);
        event.setClaimedAt(claimedAt);
        event.setClaimExpiresAt(expiresAt);

        event.setPublishAttempts(
                event.getPublishAttempts() + 1
        );

        entityManager.flush();

        return token;
    }

    private void clearClaim(
            OutboxEvent event
    ) {

        event.setClaimedBy(null);
        event.setClaimToken(null);
        event.setClaimedAt(null);
        event.setClaimExpiresAt(null);
    }

    private ProcessedEvent createProcessedEvent(
            UUID eventId,
            String consumer,
            int partition,
            long offset
    ) {

        ProcessedEvent processed =
                new ProcessedEvent();

        processed.setEventId(eventId);
        processed.setConsumerName(consumer);

        processed.setEventType(
                EventType.EXECUTION_QUEUED
        );

        processed.setEventVersion(1);

        processed.setTopic(TOPIC);
        processed.setKafkaPartition(partition);
        processed.setKafkaOffset(offset);

        processed.setAggregateType(
                AggregateType.EXECUTION
        );

        processed.setAggregateId(
                UUID.randomUUID().toString()
        );

        processed.setCorrelationId(
                UUID.randomUUID()
        );

        processed.setProcessingDurationMs(25L);
        processed.setProcessedAt(now);

        ProcessedEvent saved =
                processedRepository.save(processed);

        entityManager.flush();

        return saved;
    }

    private void reloadEntities() {

        entityManager.flush();
        entityManager.clear();
    }

    // ========================================
    // OUTBOX EVENT TESTS
    // ========================================

    @Test
    void shouldPersistOutboxEventWithJsonAttributes() {

        OutboxEvent event = createEvent(now);

        reloadEntities();

        OutboxEvent saved = outboxRepository
                .findByEventId(event.getEventId())
                .orElseThrow();

        assertNotNull(saved.getId());
        assertNotNull(saved.getEventId());

        assertEquals(
                AggregateType.EXECUTION,
                saved.getAggregateType()
        );

        assertEquals(
                EventType.EXECUTION_QUEUED,
                saved.getEventType()
        );

        assertEquals(1, saved.getEventVersion());
        assertEquals(TOPIC, saved.getTopic());

        assertEquals(
                saved.getAggregateId(),
                saved.getPartitionKey()
        );

        assertEquals(
                "QUEUED",
                saved.getPayload().get("status")
        );

        assertEquals(
                "taskmesh-backend",
                saved.getHeaders().get("source")
        );

        assertEquals(
                event.getCorrelationId(),
                saved.getCorrelationId()
        );

        assertEquals(
                event.getCausationId(),
                saved.getCausationId()
        );

        assertTrue(saved.isPending());

        assertEquals(0, saved.getPublishAttempts());
        assertEquals(10, saved.getMaxPublishAttempts());
        assertEquals(0L, saved.getVersion());

        assertNotNull(saved.getCreatedAt());
        assertNotNull(saved.getUpdatedAt());
    }

    @Test
    void shouldRetrieveReadyEventsInCorrectOrder() {

        OutboxEvent older = createEvent(
                now.minusSeconds(60)
        );

        OutboxEvent newer = createEvent(
                now.minusSeconds(10)
        );

        OutboxEvent future = createEvent(
                now.plusSeconds(120)
        );

        OutboxEvent exhausted = createEvent(now);

        exhausted.setPublishAttempts(
                exhausted.getMaxPublishAttempts()
        );

        reloadEntities();

        List<Long> ids = outboxRepository
                .findReadyForPublication(
                        OutboxStatus.PENDING,
                        now,
                        PageRequest.of(0, 100)
                )
                .stream()
                .map(OutboxEvent::getId)
                .toList();

        assertTrue(ids.contains(older.getId()));
        assertTrue(ids.contains(newer.getId()));

        assertFalse(ids.contains(future.getId()));
        assertFalse(ids.contains(exhausted.getId()));

        assertTrue(
                ids.indexOf(older.getId())
                        < ids.indexOf(newer.getId())
        );
    }

    @Test
    void shouldEvaluatePublicationEligibility() {

        OutboxEvent event = createEvent(
                now.plusSeconds(30)
        );

        reloadEntities();

        OutboxEvent saved = outboxRepository
                .findById(event.getId())
                .orElseThrow();

        assertTrue(saved.hasRemainingAttempts());

        assertFalse(saved.isReadyAt(now));

        assertTrue(
                saved.isReadyAt(
                        now.plusSeconds(30)
                )
        );

        assertFalse(saved.isReadyAt(null));

        assertFalse(saved.isTerminal());
    }

    @Test
    void shouldPersistPublisherClaim() {

        OutboxEvent event = createEvent(now);

        UUID token = claimEvent(
                event,
                "publisher-1",
                now,
                now.plusSeconds(60)
        );

        reloadEntities();

        OutboxEvent saved = outboxRepository
                .findByEventIdAndClaimTokenAndStatus(
                        event.getEventId(),
                        token,
                        OutboxStatus.PROCESSING
                )
                .orElseThrow();

        assertTrue(saved.isProcessing());

        assertEquals(
                "publisher-1",
                saved.getClaimedBy()
        );

        assertEquals(token, saved.getClaimToken());

        assertEquals(now, saved.getClaimedAt());

        assertEquals(
                now.plusSeconds(60),
                saved.getClaimExpiresAt()
        );

        assertEquals(1, saved.getPublishAttempts());

        assertTrue(
                saved.hasValidClaim(
                        "publisher-1", token, now
                )
        );

        assertFalse(saved.isReadyAt(now));
    }

    @Test
    void shouldRejectIncorrectClaimOwnership() {

        OutboxEvent event = createEvent(now);

        UUID token = claimEvent(
                event,
                "publisher-1",
                now,
                now.plusSeconds(60)
        );

        reloadEntities();

        OutboxEvent saved = outboxRepository
                .findById(event.getId())
                .orElseThrow();

        assertFalse(
                saved.hasValidClaim(
                        "publisher-2",
                        token,
                        now
                )
        );

        assertFalse(
                saved.hasValidClaim(
                        "publisher-1",
                        UUID.randomUUID(),
                        now
                )
        );

        assertFalse(
                saved.hasValidClaim(
                        "publisher-1",
                        token,
                        now.plusSeconds(60)
                )
        );

        assertTrue(
                outboxRepository
                        .findByEventIdAndClaimTokenAndStatus(
                                event.getEventId(),
                                UUID.randomUUID(),
                                OutboxStatus.PROCESSING
                        )
                        .isEmpty()
        );
    }

    @Test
    void shouldRetrieveExpiredPublicationClaims() {

        OutboxEvent expired = createEvent(
                now.minusSeconds(120)
        );

        OutboxEvent valid = createEvent(now);

        claimEvent(
                expired,
                "publisher-1",
                now.minusSeconds(60),
                now
        );

        claimEvent(
                valid,
                "publisher-2",
                now,
                now.plusSeconds(60)
        );

        reloadEntities();

        List<Long> ids = outboxRepository
                .findByStatusAndClaimExpiresAtLessThanEqualOrderByClaimExpiresAtAscIdAsc(
                        OutboxStatus.PROCESSING,
                        now,
                        PageRequest.of(0, 100)
                )
                .stream()
                .map(OutboxEvent::getId)
                .toList();

        assertTrue(ids.contains(expired.getId()));
        assertFalse(ids.contains(valid.getId()));

        OutboxEvent saved = outboxRepository
                .findById(expired.getId())
                .orElseThrow();

        assertTrue(saved.isClaimExpiredAt(now));
    }

    @Test
    void shouldPersistSuccessfulKafkaPublication() {

        OutboxEvent event = createEvent(now);

        claimEvent(
                event,
                "publisher-1",
                now,
                now.plusSeconds(60)
        );

        event.setStatus(OutboxStatus.PUBLISHED);
        event.setPublishedAt(now.plusSeconds(5));
        event.setKafkaPartition(2);
        event.setKafkaOffset(100L);

        clearClaim(event);

        reloadEntities();

        OutboxEvent saved = outboxRepository
                .findByEventId(event.getEventId())
                .orElseThrow();

        assertTrue(saved.isPublished());
        assertTrue(saved.isTerminal());

        assertEquals(1, saved.getPublishAttempts());

        assertEquals(
                now.plusSeconds(5),
                saved.getPublishedAt()
        );

        assertEquals(2, saved.getKafkaPartition());
        assertEquals(100L, saved.getKafkaOffset());

        assertNull(saved.getClaimedBy());
        assertNull(saved.getClaimToken());
        assertNull(saved.getClaimedAt());
        assertNull(saved.getClaimExpiresAt());

        assertFalse(saved.isReadyAt(now));
    }

    @Test
    void shouldRescheduleFailedPublicationAttempt() {

        OutboxEvent event = createEvent(now);

        claimEvent(
                event,
                "publisher-1",
                now,
                now.plusSeconds(60)
        );

        event.setStatus(OutboxStatus.PENDING);

        event.setLastError(
                "Simulated Kafka connection failure"
        );

        event.setNextAttemptAt(
                now.plusSeconds(30)
        );

        clearClaim(event);

        reloadEntities();

        OutboxEvent saved = outboxRepository
                .findById(event.getId())
                .orElseThrow();

        assertTrue(saved.isPending());
        assertTrue(saved.hasRemainingAttempts());

        assertEquals(1, saved.getPublishAttempts());

        assertEquals(
                "Simulated Kafka connection failure",
                saved.getLastError()
        );

        assertFalse(saved.isReadyAt(now));

        assertTrue(
                saved.isReadyAt(
                        now.plusSeconds(30)
                )
        );

        assertNull(saved.getClaimToken());
        assertNull(saved.getPublishedAt());
    }

    @Test
    void shouldDetectExhaustedPublicationAttempts() {

        OutboxEvent event = createEvent(now);

        event.setMaxPublishAttempts(3);
        event.setPublishAttempts(2);

        claimEvent(
                event,
                "publisher-1",
                now,
                now.plusSeconds(60)
        );

        event.setStatus(OutboxStatus.FAILED);

        event.setLastError(
                "Publication retry limit exhausted"
        );

        clearClaim(event);

        reloadEntities();

        OutboxEvent saved = outboxRepository
                .findById(event.getId())
                .orElseThrow();

        assertTrue(saved.isFailed());
        assertTrue(saved.isTerminal());

        assertEquals(3, saved.getPublishAttempts());

        assertFalse(saved.hasRemainingAttempts());
        assertFalse(saved.isReadyAt(now));

        assertEquals(
                1L,
                outboxRepository.countExhaustedEvents(
                        OutboxStatus.FAILED
                )
        );
    }

    @Test
    void shouldRetrieveAggregateAndCorrelationHistory() {

        OutboxEvent first = createEvent(now);
        OutboxEvent second = createEvent(now);

        second.setAggregateId(
                first.getAggregateId()
        );

        second.setPartitionKey(
                first.getPartitionKey()
        );

        second.setCorrelationId(
                first.getCorrelationId()
        );

        second.setCausationId(
                first.getEventId()
        );

        reloadEntities();

        var aggregateHistory = outboxRepository
                .findByAggregateTypeAndAggregateIdOrderByCreatedAtAscIdAsc(
                        AggregateType.EXECUTION,
                        first.getAggregateId(),
                        PageRequest.of(0, 10)
                );

        assertEquals(
                2L,
                aggregateHistory.getTotalElements()
        );

        assertEquals(
                List.of(first.getId(), second.getId()),
                aggregateHistory.getContent()
                        .stream()
                        .map(OutboxEvent::getId)
                        .toList()
        );

        assertEquals(
                2L,
                outboxRepository.findByCorrelationId(
                        first.getCorrelationId(),
                        PageRequest.of(0, 10)
                ).getTotalElements()
        );

        assertEquals(
                1L,
                outboxRepository.findByCausationId(
                        first.getEventId(),
                        PageRequest.of(0, 10)
                ).getTotalElements()
        );
    }

    // ========================================
    // PROCESSED EVENT TESTS
    // ========================================

    @Test
    void shouldPersistProcessedEventMetadata() {

        UUID eventId = UUID.randomUUID();

        ProcessedEvent processed =
                createProcessedEvent(
                        eventId,
                        CONSUMER,
                        1,
                        50L
                );

        reloadEntities();

        ProcessedEvent saved = processedRepository
                .findByConsumerNameAndEventId(
                        CONSUMER,
                        eventId
                )
                .orElseThrow();

        assertEquals(processed.getId(), saved.getId());
        assertEquals(eventId, saved.getEventId());

        assertEquals(CONSUMER, saved.getConsumerName());

        assertEquals(
                EventType.EXECUTION_QUEUED,
                saved.getEventType()
        );

        assertEquals(1, saved.getEventVersion());

        assertEquals(TOPIC, saved.getTopic());
        assertEquals(1, saved.getKafkaPartition());
        assertEquals(50L, saved.getKafkaOffset());

        assertEquals(
                AggregateType.EXECUTION,
                saved.getAggregateType()
        );

        assertEquals(25L, saved.getProcessingDurationMs());
        assertEquals(now, saved.getProcessedAt());

        assertTrue(
                saved.matchesEvent(CONSUMER, eventId)
        );
    }

    @Test
    void shouldAllowSameEventForDifferentConsumers() {

        UUID eventId = UUID.randomUUID();

        ProcessedEvent first =
                createProcessedEvent(
                        eventId,
                        "notification-consumer",
                        0,
                        100L
                );

        ProcessedEvent second =
                createProcessedEvent(
                        eventId,
                        "analytics-consumer",
                        0,
                        100L
                );

        reloadEntities();

        assertNotEquals(first.getId(), second.getId());

        assertEquals(
                2L,
                processedRepository.countByEventId(
                        eventId
                )
        );

        assertTrue(
                processedRepository
                        .existsByConsumerNameAndEventId(
                                "notification-consumer",
                                eventId
                        )
        );

        assertTrue(
                processedRepository
                        .existsByConsumerNameAndEventId(
                                "analytics-consumer",
                                eventId
                        )
        );

        assertFalse(
                processedRepository
                        .existsByConsumerNameAndEventId(
                                "unknown-consumer",
                                eventId
                        )
        );
    }

    @Test
    void shouldLookupProcessedEventByKafkaPosition() {

        UUID eventId = UUID.randomUUID();

        ProcessedEvent processed =
                createProcessedEvent(
                        eventId,
                        CONSUMER,
                        2,
                        500L
                );

        reloadEntities();

        ProcessedEvent saved = processedRepository
                .findByConsumerNameAndTopicAndKafkaPartitionAndKafkaOffset(
                        CONSUMER,
                        TOPIC,
                        2,
                        500L
                )
                .orElseThrow();

        assertEquals(processed.getId(), saved.getId());

        assertTrue(
                saved.matchesKafkaPosition(
                        CONSUMER,
                        TOPIC,
                        2,
                        500L
                )
        );

        assertFalse(
                saved.matchesKafkaPosition(
                        CONSUMER,
                        TOPIC,
                        2,
                        501L
                )
        );

        assertFalse(
                processedRepository
                        .existsByConsumerNameAndTopicAndKafkaPartitionAndKafkaOffset(
                                CONSUMER,
                                TOPIC,
                                2,
                                501L
                        )
        );
    }

    @Test
    void shouldRejectDuplicateEventForSameConsumer() {

        UUID eventId = UUID.randomUUID();

        ProcessedEvent original =
                createProcessedEvent(
                        eventId,
                        CONSUMER,
                        0,
                        100L
                );

        DataIntegrityViolationException exception =
                assertThrows(
                        DataIntegrityViolationException.class,
                        () -> jdbcTemplate.update(
                                """
                                INSERT INTO processed_events (
                                    event_id,
                                    consumer_name,
                                    event_type,
                                    event_version,
                                    topic,
                                    kafka_partition,
                                    kafka_offset
                                )
                                SELECT
                                    event_id,
                                    consumer_name,
                                    event_type,
                                    event_version,
                                    topic,
                                    kafka_partition,
                                    kafka_offset + 1
                                FROM processed_events
                                WHERE id = ?
                                """,
                                original.getId()
                        )
                );

        SQLException cause = assertInstanceOf(
                SQLException.class,
                exception.getMostSpecificCause()
        );

        assertEquals(
                "23505",
                cause.getSQLState()
        );
    }

    @Test
    void shouldIgnoreOrmUpdatesToProcessedEvent() {

        ProcessedEvent processed =
                createProcessedEvent(
                        UUID.randomUUID(),
                        CONSUMER,
                        0,
                        100L
                );

        reloadEntities();

        ProcessedEvent saved = processedRepository
                .findById(processed.getId())
                .orElseThrow();

        saved.setConsumerName("modified-consumer");
        saved.setKafkaOffset(999L);

        reloadEntities();

        ProcessedEvent unchanged = processedRepository
                .findById(processed.getId())
                .orElseThrow();

        assertEquals(
                CONSUMER,
                unchanged.getConsumerName()
        );

        assertEquals(
                100L,
                unchanged.getKafkaOffset()
        );
    }
}
