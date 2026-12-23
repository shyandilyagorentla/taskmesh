package com.taskmesh.backend.integration;

import com.taskmesh.backend.event.IdempotentEventConsumer;
import com.taskmesh.backend.event.OutboxEventWriter;
import com.taskmesh.backend.repository.OutboxEventRepository;

import com.taskmesh.common.domain.*;
import com.taskmesh.common.event.EventEnvelope;
import com.taskmesh.common.event.EventJsonCodec;
import com.taskmesh.common.event.LifecycleEventPayloads.JobLifecycle;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import java.util.function.Consumer;

import static com.taskmesh.backend.event.IdempotentEventConsumer.Result;
import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
class IdempotentEventConsumerIntegrationTest {

    private static final String TOPIC =
            "taskmesh.jobs.v1";

    @Autowired
    private IdempotentEventConsumer consumer;

    @Autowired
    private OutboxEventWriter writer;

    @Autowired
    private OutboxEventRepository outboxRepository;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    private final EventJsonCodec codec =
            new EventJsonCodec();

    private final String consumerName =
            "inbox-test-" + UUID.randomUUID();

    private final List<UUID> createdOutboxEvents =
            new ArrayList<>();

    @BeforeEach
    void initialize() {

        assertTestDatabase();

        assertEquals(
                0L,
                jdbcTemplate.queryForObject(
                        "SELECT COUNT(*) FROM processed_events",
                        Long.class
                )
        );

        assertEquals(
                0L,
                outboxRepository.count()
        );
    }

    @AfterEach
    void cleanup() {

        assertTestDatabase();

        jdbcTemplate.update(
                """
                DELETE FROM processed_events
                WHERE consumer_name IN (?, ?)
                """,
                consumerName,
                consumerName + "-other"
        );

        for (UUID eventId : createdOutboxEvents) {

            jdbcTemplate.update(
                    """
                    DELETE FROM outbox_events
                    WHERE event_id = ?
                    """,
                    eventId
            );
        }
    }

    private void assertTestDatabase() {

        assertEquals(
                "taskmesh_test",
                jdbcTemplate.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );
    }

    private JobLifecycle payload(
            long jobId,
            long version
    ) {

        return new JobLifecycle(
                jobId,
                JobType.SIMULATION,
                JobStatus.DRAFT,
                JobPriority.NORMAL,
                version
        );
    }

    private EventEnvelope createEvent() {

        long jobId = ThreadLocalRandom.current()
                .nextLong(1, Long.MAX_VALUE);

        UUID eventId = UUID.randomUUID();

        return new EventEnvelope(
                eventId,
                EventType.JOB_CREATED,
                EventEnvelope.CURRENT_VERSION,
                AggregateType.JOB,
                Long.toString(jobId),
                eventId,
                null,
                Instant.now(),
                "taskmesh-backend",
                payload(jobId, 0L).toPayload()
        );
    }

    private Result process(
            EventEnvelope event,
            long offset,
            Consumer<EventEnvelope> handler
    ) {

        return consumer.process(
                consumerName,
                TOPIC,
                event.aggregateId(),
                0,
                offset,
                codec.encode(event),
                handler
        );
    }

    private long processedCount() {

        return jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)
                FROM processed_events
                WHERE consumer_name = ?
                """,
                Long.class,
                consumerName
        );
    }

    private EventEnvelope writeSideEffect(
            EventEnvelope parent
    ) {

        long jobId = Long.parseLong(
                parent.aggregateId()
        );

        var event = writer.appendCausedBy(
                parent,
                EventType.JOB_UPDATED,
                payload(jobId, 1L),
                Instant.now()
        );

        createdOutboxEvents.add(event.eventId());

        return event;
    }

    @Test
    void shouldProcessNewEventAndCommitBusinessEffects() {

        var event = createEvent();

        AtomicInteger calls = new AtomicInteger();

        assertEquals(
                Result.PROCESSED,
                process(event, 10L, received -> {

                    assertTrue(
                            TransactionSynchronizationManager
                                    .isActualTransactionActive()
                    );

                    assertEquals(
                            event.eventId(),
                            received.eventId()
                    );

                    assertEquals(1L, processedCount());

                    calls.incrementAndGet();

                    writeSideEffect(received);
                })
        );

        assertEquals(1, calls.get());
        assertEquals(1L, processedCount());

        var stored = jdbcTemplate.queryForMap(
                """
                SELECT *
                FROM processed_events
                WHERE consumer_name = ?
                  AND event_id = ?
                """,
                consumerName,
                event.eventId()
        );

        assertEquals(
                "JOB_CREATED",
                stored.get("event_type")
        );

        assertEquals(TOPIC, stored.get("topic"));
        assertEquals(0, stored.get("kafka_partition"));
        assertEquals(10L, stored.get("kafka_offset"));

        assertEquals(
                event.correlationId(),
                stored.get("correlation_id")
        );

        assertEquals(
                event.aggregateId(),
                stored.get("aggregate_id")
        );

        assertNotNull(stored.get("processed_at"));

        assertEquals(
                1,
                createdOutboxEvents.size()
        );

        var effect = outboxRepository
                .findByEventId(
                        createdOutboxEvents.getFirst()
                )
                .orElseThrow();

        assertEquals(
                event.eventId(),
                effect.getCausationId()
        );

        assertEquals(
                event.correlationId(),
                effect.getCorrelationId()
        );
    }

    @Test
    void shouldSkipRedeliveryAtSameOffset() {

        var event = createEvent();

        AtomicInteger calls = new AtomicInteger();

        Consumer<EventEnvelope> handler =
                ignored -> calls.incrementAndGet();

        assertEquals(
                Result.PROCESSED,
                process(event, 10L, handler)
        );

        assertEquals(
                Result.DUPLICATE,
                process(event, 10L, handler)
        );

        assertEquals(1, calls.get());
        assertEquals(1L, processedCount());
    }

    @Test
    void shouldSkipDuplicateEventAtDifferentOffset() {

        var event = createEvent();

        assertEquals(
                Result.PROCESSED,
                process(event, 10L, ignored -> {})
        );

        assertEquals(
                Result.DUPLICATE,
                process(event, 11L, ignored ->
                        fail("Duplicate handler must not run")
                )
        );

        assertEquals(1L, processedCount());

        assertEquals(
                10L,
                jdbcTemplate.queryForObject(
                        """
                        SELECT kafka_offset
                        FROM processed_events
                        WHERE consumer_name = ?
                          AND event_id = ?
                        """,
                        Long.class,
                        consumerName,
                        event.eventId()
                )
        );
    }

    @Test
    void shouldAllowIndependentConsumersToProcessSameEvent() {

        var event = createEvent();

        AtomicInteger calls = new AtomicInteger();

        assertEquals(
                Result.PROCESSED,
                process(event, 10L, ignored ->
                        calls.incrementAndGet()
                )
        );

        assertEquals(
                Result.PROCESSED,
                consumer.process(
                        consumerName + "-other",
                        TOPIC,
                        event.aggregateId(),
                        0,
                        10L,
                        codec.encode(event),
                        ignored -> calls.incrementAndGet()
                )
        );

        assertEquals(2, calls.get());

        assertEquals(
                2L,
                jdbcTemplate.queryForObject(
                        """
                        SELECT COUNT(*)
                        FROM processed_events
                        WHERE event_id = ?
                        """,
                        Long.class,
                        event.eventId()
                )
        );
    }

    @Test
    void shouldRejectDifferentEventAtPreviouslyRecordedOffset() {

        var first = createEvent();
        var second = createEvent();

        assertEquals(
                Result.PROCESSED,
                process(first, 10L, ignored -> {})
        );

        var error = assertThrows(
                IllegalStateException.class,
                () -> process(
                        second,
                        10L,
                        ignored ->
                                fail("Conflicting handler ran")
                )
        );

        assertEquals(
                "Kafka offset belongs to a different event",
                error.getMessage()
        );

        assertEquals(1L, processedCount());
    }

    @Test
    void shouldRejectConflictingMetadataForSameEventUuid() {

        var original = createEvent();

        long jobId = Long.parseLong(
                original.aggregateId()
        );

        var conflicting = new EventEnvelope(
                original.eventId(),
                EventType.JOB_UPDATED,
                original.eventVersion(),
                original.aggregateType(),
                original.aggregateId(),
                original.correlationId(),
                original.causationId(),
                original.occurredAt(),
                original.producer(),
                payload(jobId, 1L).toPayload()
        );

        assertEquals(
                Result.PROCESSED,
                process(original, 10L, ignored -> {})
        );

        var error = assertThrows(
                IllegalStateException.class,
                () -> process(
                        conflicting,
                        11L,
                        ignored ->
                                fail("Conflicting handler ran")
                )
        );

        assertEquals(
                "Conflicting metadata for existing event UUID",
                error.getMessage()
        );

        assertEquals(1L, processedCount());
    }

    @Test
    void shouldRollbackInboxAndOutboxWhenHandlerFails() {

        var event = createEvent();

        var error = assertThrows(
                IllegalStateException.class,
                () -> process(event, 10L, received -> {

                    writeSideEffect(received);

                    assertEquals(1L, processedCount());

                    throw new IllegalStateException(
                            "Controlled consumer failure"
                    );
                })
        );

        assertEquals(
                "Controlled consumer failure",
                error.getMessage()
        );

        assertEquals(0L, processedCount());

        assertEquals(
                1,
                createdOutboxEvents.size()
        );

        assertTrue(
                outboxRepository.findByEventId(
                        createdOutboxEvents.getFirst()
                ).isEmpty()
        );

        // The same event must be processable after rollback.
        assertEquals(
                Result.PROCESSED,
                process(event, 10L, this::writeSideEffect)
        );

        assertEquals(1L, processedCount());

        assertEquals(
                1L,
                outboxRepository.count()
        );

        assertTrue(
                outboxRepository.findByEventId(
                        createdOutboxEvents.getLast()
                ).isPresent()
        );
    }

    @Test
    void shouldProcessConcurrentDuplicatesOnlyOnce()
            throws Exception {

        var event = createEvent();

        AtomicInteger calls = new AtomicInteger();

        CountDownLatch ready =
                new CountDownLatch(2);

        CountDownLatch start =
                new CountDownLatch(1);

        Consumer<EventEnvelope> handler =
                ignored -> calls.incrementAndGet();

        try (var executor =
                     Executors.newFixedThreadPool(2)) {

            var first = executor.submit(() -> {

                ready.countDown();

                assertTrue(
                        start.await(5, TimeUnit.SECONDS)
                );

                return process(
                        event,
                        20L,
                        handler
                );
            });

            var second = executor.submit(() -> {

                ready.countDown();

                assertTrue(
                        start.await(5, TimeUnit.SECONDS)
                );

                return process(
                        event,
                        21L,
                        handler
                );
            });

            try {

                assertTrue(
                        ready.await(
                                5,
                                TimeUnit.SECONDS
                        )
                );

                start.countDown();

                var results = List.of(
                        first.get(10, TimeUnit.SECONDS),
                        second.get(10, TimeUnit.SECONDS)
                );

                assertEquals(
                        1L,
                        results.stream()
                                .filter(r -> r == Result.PROCESSED)
                                .count()
                );

                assertEquals(
                        1L,
                        results.stream()
                                .filter(r -> r == Result.DUPLICATE)
                                .count()
                );

            } finally {

                start.countDown();
            }
        }

        assertEquals(1, calls.get());
        assertEquals(1L, processedCount());
    }

    @Test
    void shouldRejectInvalidRoutingAndConsumerMetadata() {

        var event = createEvent();

        String json = codec.encode(event);

        AtomicInteger calls = new AtomicInteger();

        Consumer<EventEnvelope> handler =
                ignored -> calls.incrementAndGet();

        assertThrows(
                IllegalArgumentException.class,
                () -> consumer.process(
                        "invalid consumer",
                        TOPIC,
                        event.aggregateId(),
                        0,
                        10L,
                        json,
                        handler
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> consumer.process(
                        consumerName,
                        TOPIC,
                        event.aggregateId(),
                        -1,
                        10L,
                        json,
                        handler
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> process(event, -1L, handler)
        );

        assertThrows(
                RuntimeException.class,
                () -> consumer.process(
                        consumerName,
                        "taskmesh.executions.v1",
                        event.aggregateId(),
                        0,
                        10L,
                        json,
                        handler
                )
        );

        assertThrows(
                RuntimeException.class,
                () -> consumer.process(
                        consumerName,
                        TOPIC,
                        event.aggregateId(),
                        0,
                        10L,
                        "invalid-json",
                        handler
                )
        );

        assertEquals(0, calls.get());
        assertEquals(0L, processedCount());
    }

    @Test
    void shouldRetryInFreshTransactionAfterTransientFailure() {

        var event = createEvent();

        AtomicInteger attempts = new AtomicInteger();

        var policy =
                new com.taskmesh.backend.event
                        .LifecycleConsumerRetryPolicy();

        var result = policy.execute(
                () -> process(
                        event,
                        50L,
                        received -> {

                            int attempt =
                                    attempts.incrementAndGet();

                            if (attempt == 2) {

                                assertEquals(
                                        1,
                                        createdOutboxEvents.size()
                                );

                                assertTrue(
                                        outboxRepository
                                                .findByEventId(
                                                        createdOutboxEvents
                                                                .getFirst()
                                                )
                                                .isEmpty(),
                                        "Previous side effect must be rolled back"
                                );
                            }

                            writeSideEffect(received);

                            assertEquals(
                                    1L,
                                    processedCount()
                            );

                            if (attempt == 1) {

                                throw new org.springframework.dao
                                        .TransientDataAccessResourceException(
                                                "Controlled transient database failure"
                                        );
                            }
                        }
                )
        );

        assertEquals(Result.PROCESSED, result);
        assertEquals(2, attempts.get());
        assertEquals(1L, processedCount());

        assertEquals(
                2,
                createdOutboxEvents.size()
        );

        assertTrue(
                outboxRepository.findByEventId(
                        createdOutboxEvents.getFirst()
                ).isEmpty()
        );

        assertTrue(
                outboxRepository.findByEventId(
                        createdOutboxEvents.getLast()
                ).isPresent()
        );

        assertEquals(
                1L,
                outboxRepository.count()
        );

        assertEquals(
                Result.DUPLICATE,
                process(
                        event,
                        50L,
                        ignored -> fail(
                                "Committed event must not execute again"
                        )
                )
        );
    }
}
