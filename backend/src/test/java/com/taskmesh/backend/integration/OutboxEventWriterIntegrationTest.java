package com.taskmesh.backend.integration;

import com.taskmesh.backend.entity.OutboxEvent;
import com.taskmesh.backend.event.OutboxEventEnvelopeMapper;
import com.taskmesh.backend.event.OutboxEventWriter;
import com.taskmesh.backend.repository.OutboxEventRepository;

import com.taskmesh.common.domain.*;
import com.taskmesh.common.event.EventEnvelope;
import com.taskmesh.common.event.EventJsonCodec;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;

import org.springframework.transaction.IllegalTransactionStateException;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static com.taskmesh.common.event.LifecycleEventPayloads.*;
import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
class OutboxEventWriterIntegrationTest {

    private static final Instant NOW =
            Instant.parse("2030-01-01T10:00:00Z");

    @Autowired
    private OutboxEventWriter writer;

    @Autowired
    private OutboxEventRepository repository;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private PlatformTransactionManager transactionManager;

    private TransactionTemplate transactions;

    private final List<UUID> createdEvents =
            new ArrayList<>();

    @BeforeEach
    void initialize() {

        assertEquals(
                "taskmesh_test",
                jdbcTemplate.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );

        transactions = new TransactionTemplate(
                transactionManager
        );
    }

    @AfterEach
    void cleanup() {

        assertEquals(
                "taskmesh_test",
                jdbcTemplate.queryForObject(
                        "SELECT current_database()",
                        String.class
                )
        );

        for (UUID eventId : createdEvents) {

            jdbcTemplate.update(
                    """
                    DELETE FROM outbox_events
                    WHERE event_id = ?
                    """,
                    eventId
            );
        }
    }

    private JobLifecycle jobPayload() {

        return new JobLifecycle(
                42L,
                JobType.SIMULATION,
                JobStatus.DRAFT,
                JobPriority.NORMAL,
                0L
        );
    }

    private ScheduleLifecycle schedulePayload() {

        return new ScheduleLifecycle(
                15L,
                42L,
                ScheduleType.FIXED_DELAY,
                ScheduleStatus.PAUSED,
                0L,
                null,
                null,
                0L
        );
    }

    private EventEnvelope remember(
            EventEnvelope envelope
    ) {

        createdEvents.add(envelope.eventId());

        return envelope;
    }

    private EventEnvelope appendJob() {

        return transactions.execute(status ->
                remember(
                        writer.append(
                                EventType.JOB_CREATED,
                                jobPayload(),
                                NOW
                        )
                )
        );
    }

    private OutboxEvent reload(
            EventEnvelope event
    ) {

        return repository
                .findByEventId(event.eventId())
                .orElseThrow();
    }

    @Test
    void shouldRequireExistingDatabaseTransaction() {

        assertThrows(
                IllegalTransactionStateException.class,
                () -> writer.append(
                        EventType.JOB_CREATED,
                        jobPayload(),
                        NOW
                )
        );
    }

    @Test
    void shouldPersistPendingJobLifecycleEvent() {

        EventEnvelope event = appendJob();

        assertNotNull(event);

        OutboxEvent stored = reload(event);

        assertEquals(
                event.eventId(),
                stored.getEventId()
        );

        assertEquals(
                OutboxStatus.PENDING,
                stored.getStatus()
        );

        assertEquals(
                AggregateType.JOB,
                stored.getAggregateType()
        );

        assertEquals(
                EventType.JOB_CREATED,
                stored.getEventType()
        );

        assertEquals(
                "42",
                stored.getAggregateId()
        );

        assertEquals(
                "taskmesh.jobs.v1",
                stored.getTopic()
        );

        assertEquals(
                "42",
                stored.getPartitionKey()
        );

        assertEquals(0, stored.getPublishAttempts());

        assertEquals(
                10,
                stored.getMaxPublishAttempts()
        );

        assertNotNull(stored.getNextAttemptAt());
        assertNull(stored.getPublishedAt());
        assertNull(stored.getClaimToken());

        assertEquals(
                NOW,
                stored.getOccurredAt()
        );

        assertEquals(
                event,
                OutboxEventEnvelopeMapper.toEnvelope(
                        stored
                )
        );
    }

    @Test
    void shouldPreserveNullableSchedulePayloadFields() {

        EventEnvelope event = transactions.execute(
                status -> remember(
                        writer.append(
                                EventType.SCHEDULE_CREATED,
                                schedulePayload(),
                                NOW
                        )
                )
        );

        OutboxEvent stored = reload(event);

        assertEquals(
                "taskmesh.schedules.v1",
                stored.getTopic()
        );

        assertEquals(
                "15",
                stored.getPartitionKey()
        );

        assertTrue(
                stored.getPayload()
                        .containsKey("nextRunAt")
        );

        assertTrue(
                stored.getPayload()
                        .containsKey("maxRuns")
        );

        assertNull(
                stored.getPayload().get("nextRunAt")
        );

        assertNull(
                stored.getPayload().get("maxRuns")
        );

        assertEquals(
                event,
                OutboxEventEnvelopeMapper.toEnvelope(
                        stored
                )
        );
    }

    @Test
    void shouldPersistExecutionLifecycleEvent() {

        UUID executionId = UUID.randomUUID();

        var payload = new ExecutionLifecycle(
                executionId,
                42L,
                null,
                JobType.SIMULATION,
                JobPriority.NORMAL,
                TriggerType.MANUAL,
                ExecutionStatus.SUCCEEDED,
                1,
                NOW,
                NOW.plusSeconds(1),
                3L
        );

        EventEnvelope event = transactions.execute(
                status -> remember(
                        writer.append(
                                EventType.EXECUTION_SUCCEEDED,
                                payload,
                                NOW.plusSeconds(1)
                        )
                )
        );

        OutboxEvent stored = reload(event);

        assertEquals(
                "taskmesh.executions.v1",
                stored.getTopic()
        );

        assertEquals(
                executionId.toString(),
                stored.getAggregateId()
        );

        assertEquals(
                executionId.toString(),
                stored.getPartitionKey()
        );

        assertEquals(
                "SUCCEEDED",
                stored.getPayload().get("status")
        );

        assertEquals(
                event,
                OutboxEventEnvelopeMapper.toEnvelope(
                        stored
                )
        );

        assertFalse(
                stored.getPayload()
                        .containsKey("resultPayload")
        );

        assertFalse(
                stored.getPayload()
                        .containsKey("errorMessage")
        );
    }

    @Test
    void shouldPreserveCorrelationAndCausation() {

        EventEnvelope parent = appendJob();

        EventEnvelope child = transactions.execute(
                status -> remember(
                        writer.appendCausedBy(
                                parent,
                                EventType.SCHEDULE_CREATED,
                                schedulePayload(),
                                NOW.plusSeconds(1)
                        )
                )
        );

        OutboxEvent stored = reload(child);

        assertNotEquals(
                parent.eventId(),
                child.eventId()
        );

        assertEquals(
                parent.correlationId(),
                stored.getCorrelationId()
        );

        assertEquals(
                parent.eventId(),
                stored.getCausationId()
        );

        var codec = new EventJsonCodec();

        assertEquals(
                codec.encode(child),
                codec.encode(
                        OutboxEventEnvelopeMapper
                                .toEnvelope(stored)
                )
        );
    }

    @Test
    void shouldRejectInvalidLifecycleContracts() {

        long before = repository.count();

        assertThrows(
                IllegalArgumentException.class,
                () -> transactions.executeWithoutResult(
                        status -> writer.append(
                                EventType.JOB_ACTIVATED,
                                jobPayload(),
                                NOW
                        )
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> transactions.executeWithoutResult(
                        status -> writer.append(
                                EventType.EXECUTION_CREATED,
                                jobPayload(),
                                NOW
                        )
                )
        );

        assertEquals(
                before,
                repository.count()
        );
    }

    @Test
    void shouldRollbackOutboxEventWithEnclosingTransaction() {

        long before = repository.count();

        assertThrows(
                IllegalStateException.class,
                () -> transactions.executeWithoutResult(
                        status -> {

                            EventEnvelope event = remember(
                                    writer.append(
                                            EventType.JOB_CREATED,
                                            jobPayload(),
                                            NOW
                                    )
                            );

                            assertTrue(
                                    repository.findByEventId(
                                            event.eventId()
                                    ).isPresent()
                            );

                            throw new IllegalStateException(
                                    "Controlled business transaction failure"
                            );
                        }
                )
        );

        assertEquals(
                before,
                repository.count()
        );

        for (UUID eventId : createdEvents) {

            assertTrue(
                    repository.findByEventId(
                            eventId
                    ).isEmpty()
            );
        }
    }

    @Test
    void shouldRejectIncorrectStoredTopicAndPartitionKey() {

        EventEnvelope event = appendJob();

        OutboxEvent stored = reload(event);

        stored.setTopic(
                "taskmesh.executions.v1"
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> OutboxEventEnvelopeMapper
                        .toEnvelope(stored)
        );

        stored.setTopic(
                "taskmesh.jobs.v1"
        );

        stored.setPartitionKey("999");

        assertThrows(
                IllegalArgumentException.class,
                () -> OutboxEventEnvelopeMapper
                        .toEnvelope(stored)
        );
    }
}
