package com.taskmesh.backend.integration;

import com.taskmesh.backend.event.LifecycleKafkaListener;

import com.taskmesh.common.domain.*;
import com.taskmesh.common.event.EventEnvelope;
import com.taskmesh.common.event.EventJsonCodec;
import com.taskmesh.common.event.LifecycleEventPayloads.JobLifecycle;

import org.apache.kafka.clients.consumer.ConsumerRecord;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

@SpringBootTest
@ActiveProfiles("test")
class LifecycleKafkaListenerIntegrationTest {

    private static final String TOPIC =
            "taskmesh.jobs.v1";

    private static final String CONSUMER =
            LifecycleKafkaListener.CONSUMER_NAME;

    @Autowired
    private LifecycleKafkaListener listener;

    @Autowired
    private KafkaListenerEndpointRegistry registry;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    private final EventJsonCodec codec =
            new EventJsonCodec();

    private final UUID eventId = UUID.randomUUID();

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
    }

    @AfterEach
    void cleanup() {

        assertTestDatabase();

        jdbcTemplate.update(
                """
                DELETE FROM processed_events
                WHERE consumer_name = ?
                  AND event_id = ?
                """,
                CONSUMER,
                eventId
        );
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

    private ConsumerRecord<String, String> record(
            long offset
    ) {

        var payload = new JobLifecycle(
                42L,
                JobType.SIMULATION,
                JobStatus.DRAFT,
                JobPriority.NORMAL,
                0L
        );

        var envelope = new EventEnvelope(
                eventId,
                EventType.JOB_CREATED,
                EventEnvelope.CURRENT_VERSION,
                AggregateType.JOB,
                "42",
                eventId,
                null,
                Instant.now(),
                "taskmesh-backend",
                payload.toPayload()
        );

        return new ConsumerRecord<>(
                TOPIC,
                1,
                offset,
                "42",
                codec.encode(envelope)
        );
    }

    private long processedCount() {

        return jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*)
                FROM processed_events
                WHERE consumer_name = ?
                  AND event_id = ?
                """,
                Long.class,
                CONSUMER,
                eventId
        );
    }

    private Map<String, Object> processingMetadata() {

        return jdbcTemplate.queryForMap(
                """
                SELECT kafka_partition,
                       kafka_offset,
                       processing_duration_ms,
                       processed_at
                FROM processed_events
                WHERE consumer_name = ?
                  AND event_id = ?
                """,
                CONSUMER,
                eventId
        );
    }

    @Test
    void shouldKeepKafkaListenerDisabledInTestProfile() {

        var container = registry.getListenerContainer(
                LifecycleKafkaListener.LISTENER_ID
        );

        assertNotNull(container);
        assertFalse(container.isRunning());

        assertEquals(
                CONSUMER,
                container.getContainerProperties()
                        .getGroupId()
        );

        assertEquals(
                ContainerProperties.AckMode.MANUAL_IMMEDIATE,
                container.getContainerProperties()
                        .getAckMode()
        );

        assertTrue(
                container.getContainerProperties()
                        .isSyncCommits()
        );
    }

    @Test
    void shouldCommitDatabaseTransactionBeforeAcknowledgment() {

        var acknowledgment = mock(
                Acknowledgment.class
        );

        doAnswer(invocation -> {

            assertFalse(
                    TransactionSynchronizationManager
                            .isActualTransactionActive()
            );

            assertEquals(
                    1L,
                    processedCount()
            );

            var metadata = processingMetadata();

            assertNotNull(
                    metadata.get("processing_duration_ms")
            );

            assertTrue(
                    ((Number) metadata.get(
                            "processing_duration_ms"
                    )).longValue() >= 0
            );

            assertNotNull(
                    metadata.get("processed_at")
            );

            return null;

        }).when(acknowledgment).acknowledge();

        listener.receive(
                record(30L),
                acknowledgment
        );

        verify(acknowledgment).acknowledge();

        assertEquals(1L, processedCount());

        assertEquals(
                30L,
                processingMetadata().get("kafka_offset")
        );
    }

    @Test
    void shouldDeduplicateRedeliveryAfterAcknowledgmentFailure() {

        var record = record(40L);

        var failedAck = mock(
                Acknowledgment.class
        );

        doThrow(
                new IllegalStateException(
                        "Controlled offset commit failure"
                )
        ).when(failedAck).acknowledge();

        assertThrows(
                IllegalStateException.class,
                () -> listener.receive(
                        record,
                        failedAck
                )
        );

        // Database processing remains committed.
        assertEquals(1L, processedCount());

        var originalMetadata = processingMetadata();

        var successfulAck = mock(
                Acknowledgment.class
        );

        listener.receive(
                record,
                successfulAck
        );

        verify(successfulAck).acknowledge();

        assertEquals(1L, processedCount());

        assertEquals(
                originalMetadata,
                processingMetadata(),
                "Duplicate processing must preserve original metadata"
        );
    }
}
