package com.taskmesh.backend.event;

import com.taskmesh.backend.entity.OutboxEvent;
import com.taskmesh.backend.repository.OutboxEventRepository;

import com.taskmesh.common.domain.*;
import com.taskmesh.common.event.EventJsonCodec;
import com.taskmesh.common.event.LifecycleEventPayloads.JobLifecycle;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.errors.SerializationException;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.mockito.ArgumentCaptor;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static com.taskmesh.backend.event.OutboxClaimService.ClaimedEvent;
import static com.taskmesh.backend.event.OutboxKafkaPublisher.Result;
import static com.taskmesh.backend.event.OutboxPublicationStateService.FailureCode;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.mockito.ArgumentMatchers.*;

class OutboxKafkaPublisherTest {

    private static final String TOPIC = "taskmesh.jobs.v1";

    private static final Instant NOW =
            Instant.parse("2030-01-01T10:00:00Z");

    private OutboxEventRepository repository;

    private OutboxPublicationStateService publicationState;

    private KafkaTemplate<String, String> kafkaTemplate;

    private OutboxKafkaPublisher publisher;

    private OutboxEvent stored;

    private ClaimedEvent claim;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void initialize() {

        repository = mock(OutboxEventRepository.class);

        publicationState = mock(
                OutboxPublicationStateService.class
        );

        kafkaTemplate = mock(KafkaTemplate.class);

        publisher = new OutboxKafkaPublisher(
                repository,
                publicationState,
                kafkaTemplate
        );

        stored = new OutboxEvent();

        stored.setAggregateType(AggregateType.JOB);
        stored.setAggregateId("42");

        stored.setEventType(EventType.JOB_CREATED);
        stored.setEventVersion(1);

        stored.setTopic(TOPIC);
        stored.setPartitionKey("42");

        stored.setPayload(
                new JobLifecycle(
                        42L,
                        JobType.SIMULATION,
                        JobStatus.DRAFT,
                        JobPriority.NORMAL,
                        0L
                ).toPayload()
        );

        stored.setHeaders(
                Map.of(
                        "producer",
                        "taskmesh-backend"
                )
        );

        stored.setCorrelationId(stored.getEventId());
        stored.setOccurredAt(NOW);

        stored.setStatus(OutboxStatus.PROCESSING);

        stored.setClaimToken(UUID.randomUUID());
        stored.setClaimedBy("publisher-a");

        stored.setClaimedAt(NOW);
        stored.setClaimExpiresAt(NOW.plusSeconds(180));

        stored.setPublishAttempts(1);
        stored.setMaxPublishAttempts(10);

        claim = new ClaimedEvent(
                1L,
                stored.getEventId(),
                stored.getClaimToken(),
                stored.getClaimedBy(),
                NOW,
                NOW.plusSeconds(180),
                1,
                10
        );

        when(repository.findByEventId(claim.eventId()))
                .thenReturn(Optional.of(stored));

        when(publicationState.hasSendBudget(
                claim,
                OutboxKafkaPublisher.MIN_SEND_BUDGET_SECONDS
        )).thenReturn(true);

        when(publicationState.acknowledge(
                eq(claim),
                anyInt(),
                anyLong()
        )).thenReturn(true);

        when(publicationState.fail(
                eq(claim),
                any(FailureCode.class),
                anyBoolean(),
                anyInt()
        )).thenReturn(true);
    }

    private void successfulSend(
            String topic,
            int partition,
            long offset
    ) {

        RecordMetadata metadata =
                mock(RecordMetadata.class);

        when(metadata.topic()).thenReturn(topic);
        when(metadata.partition()).thenReturn(partition);
        when(metadata.offset()).thenReturn(offset);

        var record = new ProducerRecord<>(
                TOPIC,
                "42",
                "test"
        );

        var result = new SendResult<>(
                record,
                metadata
        );

        when(kafkaTemplate.send(
                anyString(),
                anyString(),
                anyString()
        )).thenReturn(
                CompletableFuture.completedFuture(result)
        );
    }

    private void failedSend(Throwable failure) {

        when(kafkaTemplate.send(
                anyString(),
                anyString(),
                anyString()
        )).thenReturn(
                CompletableFuture.failedFuture(failure)
        );
    }

    @Test
    void shouldPublishCanonicalEnvelopeAndPersistAcknowledgment() {

        successfulSend(TOPIC, 2, 125L);

        assertEquals(
                Result.PUBLISHED,
                publisher.publish(claim)
        );

        ArgumentCaptor<String> json =
                ArgumentCaptor.forClass(String.class);

        verify(kafkaTemplate).send(
                eq(TOPIC),
                eq("42"),
                json.capture()
        );

        var event = new EventJsonCodec().decode(
                TOPIC,
                "42",
                json.getValue()
        );

        assertEquals(
                claim.eventId(),
                event.eventId()
        );

        assertEquals(
                EventType.JOB_CREATED,
                event.eventType()
        );

        assertEquals(
                NOW,
                event.occurredAt()
        );

        verify(publicationState).acknowledge(
                claim,
                2,
                125L
        );

        verify(publicationState, never()).fail(
                any(),
                any(),
                anyBoolean(),
                anyInt()
        );
    }

    @Test
    void shouldRejectMissingOrStaleClaims() {

        when(repository.findByEventId(claim.eventId()))
                .thenReturn(Optional.empty());

        assertEquals(
                Result.STALE_OR_MISSING,
                publisher.publish(claim)
        );

        when(repository.findByEventId(claim.eventId()))
                .thenReturn(Optional.of(stored));

        stored.setClaimToken(UUID.randomUUID());

        assertEquals(
                Result.STALE_OR_MISSING,
                publisher.publish(claim)
        );

        verifyNoInteractions(kafkaTemplate);
        verifyNoInteractions(publicationState);
    }

    @Test
    void shouldRejectInvalidStoredEnvelopeWithoutSending() {

        stored.setPartitionKey("999");

        assertEquals(
                Result.FAILURE_RECORDED,
                publisher.publish(claim)
        );

        verify(publicationState).fail(
                claim,
                FailureCode.INVALID_EVENT,
                false,
                0
        );

        verifyNoInteractions(kafkaTemplate);
    }

    @Test
    void shouldNotSendWhenClaimLifetimeIsInsufficient() {

        when(publicationState.hasSendBudget(
                claim,
                OutboxKafkaPublisher.MIN_SEND_BUDGET_SECONDS
        )).thenReturn(false);

        assertEquals(
                Result.INSUFFICIENT_CLAIM_TIME,
                publisher.publish(claim)
        );

        verifyNoInteractions(kafkaTemplate);

        verify(publicationState, never()).acknowledge(
                any(),
                anyInt(),
                anyLong()
        );
    }

    @Test
    void shouldScheduleRetryAfterKafkaTimeout() {

        failedSend(
                new org.apache.kafka.common.errors
                        .TimeoutException(
                                "Controlled timeout"
                        )
        );

        assertEquals(
                Result.FAILURE_RECORDED,
                publisher.publish(claim)
        );

        verify(publicationState).fail(
                claim,
                FailureCode.KAFKA_TIMEOUT,
                true,
                2
        );
    }

    @Test
    void shouldTreatSerializationFailureAsNonRetryable() {

        failedSend(
                new SerializationException(
                        "Controlled serialization failure"
                )
        );

        assertEquals(
                Result.FAILURE_RECORDED,
                publisher.publish(claim)
        );

        verify(publicationState).fail(
                claim,
                FailureCode.SERIALIZATION_FAILED,
                false,
                0
        );
    }

    @Test
    void shouldHandleSynchronousProducerFailure() {

        when(kafkaTemplate.send(
                anyString(),
                anyString(),
                anyString()
        )).thenThrow(
                new IllegalStateException(
                        "Controlled producer failure"
                )
        );

        assertEquals(
                Result.FAILURE_RECORDED,
                publisher.publish(claim)
        );

        verify(publicationState).fail(
                claim,
                FailureCode.KAFKA_SEND_FAILED,
                true,
                2
        );
    }

    @Test
    void shouldRejectIncorrectAcknowledgmentMetadata() {

        successfulSend(
                "taskmesh.executions.v1",
                0,
                10L
        );

        assertEquals(
                Result.FAILURE_RECORDED,
                publisher.publish(claim)
        );

        verify(publicationState).fail(
                claim,
                FailureCode.INVALID_ACKNOWLEDGMENT,
                false,
                0
        );

        verify(publicationState, never()).acknowledge(
                any(),
                anyInt(),
                anyLong()
        );
    }

    @Test
    void shouldRejectAcknowledgmentWhenClaimOwnershipWasLost() {

        successfulSend(TOPIC, 1, 20L);

        when(publicationState.acknowledge(
                claim,
                1,
                20L
        )).thenReturn(false);

        assertEquals(
                Result.STALE_OR_MISSING,
                publisher.publish(claim)
        );

        verify(publicationState, never()).fail(
                any(),
                any(),
                anyBoolean(),
                anyInt()
        );
    }

    @Test
    void shouldNotTreatDatabaseAcknowledgmentFailureAsKafkaFailure() {

        successfulSend(TOPIC, 1, 30L);

        when(publicationState.acknowledge(
                claim,
                1,
                30L
        )).thenThrow(
                new IllegalStateException(
                        "Controlled database failure"
                )
        );

        assertThrows(
                IllegalStateException.class,
                () -> publisher.publish(claim)
        );

        verify(publicationState, never()).fail(
                any(),
                any(),
                anyBoolean(),
                anyInt()
        );
    }

    @Test
    void shouldPreserveInterruptAndLeaveClaimForRecovery() {

        when(kafkaTemplate.send(
                anyString(),
                anyString(),
                anyString()
        )).thenAnswer(invocation -> {

            Thread.currentThread().interrupt();

            return new CompletableFuture<
                    SendResult<String, String>>();
        });

        try {

            assertEquals(
                    Result.INTERRUPTED,
                    publisher.publish(claim)
            );

            assertTrue(
                    Thread.currentThread().isInterrupted()
            );

        } finally {

            Thread.interrupted();
        }

        verify(publicationState, never()).fail(
                any(),
                any(),
                anyBoolean(),
                anyInt()
        );

        verify(publicationState, never()).acknowledge(
                any(),
                anyInt(),
                anyLong()
        );
    }

    @Test
    void shouldRejectPublicationInsideDatabaseTransaction() {

        TransactionSynchronizationManager
                .setActualTransactionActive(true);

        try {

            assertThrows(
                    IllegalStateException.class,
                    () -> publisher.publish(claim)
            );

        } finally {

            TransactionSynchronizationManager
                    .setActualTransactionActive(false);
        }

        verifyNoInteractions(repository);
        verifyNoInteractions(kafkaTemplate);
        verifyNoInteractions(publicationState);
    }
}
