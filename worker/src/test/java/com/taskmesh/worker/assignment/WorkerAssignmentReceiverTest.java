package com.taskmesh.worker.assignment;

import com.taskmesh.common.domain.JobType;

import com.taskmesh.common.event.EventEnvelope;
import com.taskmesh.common.event.EventJsonCodec;
import com.taskmesh.common.event.ExecutionAssignmentEvent;
import com.taskmesh.common.event.ExecutionAssignmentPayload;
import com.taskmesh.common.event.KafkaTopic;

import com.taskmesh.worker.assignment
        .WorkerAssignmentReceiver.Decision;

import com.taskmesh.worker.assignment
        .WorkerAssignmentReceiver.Disposition;

import com.taskmesh.worker.assignment
        .WorkerAssignmentReceiver.Delivery;

import com.taskmesh.worker.assignment
        .WorkerAssignmentReceiver.DurableHandler;

import org.apache.kafka.clients.consumer.ConsumerRecord;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.mockito.ArgumentCaptor;

import org.springframework.kafka.support.Acknowledgment;

import java.time.Instant;
import java.util.UUID;

import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class WorkerAssignmentReceiverTest {

    private static final String TOPIC =
            KafkaTopic.ASSIGNMENTS.topicName();

    private static final String WORKER_ID =
            "worker-1";

    private final UUID instanceId =
            UUID.randomUUID();

    private final UUID executionId =
            UUID.randomUUID();

    private final AtomicBoolean ready =
            new AtomicBoolean(true);

    private final EventJsonCodec codec =
            new EventJsonCodec();

    private DurableHandler handler;

    private Acknowledgment acknowledgment;

    private WorkerAssignmentReceiver receiver;

    @BeforeEach
    void initialize() {

        handler = mock(DurableHandler.class);

        acknowledgment = mock(Acknowledgment.class);

        receiver = new WorkerAssignmentReceiver(
                WORKER_ID,
                instanceId,
                ready::get,
                handler
        );
    }

    private EventEnvelope event(
            String workerId,
            UUID targetInstance
    ) {

        var assignment =
                new ExecutionAssignmentPayload(
                        executionId,
                        15L,
                        workerId,
                        targetInstance,
                        JobType.SIMULATION,
                        3L
                );

        return ExecutionAssignmentEvent.create(
                assignment,
                Instant.parse(
                        "2026-12-23T00:00:00Z"
                )
        );
    }

    private ConsumerRecord<String, String> record(
            EventEnvelope event
    ) {

        return new ConsumerRecord<>(
                TOPIC,
                1,
                25L,
                event.aggregateId(),
                codec.encode(event)
        );
    }

    private ConsumerRecord<String, String> matchingRecord() {

        return record(
                event(WORKER_ID, instanceId)
        );
    }

    @Test
    void shouldAcknowledgeOnlyAfterDurableAcceptance() {

        var original = event(
                WORKER_ID,
                instanceId
        );

        when(handler.handle(any()))
                .thenReturn(
                        Disposition.DURABLY_QUEUED
                );

        Decision decision = receiver.receive(
                record(original),
                acknowledgment
        );

        assertEquals(Decision.ACCEPTED, decision);

        var captor = ArgumentCaptor.forClass(
                Delivery.class
        );

        var order = inOrder(
                handler,
                acknowledgment
        );

        order.verify(handler).handle(
                captor.capture()
        );

        order.verify(acknowledgment).acknowledge();

        order.verifyNoMoreInteractions();

        var delivery = captor.getValue();

        assertEquals(
                original.eventId(),
                delivery.event().eventId()
        );

        assertEquals(
                executionId,
                delivery.assignment().executionId()
        );

        assertEquals(
                instanceId,
                delivery.assignment().workerInstanceId()
        );

        assertEquals(TOPIC, delivery.topic());

        assertEquals(
                executionId.toString(),
                delivery.partitionKey()
        );

        assertEquals(1, delivery.partition());

        assertEquals(25L, delivery.offset());
    }

    @Test
    void shouldAcknowledgeBackendConfirmedDuplicate() {

        when(handler.handle(any()))
                .thenReturn(
                        Disposition.DURABLE_DUPLICATE
                );

        assertEquals(
                Decision.DUPLICATE,
                receiver.receive(
                        matchingRecord(),
                        acknowledgment
                )
        );

        verify(handler).handle(any());

        verify(acknowledgment).acknowledge();
    }

    @Test
    void shouldAcknowledgeAuthoritativelyObsoleteAssignment() {

        when(handler.handle(any()))
                .thenReturn(
                        Disposition.OBSOLETE_CONFIRMED
                );

        assertEquals(
                Decision.OBSOLETE,
                receiver.receive(
                        matchingRecord(),
                        acknowledgment
                )
        );

        verify(handler).handle(any());

        verify(acknowledgment).acknowledge();
    }

    @Test
    void shouldIgnoreAssignmentForAnotherWorker() {

        var foreign = event(
                "worker-2",
                UUID.randomUUID()
        );

        assertEquals(
                Decision.IGNORED_OTHER_WORKER,
                receiver.receive(
                        record(foreign),
                        acknowledgment
                )
        );

        verifyNoInteractions(handler);

        verify(acknowledgment).acknowledge();
    }

    @Test
    void shouldIgnoreAssignmentForPreviousInstance() {

        var stale = event(
                WORKER_ID,
                UUID.randomUUID()
        );

        assertEquals(
                Decision.IGNORED_STALE_INSTANCE,
                receiver.receive(
                        record(stale),
                        acknowledgment
                )
        );

        verifyNoInteractions(handler);

        verify(acknowledgment).acknowledge();
    }

    @Test
    void shouldRejectAssignmentsBeforeWorkerReadiness() {

        ready.set(false);

        assertThrows(
                IllegalStateException.class,
                () -> receiver.receive(
                        matchingRecord(),
                        acknowledgment
                )
        );

        verifyNoInteractions(
                handler,
                acknowledgment
        );
    }

    @Test
    void shouldNotAcknowledgeMalformedAssignment() {

        var malformed =
                new ConsumerRecord<String, String>(
                        TOPIC,
                        0,
                        1L,
                        executionId.toString(),
                        "invalid-json"
                );

        assertThrows(
                IllegalArgumentException.class,
                () -> receiver.receive(
                        malformed,
                        acknowledgment
                )
        );

        verifyNoInteractions(
                handler,
                acknowledgment
        );
    }

    @Test
    void shouldRejectIncorrectKafkaTopicAndKey() {

        String json = codec.encode(
                event(WORKER_ID, instanceId)
        );

        var wrongTopic =
                new ConsumerRecord<String, String>(
                        KafkaTopic.EXECUTIONS.topicName(),
                        0,
                        1L,
                        executionId.toString(),
                        json
                );

        var wrongKey =
                new ConsumerRecord<String, String>(
                        TOPIC,
                        0,
                        1L,
                        UUID.randomUUID().toString(),
                        json
                );

        assertThrows(
                IllegalArgumentException.class,
                () -> receiver.receive(
                        wrongTopic,
                        acknowledgment
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> receiver.receive(
                        wrongKey,
                        acknowledgment
                )
        );

        verifyNoInteractions(
                handler,
                acknowledgment
        );
    }

    @Test
    void shouldRejectInvalidDeliveryMetadata() {

        String json = codec.encode(
                event(WORKER_ID, instanceId)
        );

        var invalidOffset =
                new ConsumerRecord<String, String>(
                        TOPIC,
                        0,
                        -1L,
                        executionId.toString(),
                        json
                );

        assertThrows(
                IllegalArgumentException.class,
                () -> receiver.receive(
                        invalidOffset,
                        acknowledgment
                )
        );

        verifyNoInteractions(
                handler,
                acknowledgment
        );
    }

    @Test
    void shouldNotAcknowledgeWhenBackendHandlerFails() {

        var failure = new IllegalStateException(
                "Controlled backend failure"
        );

        when(handler.handle(any()))
                .thenThrow(failure);

        assertSame(
                failure,
                assertThrows(
                        IllegalStateException.class,
                        () -> receiver.receive(
                                matchingRecord(),
                                acknowledgment
                        )
                )
        );

        verify(handler).handle(any());

        verifyNoInteractions(acknowledgment);
    }

    @Test
    void shouldNotAcknowledgeUncertainHandlerDisposition() {

        when(handler.handle(any()))
                .thenReturn(null);

        assertThrows(
                NullPointerException.class,
                () -> receiver.receive(
                        matchingRecord(),
                        acknowledgment
                )
        );

        verify(handler).handle(any());

        verifyNoInteractions(acknowledgment);
    }

    @Test
    void shouldPropagateOffsetAcknowledgmentFailure() {

        when(handler.handle(any()))
                .thenReturn(
                        Disposition.DURABLY_QUEUED
                );

        var failure = new IllegalStateException(
                "Controlled acknowledgment failure"
        );

        doThrow(failure)
                .when(acknowledgment)
                .acknowledge();

        assertSame(
                failure,
                assertThrows(
                        IllegalStateException.class,
                        () -> receiver.receive(
                                matchingRecord(),
                                acknowledgment
                        )
                )
        );

        verify(handler).handle(any());

        verify(acknowledgment).acknowledge();
    }

    @Test
    void shouldDelegateRedeliveryToDurableDuplicateProtection() {

        var original = matchingRecord();

        when(handler.handle(any()))
                .thenReturn(
                        Disposition.DURABLY_QUEUED,
                        Disposition.DURABLE_DUPLICATE
                );

        assertEquals(
                Decision.ACCEPTED,
                receiver.receive(
                        original,
                        acknowledgment
                )
        );

        assertEquals(
                Decision.DUPLICATE,
                receiver.receive(
                        original,
                        acknowledgment
                )
        );

        var captor = ArgumentCaptor.forClass(
                Delivery.class
        );

        verify(handler, times(2))
                .handle(captor.capture());

        assertEquals(
                captor.getAllValues().getFirst(),
                captor.getAllValues().getLast()
        );

        verify(
                acknowledgment,
                times(2)
        ).acknowledge();
    }
}
