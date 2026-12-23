package com.taskmesh.backend.event;

import org.apache.kafka.clients.consumer.ConsumerRecord;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.kafka.support.Acknowledgment;

import static com.taskmesh.backend.event.IdempotentEventConsumer.Result;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.mockito.ArgumentMatchers.*;

class LifecycleKafkaListenerTest {

    private IdempotentEventConsumer consumer;

    private LifecycleKafkaListener listener;

    private Acknowledgment acknowledgment;

    private ConsumerRecord<String, String> record;

    @BeforeEach
    void initialize() {

        consumer = mock(IdempotentEventConsumer.class);

        acknowledgment = mock(Acknowledgment.class);

        listener = new LifecycleKafkaListener(consumer);

        record = new ConsumerRecord<>(
                "taskmesh.jobs.v1",
                1,
                25L,
                "42",
                "test-envelope"
        );
    }

    private void stubResult(Result result) {

        when(consumer.process(
                eq(LifecycleKafkaListener.CONSUMER_NAME),
                eq(record.topic()),
                eq(record.key()),
                eq(record.partition()),
                eq(record.offset()),
                eq(record.value()),
                any()
        )).thenReturn(result);
    }

    @Test
    void shouldAcknowledgeSuccessfulProcessingAfterConsumerReturns() {

        stubResult(Result.PROCESSED);

        listener.receive(record, acknowledgment);

        var order = inOrder(
                consumer,
                acknowledgment
        );

        order.verify(consumer).process(
                eq(LifecycleKafkaListener.CONSUMER_NAME),
                eq(record.topic()),
                eq(record.key()),
                eq(record.partition()),
                eq(record.offset()),
                eq(record.value()),
                any()
        );

        order.verify(acknowledgment).acknowledge();

        order.verifyNoMoreInteractions();
    }

    @Test
    void shouldAcknowledgeDuplicateDelivery() {

        stubResult(Result.DUPLICATE);

        listener.receive(record, acknowledgment);

        verify(acknowledgment).acknowledge();
    }

    @Test
    void shouldNotAcknowledgeFailedProcessing() {

        var failure = new IllegalStateException(
                "Controlled transaction failure"
        );

        when(consumer.process(
                anyString(),
                anyString(),
                anyString(),
                anyInt(),
                anyLong(),
                anyString(),
                any()
        )).thenThrow(failure);

        assertSame(
                failure,
                assertThrows(
                        IllegalStateException.class,
                        () -> listener.receive(
                                record,
                                acknowledgment
                        )
                )
        );

        verifyNoInteractions(acknowledgment);
    }

    @Test
    void shouldPropagateOffsetAcknowledgmentFailure() {

        stubResult(Result.PROCESSED);

        var failure = new IllegalStateException(
                "Controlled offset commit failure"
        );

        doThrow(failure)
                .when(acknowledgment)
                .acknowledge();

        assertSame(
                failure,
                assertThrows(
                        IllegalStateException.class,
                        () -> listener.receive(
                                record,
                                acknowledgment
                        )
                )
        );

        verify(consumer).process(
                eq(LifecycleKafkaListener.CONSUMER_NAME),
                eq(record.topic()),
                eq(record.key()),
                eq(record.partition()),
                eq(record.offset()),
                eq(record.value()),
                any()
        );

        verify(acknowledgment).acknowledge();
    }

    @Test
    void shouldAcknowledgeOnlyAfterSuccessfulDatabaseRetry() {

        when(consumer.process(
                anyString(),
                anyString(),
                anyString(),
                anyInt(),
                anyLong(),
                anyString(),
                any()
        ))
        .thenThrow(
                new org.springframework.dao
                        .TransientDataAccessResourceException(
                                "Controlled transient failure"
                        )
        )
        .thenReturn(Result.PROCESSED);

        listener.receive(record, acknowledgment);

        var order = inOrder(
                consumer,
                acknowledgment
        );

        order.verify(consumer, times(2)).process(
                eq(LifecycleKafkaListener.CONSUMER_NAME),
                eq(record.topic()),
                eq(record.key()),
                eq(record.partition()),
                eq(record.offset()),
                eq(record.value()),
                any()
        );

        order.verify(acknowledgment).acknowledge();

        order.verifyNoMoreInteractions();
    }

    @Test
    void shouldNeverAcknowledgeAfterDatabaseRetryExhaustion() {

        var failure =
                new org.springframework.dao
                        .TransientDataAccessResourceException(
                                "Controlled persistent failure"
                        );

        when(consumer.process(
                anyString(),
                anyString(),
                anyString(),
                anyInt(),
                anyLong(),
                anyString(),
                any()
        )).thenThrow(failure);

        assertSame(
                failure,
                assertThrows(
                        RuntimeException.class,
                        () -> listener.receive(
                                record,
                                acknowledgment
                        )
                )
        );

        verify(consumer, times(4)).process(
                eq(LifecycleKafkaListener.CONSUMER_NAME),
                eq(record.topic()),
                eq(record.key()),
                eq(record.partition()),
                eq(record.offset()),
                eq(record.value()),
                any()
        );

        verifyNoInteractions(acknowledgment);
    }
}
