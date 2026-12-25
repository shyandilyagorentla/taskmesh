package com.taskmesh.common.event;

import com.taskmesh.common.domain.AggregateType;
import com.taskmesh.common.domain.EventType;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class DeadLetterReplayEventTest {

    private static final UUID ORIGINAL =
            UUID.randomUUID();

    private static final UUID REPLACEMENT =
            UUID.randomUUID();

    private static final UUID REQUEST =
            UUID.randomUUID();

    private static final Instant FAILED_AT =
            Instant.parse("2030-01-01T10:00:00Z");

    private static final Instant REPLAYED_AT =
            FAILED_AT.plusSeconds(30);

    private final EventJsonCodec codec =
            new EventJsonCodec();


    private LifecycleEventPayloads.DeadLetterReplayLifecycle
    payload() {

        return new LifecycleEventPayloads
                .DeadLetterReplayLifecycle(

                        ORIGINAL,

                        REPLACEMENT,

                        101L,

                        REQUEST,

                        5L,

                        FAILED_AT,

                        REPLAYED_AT,

                        1L
                );
    }


    private EventEnvelope envelope(

            String aggregateId,

            Instant occurredAt,

            Map<String, Object> payload

    ) {

        return EventEnvelope.root(

                EventType.EXECUTION_DEAD_LETTER_REPLAYED,

                AggregateType.EXECUTION,

                aggregateId,

                occurredAt,

                "taskmesh-backend",

                payload
        );
    }


    @Test
    void shouldRoundTripReplayEventThroughKafkaWireCodec() {

        var original = envelope(

                ORIGINAL.toString(),

                REPLAYED_AT,

                payload().toPayload()
        );

        var decoded = codec.decode(

                original.route().topic().topicName(),

                original.route().partitionKey(),

                codec.encode(original)
        );

        assertEquals(original, decoded);

        assertEquals(
                KafkaTopic.EXECUTIONS,
                decoded.route().topic()
        );

        assertEquals(
                ORIGINAL.toString(),
                decoded.route().partitionKey()
        );

        assertEquals(
                REPLACEMENT.toString(),
                decoded.payload().get("replayExecutionId")
        );

        assertEquals(
                REQUEST.toString(),
                decoded.payload().get("replayRequestId")
        );

        assertEquals(
                8,
                decoded.payload().size()
        );

        assertFalse(
                decoded.payload().containsKey("payload")
        );

        assertFalse(
                decoded.payload().containsKey("errorMessage")
        );
    }


    @Test
    void shouldRejectInvalidReplayPayloadIdentities() {

        assertThrows(

                IllegalArgumentException.class,

                () -> new LifecycleEventPayloads
                        .DeadLetterReplayLifecycle(

                                ORIGINAL,
                                ORIGINAL,
                                101L,
                                REQUEST,
                                5L,
                                FAILED_AT,
                                REPLAYED_AT,
                                1L
                        )
        );

        assertThrows(

                IllegalArgumentException.class,

                () -> new LifecycleEventPayloads
                        .DeadLetterReplayLifecycle(

                                ORIGINAL,
                                REPLACEMENT,
                                101L,
                                new UUID(0L, 0L),
                                5L,
                                FAILED_AT,
                                REPLAYED_AT,
                                1L
                        )
        );

        assertThrows(

                IllegalArgumentException.class,

                () -> new LifecycleEventPayloads
                        .DeadLetterReplayLifecycle(

                                ORIGINAL,
                                REPLACEMENT,
                                101L,
                                REQUEST,
                                5L,
                                FAILED_AT,
                                REPLAYED_AT,
                                0L
                        )
        );

        assertThrows(

                IllegalArgumentException.class,

                () -> new LifecycleEventPayloads
                        .DeadLetterReplayLifecycle(

                                ORIGINAL,
                                REPLACEMENT,
                                101L,
                                REQUEST,
                                5L,
                                FAILED_AT,
                                FAILED_AT.minusSeconds(1),
                                1L
                        )
        );
    }


    @Test
    void shouldRejectReplayEventAggregateAndTimestampMismatch() {

        assertThrows(

                IllegalArgumentException.class,

                () -> LifecycleEventValidator.validate(

                        envelope(

                                REPLACEMENT.toString(),

                                REPLAYED_AT,

                                payload().toPayload()
                        )
                )
        );

        assertThrows(

                IllegalArgumentException.class,

                () -> LifecycleEventValidator.validate(

                        envelope(

                                ORIGINAL.toString(),

                                REPLAYED_AT.plusSeconds(1),

                                payload().toPayload()
                        )
                )
        );

        assertThrows(

                IllegalArgumentException.class,

                () -> EventEnvelope.root(

                        EventType.EXECUTION_DEAD_LETTER_REPLAYED,

                        AggregateType.JOB,

                        "101",

                        REPLAYED_AT,

                        "taskmesh-backend",

                        payload().toPayload()
                )
        );
    }


    @Test
    void shouldRejectMissingUnexpectedAndInvalidWireFields() {

        var missing = new LinkedHashMap<>(
                payload().toPayload()
        );

        missing.remove("replayRequestId");

        assertThrows(

                IllegalArgumentException.class,

                () -> LifecycleEventValidator.validate(

                        envelope(
                                ORIGINAL.toString(),
                                REPLAYED_AT,
                                missing
                        )
                )
        );

        var unexpected = new LinkedHashMap<>(
                payload().toPayload()
        );

        unexpected.put(
                "errorMessage",
                "Unexpected raw failure information"
        );

        assertThrows(

                IllegalArgumentException.class,

                () -> LifecycleEventValidator.validate(

                        envelope(
                                ORIGINAL.toString(),
                                REPLAYED_AT,
                                unexpected
                        )
                )
        );

        var invalidVersion = new LinkedHashMap<>(
                payload().toPayload()
        );

        invalidVersion.put(
                "deadLetterVersion",
                "1"
        );

        assertThrows(

                IllegalArgumentException.class,

                () -> LifecycleEventValidator.validate(

                        envelope(
                                ORIGINAL.toString(),
                                REPLAYED_AT,
                                invalidVersion
                        )
                )
        );
    }
}
