package com.taskmesh.backend.event;

import com.taskmesh.backend.entity.OutboxEvent;
import com.taskmesh.common.event.EventEnvelope;
import com.taskmesh.common.event.EventJsonCodec;

import java.util.Objects;

public final class OutboxEventEnvelopeMapper {

    private static final EventJsonCodec CODEC =
            new EventJsonCodec();

    private OutboxEventEnvelopeMapper() {
    }

    public static EventEnvelope toEnvelope(
            OutboxEvent stored
    ) {

        Objects.requireNonNull(stored);

        Object producer = stored.getHeaders()
                .get("producer");

        if (!(producer instanceof String name)) {

            throw new IllegalArgumentException(
                    "Outbox producer metadata is missing"
            );
        }

        EventEnvelope event = new EventEnvelope(
                stored.getEventId(),
                stored.getEventType(),
                stored.getEventVersion(),
                stored.getAggregateType(),
                stored.getAggregateId(),
                stored.getCorrelationId(),
                stored.getCausationId(),
                stored.getOccurredAt(),
                name,
                stored.getPayload()
        );

        // Validate the stored route and restore
        // canonical lifecycle payload field types.
        return CODEC.decode(
                stored.getTopic(),
                stored.getPartitionKey(),
                CODEC.encode(event)
        );
    }
}
