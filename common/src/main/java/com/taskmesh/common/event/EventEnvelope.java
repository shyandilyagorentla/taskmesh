package com.taskmesh.common.event;

import com.taskmesh.common.domain.AggregateType;
import com.taskmesh.common.domain.EventType;
import com.taskmesh.common.execution.JsonValueSnapshot;

import java.time.Instant;
import java.time.temporal.ChronoUnit;

import java.util.Map;
import java.util.Objects;
import java.util.UUID;

public record EventEnvelope(

        UUID eventId,

        EventType eventType,

        int eventVersion,

        AggregateType aggregateType,

        String aggregateId,

        UUID correlationId,

        UUID causationId,

        Instant occurredAt,

        String producer,

        Map<String, Object> payload

) {

    public static final int CURRENT_VERSION = 1;

    private static final Instant MIN_TIMESTAMP =
            Instant.parse("1970-01-01T00:00:00Z");

    private static final Instant MAX_TIMESTAMP =
            Instant.parse("9999-12-31T23:59:59.999999Z");

    public EventEnvelope {

        Objects.requireNonNull(eventId);
        Objects.requireNonNull(eventType);
        Objects.requireNonNull(aggregateType);
        Objects.requireNonNull(aggregateId);
        Objects.requireNonNull(correlationId);
        Objects.requireNonNull(occurredAt);
        Objects.requireNonNull(producer);
        Objects.requireNonNull(payload);

        if (eventVersion != CURRENT_VERSION) {

            throw new IllegalArgumentException(
                    "Unsupported event schema version"
            );
        }

        if (eventId.equals(causationId)) {

            throw new IllegalArgumentException(
                    "Event cannot be its own cause"
            );
        }

        occurredAt = occurredAt.truncatedTo(
                ChronoUnit.MICROS
        );

        if (occurredAt.isBefore(MIN_TIMESTAMP)
                || occurredAt.isAfter(MAX_TIMESTAMP)) {

            throw new IllegalArgumentException(
                    "Event timestamp outside supported range"
            );
        }

        if (!producer.matches(
                "[A-Za-z0-9][A-Za-z0-9._-]{0,99}"
        )) {

            throw new IllegalArgumentException(
                    "Invalid event producer identifier"
            );
        }

        EventRouting.resolve(
                eventType,
                aggregateType,
                aggregateId
        );

        payload = JsonValueSnapshot.copyObject(payload);
    }

    public static EventEnvelope root(
            EventType eventType,
            AggregateType aggregateType,
            String aggregateId,
            Instant occurredAt,
            String producer,
            Map<String, Object> payload
    ) {

        UUID eventId = UUID.randomUUID();

        return new EventEnvelope(
                eventId,
                eventType,
                CURRENT_VERSION,
                aggregateType,
                aggregateId,
                eventId,
                null,
                occurredAt,
                producer,
                payload
        );
    }

    public static EventEnvelope causedBy(
            EventEnvelope parent,
            EventType eventType,
            AggregateType aggregateType,
            String aggregateId,
            Instant occurredAt,
            String producer,
            Map<String, Object> payload
    ) {

        Objects.requireNonNull(parent);

        return new EventEnvelope(
                UUID.randomUUID(),
                eventType,
                CURRENT_VERSION,
                aggregateType,
                aggregateId,
                parent.correlationId(),
                parent.eventId(),
                occurredAt,
                producer,
                payload
        );
    }

    public EventRouting.Route route() {

        return EventRouting.resolve(
                eventType,
                aggregateType,
                aggregateId
        );
    }
}
