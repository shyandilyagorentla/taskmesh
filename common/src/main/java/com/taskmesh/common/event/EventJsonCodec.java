package com.taskmesh.common.event;

import com.taskmesh.common.domain.AggregateType;
import com.taskmesh.common.domain.EventType;

import tools.jackson.core.JacksonException;
import tools.jackson.core.StreamReadConstraints;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.core.json.JsonFactory;

import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

import static com.taskmesh.common.event.LifecycleEventValidator.*;

public final class EventJsonCodec {

    public static final int MAX_MESSAGE_BYTES = 65536;

    private static final JsonMapper MAPPER =
            JsonMapper.builder(
                    JsonFactory.builder()
                            .enable(
                                    StreamReadFeature
                                            .STRICT_DUPLICATE_DETECTION
                            )
                            .streamReadConstraints(
                                    StreamReadConstraints.builder()
                                            .maxNestingDepth(32)
                                            .maxNumberLength(100)
                                            .maxStringLength(MAX_MESSAGE_BYTES)
                                            .build()
                            )
                            .build()
            )
            .enable(
                    DeserializationFeature.FAIL_ON_TRAILING_TOKENS
            )
            .build();

    public String encode(EventEnvelope event) {

        Objects.requireNonNull(event);

        Map<String, Object> validatedPayload =
                LifecycleEventValidator.validate(event);

        Map<String, Object> wire =
                new LinkedHashMap<>();

        wire.put("eventId", event.eventId().toString());

        wire.put(
                "eventType",
                event.eventType().name()
        );

        wire.put("eventVersion", event.eventVersion());

        wire.put(
                "aggregateType",
                event.aggregateType().name()
        );

        wire.put("aggregateId", event.aggregateId());

        wire.put(
                "correlationId",
                event.correlationId().toString()
        );

        wire.put(
                "causationId",
                event.causationId() == null
                        ? null
                        : event.causationId().toString()
        );

        wire.put(
                "occurredAt",
                event.occurredAt().toString()
        );

        wire.put("producer", event.producer());

        wire.put("payload", validatedPayload);

        try {

            String json = MAPPER.writeValueAsString(wire);

            requireValidSize(json);

            return json;

        } catch (JacksonException exception) {

            throw new IllegalArgumentException(
                    "Event serialization failed"
            );
        }
    }

    public EventEnvelope decode(String json) {

        requireValidSize(json);

        Map<?, ?> wire;

        try {

            wire = MAPPER.readValue(
                    json,
                    Map.class
            );

        } catch (JacksonException exception) {

            throw new IllegalArgumentException(
                    "Invalid event JSON"
            );
        }

        if (wire == null) {

            throw new IllegalArgumentException(
                    "Event envelope must be a JSON object"
            );
        }

        requireFields(
                wire,
                "eventId",
                "eventType",
                "eventVersion",
                "aggregateType",
                "aggregateId",
                "correlationId",
                "causationId",
                "occurredAt",
                "producer",
                "payload"
        );

        Object rawPayload = wire.get("payload");

        if (!(rawPayload instanceof Map<?, ?> payload)) {

            throw new IllegalArgumentException(
                    "Event payload must be a JSON object"
            );
        }

        Map<String, Object> typedMap =
                new LinkedHashMap<>();

        for (var entry : payload.entrySet()) {

            if (!(entry.getKey() instanceof String key)) {

                throw new IllegalArgumentException(
                        "Invalid event payload key"
                );
            }

            typedMap.put(key, entry.getValue());
        }

        EventEnvelope event = new EventEnvelope(
                uuid(wire, "eventId"),

                enumeration(
                        wire,
                        "eventType",
                        EventType.class
                ),

                intValue(wire, "eventVersion"),

                enumeration(
                        wire,
                        "aggregateType",
                        AggregateType.class
                ),

                text(wire, "aggregateId"),

                uuid(wire, "correlationId"),

                wire.get("causationId") == null
                        ? null
                        : uuid(wire, "causationId"),

                timestamp(wire, "occurredAt"),

                text(wire, "producer"),

                typedMap
        );

        if (!event.occurredAt().toString()
                .equals(wire.get("occurredAt"))) {

            throw new IllegalArgumentException(
                    "Unsupported event timestamp precision"
            );
        }

        Map<String, Object> validated =
                LifecycleEventValidator.validate(event);

        // Restore the canonical Java field types used
        // by the typed lifecycle contracts.
        return new EventEnvelope(
                event.eventId(),
                event.eventType(),
                event.eventVersion(),
                event.aggregateType(),
                event.aggregateId(),
                event.correlationId(),
                event.causationId(),
                event.occurredAt(),
                event.producer(),
                validated
        );
    }

    public EventEnvelope decode(
            String topic,
            String partitionKey,
            String json
    ) {

        EventEnvelope event = decode(json);

        EventRouting.Route route = event.route();

        if (!route.topic().topicName().equals(topic)) {

            throw new IllegalArgumentException(
                    "Kafka topic does not match event route"
            );
        }

        if (!route.partitionKey().equals(partitionKey)) {

            throw new IllegalArgumentException(
                    "Kafka key does not match event aggregate"
            );
        }

        return event;
    }

    private static void requireValidSize(String json) {

        if (json == null
                || json.isBlank()
                || json.length() > MAX_MESSAGE_BYTES) {

            throw new IllegalArgumentException(
                    "Invalid event message size"
            );
        }

        if (!StandardCharsets.UTF_8
                .newEncoder()
                .canEncode(json)) {

            throw new IllegalArgumentException(
                    "Invalid event Unicode"
            );
        }

        if (json.getBytes(StandardCharsets.UTF_8).length
                > MAX_MESSAGE_BYTES) {

            throw new IllegalArgumentException(
                    "Event message exceeds maximum byte size"
            );
        }
    }
}
