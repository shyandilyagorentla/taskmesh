package com.taskmesh.common.event;

import com.taskmesh.common.domain.AggregateType;
import com.taskmesh.common.domain.EventType;
import com.taskmesh.common.domain.JobType;

import org.junit.jupiter.api.Test;

import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class ExecutionAssignmentEventTest {

    private static final Instant NOW =
            Instant.parse("2026-12-23T00:00:00Z");

    private final EventJsonCodec codec =
            new EventJsonCodec();

    private final JsonMapper mapper =
            JsonMapper.builder().build();

    private final ExecutionAssignmentPayload assignment =
            new ExecutionAssignmentPayload(
                    UUID.randomUUID(),
                    15L,
                    "worker-1",
                    UUID.randomUUID(),
                    JobType.SIMULATION,
                    3L
            );

    private EventEnvelope event() {

        return ExecutionAssignmentEvent.create(
                assignment,
                NOW
        );
    }

    private EventEnvelope modified(
            String aggregateId,
            String producer,
            Map<String, Object> payload
    ) {

        var original = event();

        return new EventEnvelope(
                original.eventId(),
                original.eventType(),
                original.eventVersion(),
                original.aggregateType(),
                aggregateId,
                original.correlationId(),
                original.causationId(),
                original.occurredAt(),
                producer,
                payload
        );
    }

    @SuppressWarnings("unchecked")
    private String modifiedWire(
            String field,
            Object value
    ) {

        Map<String, Object> wire =
                mapper.readValue(
                        codec.encode(event()),
                        Map.class
                );

        Map<String, Object> payload =
                (Map<String, Object>) wire.get("payload");

        payload.put(field, value);

        return mapper.writeValueAsString(wire);
    }

    @Test
    void shouldRoundTripAssignmentThroughEventCodec() {

        var original = event();

        String json = codec.encode(original);

        var decoded = codec.decode(
                KafkaTopic.ASSIGNMENTS.topicName(),
                assignment.executionId().toString(),
                json
        );

        assertEquals(original, decoded);

        assertEquals(
                assignment,
                ExecutionAssignmentEvent.fromEnvelope(
                        decoded
                )
        );

        assertEquals(1, decoded.eventVersion());

        assertEquals(
                EventType.EXECUTION_ASSIGNMENT_REQUESTED,
                decoded.eventType()
        );

        assertEquals(
                decoded.eventId(),
                decoded.correlationId()
        );

        assertNull(decoded.causationId());
    }

    @Test
    void shouldRouteAssignmentUsingExecutionUuid() {

        var route = event().route();

        assertEquals(
                KafkaTopic.ASSIGNMENTS,
                route.topic()
        );

        assertEquals(
                assignment.executionId().toString(),
                route.partitionKey()
        );

        assertEquals(
                KafkaTopic.KeyType.EXECUTION_UUID,
                route.topic().keyType()
        );
    }

    @Test
    void shouldRejectIncorrectKafkaTopicAndKey() {

        String json = codec.encode(event());

        assertThrows(
                IllegalArgumentException.class,
                () -> codec.decode(
                        KafkaTopic.EXECUTIONS.topicName(),
                        assignment.executionId().toString(),
                        json
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> codec.decode(
                        KafkaTopic.ASSIGNMENTS.topicName(),
                        UUID.randomUUID().toString(),
                        json
                )
        );
    }

    @Test
    void shouldRejectIncorrectAggregateType() {

        assertThrows(
                IllegalArgumentException.class,
                () -> EventEnvelope.root(
                        ExecutionAssignmentEvent.EVENT_TYPE,
                        AggregateType.JOB,
                        "15",
                        NOW,
                        ExecutionAssignmentEvent.PRODUCER,
                        assignment.toPayload()
                )
        );
    }

    @Test
    void shouldRejectEnvelopePayloadIdentityMismatch() {

        var invalid = modified(
                UUID.randomUUID().toString(),
                ExecutionAssignmentEvent.PRODUCER,
                assignment.toPayload()
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> codec.encode(invalid)
        );
    }

    @Test
    void shouldRejectIncorrectAssignmentProducer() {

        var invalid = modified(
                assignment.executionId().toString(),
                "taskmesh-worker",
                assignment.toPayload()
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> codec.encode(invalid)
        );
    }

    @Test
    void shouldRejectInvalidAssignmentBeforeEncoding() {

        var payload = new HashMap<>(
                assignment.toPayload()
        );

        payload.remove("workerInstanceId");

        var invalid = modified(
                assignment.executionId().toString(),
                ExecutionAssignmentEvent.PRODUCER,
                payload
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> codec.encode(invalid)
        );
    }

    @Test
    void shouldRejectInvalidAssignmentWireFields() {

        assertThrows(
                IllegalArgumentException.class,
                () -> codec.decode(
                        modifiedWire("jobId", "15")
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> codec.decode(
                        modifiedWire(
                                "expectedExecutionVersion",
                                -1
                        )
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> codec.decode(
                        modifiedWire(
                                "unexpected",
                                true
                        )
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> codec.decode(
                        modifiedWire(
                                "workerInstanceId",
                                "invalid"
                        )
                )
        );
    }

    @Test
    void shouldRejectDuplicateFieldsAndUnsupportedVersion() {

        String json = codec.encode(event());

        assertTrue(json.startsWith("{"));

        String duplicated =
                "{\"eventVersion\":1,"
                + json.substring(1);

        assertThrows(
                IllegalArgumentException.class,
                () -> codec.decode(duplicated)
        );

        @SuppressWarnings("unchecked")
        Map<String, Object> wire =
                mapper.readValue(json, Map.class);

        wire.put("eventVersion", 2);

        String unsupported =
                mapper.writeValueAsString(wire);

        assertThrows(
                IllegalArgumentException.class,
                () -> codec.decode(unsupported)
        );
    }

    @Test
    void shouldPreserveCausalIdentityWithoutChangingLifecycleEvents() {

        var parent = EventEnvelope.root(
                EventType.JOB_CREATED,
                AggregateType.JOB,
                "15",
                NOW,
                "taskmesh-backend",
                Map.of(
                        "jobId", 15L,
                        "jobType", "SIMULATION",
                        "status", "DRAFT",
                        "priority", "NORMAL",
                        "version", 0L
                )
        );

        var restoredParent =
                codec.decode(codec.encode(parent));

        assertEquals(parent, restoredParent);

        var child = ExecutionAssignmentEvent.causedBy(
                parent,
                assignment,
                NOW.plusSeconds(1)
        );

        var decoded =
                codec.decode(codec.encode(child));

        assertEquals(
                parent.correlationId(),
                decoded.correlationId()
        );

        assertEquals(
                parent.eventId(),
                decoded.causationId()
        );

        assertNotEquals(
                parent.eventId(),
                decoded.eventId()
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> ExecutionAssignmentEvent
                        .fromEnvelope(parent)
        );
    }
}
