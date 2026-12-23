package com.taskmesh.common.event;

import com.taskmesh.common.domain.*;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

import static com.taskmesh.common.event.LifecycleEventPayloads.*;
import static org.junit.jupiter.api.Assertions.*;

class EventJsonCodecTest {

    private static final Instant NOW =
            Instant.parse("2030-01-01T10:00:00Z");

    private static final String PRODUCER =
            "taskmesh-backend";

    private static final UUID EXECUTION_ID =
            UUID.fromString(
                    "7d58eb71-11e7-453c-8607-84906c84c948"
            );

    private final EventJsonCodec codec =
            new EventJsonCodec();

    private EventEnvelope jobEvent() {

        return EventEnvelope.root(
                EventType.JOB_CREATED,
                AggregateType.JOB,
                "42",
                NOW,
                PRODUCER,
                new JobLifecycle(
                        42L,
                        JobType.SIMULATION,
                        JobStatus.DRAFT,
                        JobPriority.NORMAL,
                        0L
                ).toPayload()
        );
    }

    private EventEnvelope scheduleEvent() {

        return EventEnvelope.root(
                EventType.SCHEDULE_CREATED,
                AggregateType.SCHEDULE,
                "15",
                NOW,
                PRODUCER,
                new ScheduleLifecycle(
                        15L,
                        42L,
                        ScheduleType.FIXED_DELAY,
                        ScheduleStatus.PAUSED,
                        0L,
                        null,
                        null,
                        0L
                ).toPayload()
        );
    }

    private EventEnvelope executionEvent() {

        return EventEnvelope.root(
                EventType.EXECUTION_SUCCEEDED,
                AggregateType.EXECUTION,
                EXECUTION_ID.toString(),
                NOW.plusSeconds(1),
                PRODUCER,
                new ExecutionLifecycle(
                        EXECUTION_ID,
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
                ).toPayload()
        );
    }

    private EventEnvelope roundTrip(
            EventEnvelope event
    ) {

        return codec.decode(codec.encode(event));
    }

    private String replace(
            String json,
            String original,
            String replacement
    ) {

        assertTrue(
                json.contains(original),
                "Expected JSON fragment missing: " + original
        );

        return json.replace(original, replacement);
    }

    private EventEnvelope withPayload(
            EventEnvelope event,
            Map<String, Object> payload
    ) {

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
                payload
        );
    }

    @Test
    void shouldRoundTripJobLifecycleEvent() {

        var event = jobEvent();

        assertEquals(event, roundTrip(event));

        assertEquals(
                42L,
                roundTrip(event).payload().get("jobId")
        );
    }

    @Test
    void shouldRoundTripScheduleLifecycleWithNullableFields() {

        var event = scheduleEvent();

        var decoded = roundTrip(event);

        assertEquals(event, decoded);

        assertTrue(
                decoded.payload().containsKey("nextRunAt")
        );

        assertNull(
                decoded.payload().get("nextRunAt")
        );

        assertNull(decoded.payload().get("maxRuns"));
    }

    @Test
    void shouldRoundTripCompletedExecutionLifecycle() {

        var event = executionEvent();

        assertEquals(event, roundTrip(event));

        assertEquals(
                1,
                roundTrip(event).payload().get("attemptCount")
        );
    }

    @Test
    void shouldPreserveCausalityAndStableEventIdentity() {

        var parent = jobEvent();

        var child = EventEnvelope.causedBy(
                parent,
                EventType.SCHEDULE_CREATED,
                AggregateType.SCHEDULE,
                "15",
                NOW.plusSeconds(1),
                PRODUCER,
                scheduleEvent().payload()
        );

        var decoded = roundTrip(child);

        assertEquals(child, decoded);

        assertEquals(
                parent.eventId(),
                decoded.causationId()
        );

        assertEquals(
                parent.correlationId(),
                decoded.correlationId()
        );

        assertEquals(
                child.eventId(),
                decoded.eventId()
        );

        assertEquals(
                codec.encode(child),
                codec.encode(decoded)
        );
    }

    @Test
    void shouldValidateKafkaTopicAndPartitionKey() {

        var event = jobEvent();

        String json = codec.encode(event);

        assertEquals(
                event,
                codec.decode(
                        "taskmesh.jobs.v1",
                        "42",
                        json
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> codec.decode(
                        "taskmesh.executions.v1",
                        "42",
                        json
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> codec.decode(
                        "taskmesh.jobs.v1",
                        "43",
                        json
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> codec.decode(
                        "taskmesh.jobs.v1",
                        null,
                        json
                )
        );
    }

    @Test
    void shouldRejectMismatchedPayloadAggregateIdentity() {

        var event = jobEvent();

        Map<String, Object> payload =
                new LinkedHashMap<>(event.payload());

        payload.put("jobId", 99L);

        assertThrows(
                IllegalArgumentException.class,
                () -> codec.encode(
                        withPayload(event, payload)
                )
        );

        String invalid = replace(
                codec.encode(event),
                "\"jobId\":42",
                "\"jobId\":99"
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> codec.decode(invalid)
        );
    }

    @Test
    void shouldRejectEventTypeAndStatusMismatch() {

        String invalid = replace(
                codec.encode(executionEvent()),
                "\"status\":\"SUCCEEDED\"",
                "\"status\":\"RUNNING\""
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> codec.decode(invalid)
        );
    }

    @Test
    void shouldRejectMissingAndUnexpectedFields() {

        String json = codec.encode(jobEvent());

        String missing = replace(
                json,
                "\"eventVersion\":1,",
                ""
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> codec.decode(missing)
        );

        String unexpected =
                "{\"unknown\":true," + json.substring(1);

        assertThrows(
                IllegalArgumentException.class,
                () -> codec.decode(unexpected)
        );

        var event = jobEvent();

        Map<String, Object> payload =
                new LinkedHashMap<>(event.payload());

        payload.put("password", "controlled-test-value");

        assertThrows(
                IllegalArgumentException.class,
                () -> codec.encode(
                        withPayload(event, payload)
                )
        );

        payload.remove("password");
        payload.remove("jobType");

        assertThrows(
                IllegalArgumentException.class,
                () -> codec.encode(
                        withPayload(event, payload)
                )
        );
    }

    @Test
    void shouldRejectDuplicateJsonProperties() {

        String json = codec.encode(jobEvent());

        String duplicateEnvelope =
                "{\"eventVersion\":1,"
                + json.substring(1);

        String duplicatePayload = replace(
                json,
                "\"jobId\":42",
                "\"jobId\":42,\"jobId\":42"
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> codec.decode(duplicateEnvelope)
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> codec.decode(duplicatePayload)
        );
    }

    @Test
    void shouldRejectTrailingJsonDocuments() {

        String json = codec.encode(jobEvent());

        assertThrows(
                IllegalArgumentException.class,
                () -> codec.decode(json + "{}")
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> codec.decode(json + " true")
        );
    }

    @Test
    void shouldRejectUnsupportedEventVersions() {

        String json = codec.encode(jobEvent());

        for (String version : new String[]{"0", "2", "-1"}) {

            String invalid = replace(
                    json,
                    "\"eventVersion\":1",
                    "\"eventVersion\":" + version
            );

            assertThrows(
                    IllegalArgumentException.class,
                    () -> codec.decode(invalid)
            );
        }
    }

    @Test
    void shouldRejectNumericCoercionAndOverflow() {

        String json = codec.encode(jobEvent());

        for (String value : new String[]{
                "\"42\"",
                "42.0",
                "true",
                "null",
                "9223372036854775808"
        }) {

            String invalid = replace(
                    json,
                    "\"jobId\":42",
                    "\"jobId\":" + value
            );

            assertThrows(
                    IllegalArgumentException.class,
                    () -> codec.decode(invalid)
            );
        }
    }

    @Test
    void shouldRejectOversizedMessagesAndExcessiveNesting() {

        assertThrows(
                IllegalArgumentException.class,
                () -> codec.decode(
                        "x".repeat(
                                EventJsonCodec.MAX_MESSAGE_BYTES + 1
                        )
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> codec.decode(
                        "\"" + "é".repeat(33000) + "\""
                )
        );

        String nested =
                "{\"data\":"
                + "[".repeat(40)
                + "0"
                + "]".repeat(40)
                + "}";

        assertThrows(
                IllegalArgumentException.class,
                () -> codec.decode(nested)
        );
    }

    @Test
    void shouldRejectMalformedJsonAndInvalidMetadata() {

        for (String invalid : new String[]{
                "",
                " ",
                "null",
                "[]",
                "{",
                "{\"payload\":"
        }) {

            assertThrows(
                    IllegalArgumentException.class,
                    () -> codec.decode(invalid)
            );
        }

        var event = jobEvent();

        String json = codec.encode(event);

        String invalidUuid = replace(
                json,
                event.eventId().toString(),
                "invalid-uuid"
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> codec.decode(invalidUuid)
        );

        String invalidTime = replace(
                json,
                NOW.toString(),
                "invalid-time"
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> codec.decode(invalidTime)
        );

        String invalidProducer = replace(
                json,
                PRODUCER,
                "invalid producer"
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> codec.decode(invalidProducer)
        );
    }

    @Test
    void shouldRejectLifecycleFamiliesWithoutTypedContracts() {

        var event = EventEnvelope.root(
                EventType.WORKER_REGISTERED,
                AggregateType.WORKER,
                "worker-01",
                NOW,
                PRODUCER,
                Map.of()
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> codec.encode(event)
        );
    }

    @Test
    void shouldRoundTripCancellationBeforeScheduledTime() {

        var payload = new ExecutionLifecycle(
                EXECUTION_ID,
                42L,
                15L,
                JobType.SIMULATION,
                JobPriority.NORMAL,
                TriggerType.SCHEDULED,
                ExecutionStatus.CANCELLED,
                0,
                NOW.plusSeconds(3600),
                NOW,
                1L
        );

        var event = EventEnvelope.root(
                EventType.EXECUTION_CANCELLED,
                AggregateType.EXECUTION,
                EXECUTION_ID.toString(),
                NOW,
                PRODUCER,
                payload.toPayload()
        );

        assertEquals(event, roundTrip(event));

        assertEquals(
                NOW.toString(),
                roundTrip(event)
                        .payload()
                        .get("completedAt")
        );
    }

    @Test
    void shouldRoundTripActiveScheduleAdvancement() {

        var payload = new ScheduleLifecycle(
                15L,
                42L,
                ScheduleType.FIXED_DELAY,
                ScheduleStatus.ACTIVE,
                1L,
                5L,
                NOW.plusSeconds(60),
                2L
        );

        var event = EventEnvelope.root(
                EventType.SCHEDULE_UPDATED,
                AggregateType.SCHEDULE,
                "15",
                NOW,
                PRODUCER,
                payload.toPayload()
        );

        assertEquals(event, roundTrip(event));

        assertEquals(
                "ACTIVE",
                roundTrip(event).payload().get("status")
        );

        assertEquals(
                1L,
                roundTrip(event).payload().get("totalRuns")
        );

        assertEquals(
                NOW.plusSeconds(60).toString(),
                roundTrip(event).payload().get("nextRunAt")
        );
    }
}
