package com.taskmesh.common.event;

import com.taskmesh.common.domain.AggregateType;
import com.taskmesh.common.domain.EventType;

import org.junit.jupiter.api.Test;

import java.time.Instant;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class EventEnvelopeTest {

    private static final Instant NOW =
            Instant.parse("2030-01-01T10:00:00Z");

    private static final String PRODUCER =
            "taskmesh-backend";

    private EventEnvelope root() {

        return EventEnvelope.root(
                EventType.JOB_CREATED,
                AggregateType.JOB,
                "42",
                NOW,
                PRODUCER,
                Map.of("name", "Test job")
        );
    }

    private EventEnvelope envelope(
            UUID id,
            int version,
            UUID correlationId,
            UUID causationId,
            Instant timestamp,
            String producer
    ) {

        return new EventEnvelope(
                id,
                EventType.JOB_CREATED,
                version,
                AggregateType.JOB,
                "42",
                correlationId,
                causationId,
                timestamp,
                producer,
                Map.of()
        );
    }

    private void assertRoutes(
            String prefix,
            AggregateType aggregate,
            String aggregateId,
            KafkaTopic expected
    ) {

        var types = Arrays.stream(EventType.values())
                .filter(type ->
                        type.name().startsWith(prefix)
                )
                .toList();

        assertFalse(types.isEmpty());

        for (EventType type : types) {

            var route = EventRouting.resolve(
                    type,
                    aggregate,
                    aggregateId
            );

            assertEquals(expected, route.topic());
            assertEquals(
                    aggregateId,
                    route.partitionKey()
            );
        }
    }

    // Event routing

    @Test
    void shouldRouteAllJobLifecycleEvents() {

        assertRoutes(
                "JOB_",
                AggregateType.JOB,
                "42",
                KafkaTopic.JOBS
        );
    }

    @Test
    void shouldRouteAllScheduleLifecycleEvents() {

        assertRoutes(
                "SCHEDULE_",
                AggregateType.SCHEDULE,
                "15",
                KafkaTopic.SCHEDULES
        );
    }

    @Test
    void shouldRouteAllExecutionLifecycleEvents() {
        String executionId =
                java.util.UUID.randomUUID().toString();

        for (var eventType :
                com.taskmesh.common.domain.EventType.values()) {

            if (!eventType.name().startsWith("EXECUTION_")
                    || eventType == com.taskmesh.common.domain
                        .EventType.EXECUTION_ASSIGNMENT_REQUESTED) {

                continue;
            }

            var route = EventRouting.resolve(
                    eventType,
                    com.taskmesh.common.domain.AggregateType.EXECUTION,
                    executionId
            );

            org.junit.jupiter.api.Assertions.assertEquals(
                    KafkaTopic.EXECUTIONS,
                    route.topic(),
                    eventType.name()
            );

            org.junit.jupiter.api.Assertions.assertEquals(
                    executionId,
                    route.partitionKey()
            );
        }

        var assignmentRoute = EventRouting.resolve(
                com.taskmesh.common.domain
                    .EventType.EXECUTION_ASSIGNMENT_REQUESTED,
                com.taskmesh.common.domain.AggregateType.EXECUTION,
                executionId
        );

        org.junit.jupiter.api.Assertions.assertEquals(
                KafkaTopic.ASSIGNMENTS,
                assignmentRoute.topic()
        );

        org.junit.jupiter.api.Assertions.assertEquals(
                executionId,
                assignmentRoute.partitionKey()
        );
    }

    @Test
    void shouldRouteAllWorkerLifecycleEvents() {

        assertRoutes(
                "WORKER_",
                AggregateType.WORKER,
                "worker-01",
                KafkaTopic.WORKERS
        );
    }

    @Test
    void shouldRejectMismatchedEventAndAggregateTypes() {

        assertThrows(
                IllegalArgumentException.class,
                () -> EventRouting.resolve(
                        EventType.JOB_CREATED,
                        AggregateType.SCHEDULE,
                        "42"
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> EventRouting.resolve(
                        EventType.EXECUTION_CREATED,
                        AggregateType.JOB,
                        "42"
                )
        );
    }

    @Test
    void shouldRejectUnsupportedEventRoutes() {

        assertThrows(
                IllegalArgumentException.class,
                () -> EventRouting.resolve(
                        EventType.ATTEMPT_STARTED,
                        AggregateType.ATTEMPT,
                        UUID.randomUUID().toString()
                )
        );

        assertThrows(
                IllegalArgumentException.class,
                () -> EventRouting.resolve(
                        EventType.LEASE_ACQUIRED,
                        AggregateType.LEASE,
                        UUID.randomUUID().toString()
                )
        );
    }

    @Test
    void shouldRejectNoncanonicalNumericAggregateIds() {

        for (String id : List.of(
                "",
                "0",
                "-1",
                "001",
                "+1",
                " 1",
                "1 ",
                "9223372036854775808",
                "invalid"
        )) {

            assertThrows(
                    IllegalArgumentException.class,
                    () -> EventRouting.resolve(
                            EventType.JOB_CREATED,
                            AggregateType.JOB,
                            id
                    ),
                    "Should reject ID: " + id
            );
        }

        assertEquals(
                Long.toString(Long.MAX_VALUE),
                EventRouting.resolve(
                        EventType.JOB_CREATED,
                        AggregateType.JOB,
                        Long.toString(Long.MAX_VALUE)
                ).partitionKey()
        );
    }

    @Test
    void shouldRejectNoncanonicalExecutionUuids() {

        for (String id : List.of(
                "",
                "invalid",
                "1-1-1-1-1",
                "550E8400-E29B-41D4-A716-446655440000"
        )) {

            assertThrows(
                    IllegalArgumentException.class,
                    () -> EventRouting.resolve(
                            EventType.EXECUTION_CREATED,
                            AggregateType.EXECUTION,
                            id
                    )
            );
        }
    }

    @Test
    void shouldRejectInvalidWorkerIdentifiers() {

        for (String id : List.of(
                "",
                "worker 01",
                "worker/01",
                "-worker",
                "x".repeat(101),
                "worker\n01"
        )) {

            assertThrows(
                    IllegalArgumentException.class,
                    () -> EventRouting.resolve(
                            EventType.WORKER_REGISTERED,
                            AggregateType.WORKER,
                            id
                    )
            );
        }
    }

    // Event envelope

    @Test
    void shouldCreateRootEventWithUniqueIdentity() {

        EventEnvelope first = root();
        EventEnvelope second = root();

        assertNotNull(first.eventId());

        assertNotEquals(
                first.eventId(),
                second.eventId()
        );

        assertEquals(
                first.eventId(),
                first.correlationId()
        );

        assertNull(first.causationId());

        assertEquals(1, first.eventVersion());

        assertEquals(
                EventType.JOB_CREATED,
                first.eventType()
        );

        assertEquals(
                KafkaTopic.JOBS,
                first.route().topic()
        );

        assertEquals(
                "42",
                first.route().partitionKey()
        );

        assertEquals(PRODUCER, first.producer());
        assertEquals(NOW, first.occurredAt());
    }

    @Test
    void shouldPreserveCorrelationAcrossCausalEvents() {

        EventEnvelope first = root();

        EventEnvelope second = EventEnvelope.causedBy(
                first,
                EventType.SCHEDULE_CREATED,
                AggregateType.SCHEDULE,
                "15",
                NOW.plusSeconds(1),
                PRODUCER,
                Map.of("jobId", 42)
        );

        EventEnvelope third = EventEnvelope.causedBy(
                second,
                EventType.EXECUTION_CREATED,
                AggregateType.EXECUTION,
                UUID.randomUUID().toString(),
                NOW.plusSeconds(2),
                PRODUCER,
                Map.of("scheduleId", 15)
        );

        assertEquals(
                first.correlationId(),
                second.correlationId()
        );

        assertEquals(
                first.correlationId(),
                third.correlationId()
        );

        assertEquals(
                first.eventId(),
                second.causationId()
        );

        assertEquals(
                second.eventId(),
                third.causationId()
        );

        assertNotEquals(
                second.eventId(),
                third.eventId()
        );

        assertEquals(
                KafkaTopic.EXECUTIONS,
                third.route().topic()
        );
    }

    @Test
    void shouldRejectInvalidEnvelopeMetadata() {

        UUID id = UUID.randomUUID();

        for (int version : new int[]{-1, 0, 2}) {

            assertThrows(
                    IllegalArgumentException.class,
                    () -> envelope(
                            id,
                            version,
                            id,
                            null,
                            NOW,
                            PRODUCER
                    )
            );
        }

        assertThrows(
                IllegalArgumentException.class,
                () -> envelope(
                        id, 1, id, id, NOW, PRODUCER
                )
        );

        assertThrows(
                NullPointerException.class,
                () -> envelope(
                        id, 1, null, null, NOW, PRODUCER
                )
        );

        for (String producer : List.of(
                "",
                " ",
                "invalid producer",
                "a".repeat(101)
        )) {

            assertThrows(
                    IllegalArgumentException.class,
                    () -> envelope(
                            id, 1, id, null, NOW, producer
                    )
            );
        }

        for (Instant time : List.of(
                Instant.parse("1969-12-31T23:59:59Z"),
                Instant.parse("+10000-01-01T00:00:00Z")
        )) {

            assertThrows(
                    IllegalArgumentException.class,
                    () -> envelope(
                            id, 1, id, null, time, PRODUCER
                    )
            );
        }

        var normalized = envelope(
                id,
                1,
                id,
                null,
                NOW.plusNanos(123456789),
                PRODUCER
        );

        assertEquals(
                NOW.plusNanos(123456000),
                normalized.occurredAt()
        );
    }

    @Test
    void shouldDeepCopyEventPayload() {

        List<Object> items =
                new ArrayList<>(List.of("original"));

        Map<String, Object> nested =
                new LinkedHashMap<>();

        nested.put("items", items);

        Map<String, Object> payload =
                new LinkedHashMap<>();

        payload.put("nested", nested);
        payload.put("nullable", null);

        EventEnvelope event = EventEnvelope.root(
                EventType.JOB_CREATED,
                AggregateType.JOB,
                "42",
                NOW,
                PRODUCER,
                payload
        );

        items.add("modified");
        nested.clear();
        payload.clear();

        Map<?, ?> stored =
                (Map<?, ?>) event.payload().get("nested");

        assertEquals(
                List.of("original"),
                stored.get("items")
        );

        assertTrue(
                event.payload().containsKey("nullable")
        );

        assertNull(
                event.payload().get("nullable")
        );

        assertThrows(
                UnsupportedOperationException.class,
                event.payload()::clear
        );

        assertThrows(
                UnsupportedOperationException.class,
                stored::clear
        );

        assertThrows(
                UnsupportedOperationException.class,
                ((List<?>) stored.get("items"))::clear
        );
    }

    @Test
    void shouldRejectUnsupportedEventPayloadValues() {

        for (Object invalid : List.of(
                new Object(),
                Double.NaN,
                Double.POSITIVE_INFINITY,
                Map.of(123, "invalid")
        )) {

            assertThrows(
                    IllegalArgumentException.class,
                    () -> EventEnvelope.root(
                            EventType.JOB_CREATED,
                            AggregateType.JOB,
                            "42",
                            NOW,
                            PRODUCER,
                            Map.of("invalid", invalid)
                    )
            );
        }

        Map<String, Object> cyclic =
                new LinkedHashMap<>();

        cyclic.put("self", cyclic);

        assertThrows(
                IllegalArgumentException.class,
                () -> EventEnvelope.root(
                        EventType.JOB_CREATED,
                        AggregateType.JOB,
                        "42",
                        NOW,
                        PRODUCER,
                        cyclic
                )
        );
    }
}
