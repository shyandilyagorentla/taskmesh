package com.taskmesh.backend.execution;

import com.taskmesh.backend.execution
        .DistributedDispatchEligibilityService.DispatchRequest;

import com.taskmesh.backend.execution
        .DistributedDispatchEligibilityService.EligibleDispatch;

import com.taskmesh.common.domain.AggregateType;
import com.taskmesh.common.domain.EventType;
import com.taskmesh.common.domain.JobType;

import com.taskmesh.common.event.EventEnvelope;
import com.taskmesh.common.event.EventJsonCodec;
import com.taskmesh.common.event.ExecutionAssignmentEvent;
import com.taskmesh.common.event.ExecutionAssignmentPayload;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class DistributedAssignmentEventFactoryTest {

    private static final Instant OCCURRED_AT =
            Instant.parse(
                    "2026-01-01T12:00:00.123456789Z"
            );

    private DistributedAssignmentEventFactory factory;

    private DispatchRequest request;

    private EligibleDispatch eligible;

    @BeforeEach
    void prepare() {

        factory = new DistributedAssignmentEventFactory();

        request = new DispatchRequest(
                100L,
                UUID.randomUUID(),
                200L,
                JobType.SIMULATION,
                7L,
                "assignment-worker-01",
                UUID.randomUUID()
        );

        eligible = new EligibleDispatch(
                request,
                300L,
                4
        );
    }

    @Test
    void shouldConstructCanonicalAssignmentEvent() {

        EventEnvelope event = factory.create(
                eligible,
                OCCURRED_AT
        );

        assertNotNull(event.eventId());

        assertNotEquals(
                new UUID(0L, 0L),
                event.eventId()
        );

        assertEquals(
                EventType.EXECUTION_ASSIGNMENT_REQUESTED,
                event.eventType()
        );

        assertEquals(
                EventEnvelope.CURRENT_VERSION,
                event.eventVersion()
        );

        assertEquals(
                AggregateType.EXECUTION,
                event.aggregateType()
        );

        assertEquals(
                request.executionId().toString(),
                event.aggregateId()
        );

        assertEquals(
                "taskmesh-backend",
                event.producer()
        );

        assertEquals(
                event.eventId(),
                event.correlationId()
        );

        assertNull(event.causationId());
    }

    @Test
    void shouldPreserveExactAssignmentPayload() {

        var event = factory.create(
                eligible,
                OCCURRED_AT
        );

        var assignment =
                ExecutionAssignmentEvent.fromEnvelope(
                        event
                );

        assertEquals(
                request.executionId(),
                assignment.executionId()
        );

        assertEquals(
                request.jobId(),
                assignment.jobId()
        );

        assertEquals(
                request.workerId(),
                assignment.workerId()
        );

        assertEquals(
                request.workerInstanceId(),
                assignment.workerInstanceId()
        );

        assertEquals(
                request.jobType(),
                assignment.jobType()
        );

        assertEquals(
                request.expectedExecutionVersion(),
                assignment.expectedExecutionVersion()
        );

        assertTrue(
                assignment.targets(
                        request.workerId(),
                        request.workerInstanceId()
                )
        );
    }

    @Test
    void shouldUseCanonicalKafkaRouting() {

        var event = factory.create(
                eligible,
                OCCURRED_AT
        );

        var route = event.route();

        assertEquals(
                "taskmesh.assignments.v1",
                route.topic().topicName()
        );

        assertEquals(
                request.executionId().toString(),
                route.partitionKey()
        );
    }

    @Test
    void shouldNormalizeTimestampToMicroseconds() {

        var event = factory.create(
                eligible,
                OCCURRED_AT
        );

        assertEquals(
                OCCURRED_AT.truncatedTo(
                        ChronoUnit.MICROS
                ),
                event.occurredAt()
        );

        assertEquals(
                123456000,
                event.occurredAt().getNano()
        );
    }

    @Test
    void shouldPreserveIdentityAcrossWireSerialization() {

        var event = factory.create(
                eligible,
                OCCURRED_AT
        );

        var codec = new EventJsonCodec();

        var decoded = codec.decode(
                codec.encode(event)
        );

        assertEquals(
                event.eventId(),
                decoded.eventId()
        );

        assertEquals(
                event.eventVersion(),
                decoded.eventVersion()
        );

        assertEquals(
                event.eventType(),
                decoded.eventType()
        );

        assertEquals(
                event.aggregateType(),
                decoded.aggregateType()
        );

        assertEquals(
                event.aggregateId(),
                decoded.aggregateId()
        );

        assertEquals(
                event.correlationId(),
                decoded.correlationId()
        );

        assertEquals(
                event.causationId(),
                decoded.causationId()
        );

        assertEquals(
                event.occurredAt(),
                decoded.occurredAt()
        );

        assertEquals(
                event.producer(),
                decoded.producer()
        );

        assertEquals(
                ExecutionAssignmentEvent.fromEnvelope(
                        event
                ),

                ExecutionAssignmentEvent.fromEnvelope(
                        decoded
                )
        );

        assertEquals(
                event.route(),
                decoded.route()
        );
    }

    @Test
    void shouldGenerateDistinctEventIdentitiesForSeparateDispatches() {

        var first = factory.create(
                eligible,
                OCCURRED_AT
        );

        var second = factory.create(
                eligible,
                OCCURRED_AT
        );

        assertNotEquals(
                first.eventId(),
                second.eventId()
        );

        assertEquals(
                first.eventId(),
                first.correlationId()
        );

        assertEquals(
                second.eventId(),
                second.correlationId()
        );

        assertEquals(
                ExecutionAssignmentEvent.fromEnvelope(
                        first
                ),

                ExecutionAssignmentEvent.fromEnvelope(
                        second
                )
        );
    }

    @Test
    void shouldSupportEverySupportedJobTypeAndLargeExecutionVersions() {

        long version = 9_000_000_000_000_000_000L;

        for (JobType type : JobType.values()) {

            var typedRequest = new DispatchRequest(
                    request.executionRowId(),
                    request.executionId(),
                    request.jobId(),
                    type,
                    version,
                    request.workerId(),
                    request.workerInstanceId()
            );

            var typedEligible = new EligibleDispatch(
                    typedRequest,
                    eligible.workerRegistryId(),
                    1
            );

            var event = factory.create(
                    typedEligible,
                    OCCURRED_AT
            );

            var assignment =
                    ExecutionAssignmentEvent.fromEnvelope(
                            event
                    );

            assertEquals(
                    type,
                    assignment.jobType()
            );

            assertEquals(
                    version,
                    assignment.expectedExecutionVersion()
            );
        }
    }

    @Test
    void shouldExposeOnlyImmutablePublicAssignmentFields() {

        var event = factory.create(
                eligible,
                OCCURRED_AT
        );

        assertEquals(
                Set.of(
                        "executionId",
                        "jobId",
                        "workerId",
                        "workerInstanceId",
                        "jobType",
                        "expectedExecutionVersion"
                ),

                event.payload().keySet()
        );

        assertFalse(
                event.payload().containsKey(
                        "workerRegistryId"
                )
        );

        assertFalse(
                event.payload().containsKey(
                        "dispatchAllowance"
                )
        );

        assertFalse(
                event.payload().containsKey(
                        "executionRowId"
                )
        );

        assertThrows(
                UnsupportedOperationException.class,

                () -> event.payload().put(
                        "unexpected",
                        true
                )
        );

        var expected = new ExecutionAssignmentPayload(
                request.executionId(),
                request.jobId(),
                request.workerId(),
                request.workerInstanceId(),
                request.jobType(),
                request.expectedExecutionVersion()
        );

        assertEquals(
                expected,

                ExecutionAssignmentEvent.fromEnvelope(
                        event
                )
        );
    }

    @Test
    void shouldRejectInvalidDispatchMetadata() {

        assertThrows(
                IllegalArgumentException.class,

                () -> factory.create(
                        new EligibleDispatch(
                                request,
                                0L,
                                1
                        ),
                        OCCURRED_AT
                )
        );

        assertThrows(
                IllegalArgumentException.class,

                () -> factory.create(
                        new EligibleDispatch(
                                request,
                                300L,
                                0
                        ),
                        OCCURRED_AT
                )
        );

        assertThrows(
                IllegalArgumentException.class,

                () -> factory.create(
                        new EligibleDispatch(
                                request,
                                300L,
                                65
                        ),
                        OCCURRED_AT
                )
        );

        assertDoesNotThrow(
                () -> factory.create(
                        new EligibleDispatch(
                                request,
                                300L,
                                64
                        ),
                        OCCURRED_AT
                )
        );

        assertThrows(
                NullPointerException.class,

                () -> factory.create(
                        new EligibleDispatch(
                                null,
                                300L,
                                1
                        ),
                        OCCURRED_AT
                )
        );
    }

    @Test
    void shouldRejectNullInputsAndUnsupportedTimestamps() {

        assertThrows(
                NullPointerException.class,

                () -> factory.create(
                        null,
                        OCCURRED_AT
                )
        );

        assertThrows(
                NullPointerException.class,

                () -> factory.create(
                        eligible,
                        null
                )
        );

        assertThrows(
                IllegalArgumentException.class,

                () -> factory.create(
                        eligible,
                        Instant.parse(
                                "1969-12-31T23:59:59Z"
                        )
                )
        );

        assertThrows(
                IllegalArgumentException.class,

                () -> factory.create(
                        eligible,
                        Instant.parse(
                                "+10000-01-01T00:00:00Z"
                        )
                )
        );
    }
}
